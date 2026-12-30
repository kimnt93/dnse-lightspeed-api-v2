# DNSE OpenAPI notes

No secrets, no account numbers, no real email. Every placeholder here is obvious on purpose.

## Base URLs

| Environment | Host | Source |
|---|---|---|
| SANDBOX | `https://sb-openapi.dnse.com.vn` | [DNSE's sandbox guide](https://developers.dnse.com.vn/docs/guide/sandbox/), read on 2026-12-23 |
| SANDBOX WebSocket (`dnse-lightspeed-api-v2` only) | `wss://ws-sb-openapi.dnse.com.vn` | the same guide |
| LIVE | `https://openapi.dnse.com.vn` | the vendor SDK's `DNSEClient` default and the examples |

The pinned document names another sandbox host in `servers[0].url`, `openapi-uat.dnse.com.vn`. It
accepts no connection and is not a host of this connector: the guide is the source.

`hosts` declares both REST host sets (`SANDBOX: (sb-openapi.dnse.com.vn,)`,
`LIVE: (openapi.dnse.com.vn,)`) and `base_urls` supplies the two defaults. The hosts are
distinct, so `sandbox_headers` is empty: DNSE needs no marker. The constructor refuses a
`base_url` outside `hosts[environment]` (`CONNECTOR_CONFIG`, `field: base_url`); a `SANDBOX`
config resolving to `openapi.dnse.com.vn` and a `LIVE` config resolving to the sandbox host are both
refused, and so is the old UAT host in either. Every request header is built through
`Connector.request_headers()`, which also writes the markers last for a venue that shares its hosts
(Spec 33 C13). There is no separate production path prefix.

An account never stores a base URL, so an account added before the host changed uses the new host
on its next call, with nothing to migrate. A `ConnectorConfig` built with the old host is refused
with an error that names the new one; remove its `base_url`.

The shared code and `dnse-sandbox` open no WebSocket (`supports_stream` is `False`): order states and
fills are read over REST. The package `dnse-lightspeed-api-v2` adds DNSE's event stream in a module of its
own; an event only says that the account is to be read again. `demo_guard.DEMO_STREAM_ENDPOINTS` fixes the
one WebSocket host of the sandbox, checked by the same rules as REST.

## Pinned source

| Item | Value |
|---|---|
| Repository | `https://github.com/dnse-tech/openapi-sdk` |
| Commit | `aa55a5117de2534707bca6165b6738e1cc6fc6a4` (2026-10-05) |
| OpenAPI document | `spec/dnse-openapi-2026-09-15.yaml` |
| OpenAPI SHA-256 | `95f697391537ab01cb5850dc9c3c63951e29b1867d98a3b72ccd6e788df5b82a` |
| Python SDK client | `python/dnse/api/client.py`, SHA-256 `5d17f502b98619b434f9d7d49f86f56978b1f6d54a79439147717aef14159769` |
| Python signing helper | `python/dnse/api/common.py`, SHA-256 `0af0e3767c8fe3ec7b572da9f0d9fc3eda2bdd370e2475d13356c13179a09314` |
| `version` header | `2026-07-23` (the document's example and the SDK's `DEFAULT_API_VERSION`) |

The SDK is **not** vendored: the two rules below were read from it and reimplemented with
`hmac`, `hashlib` and `httpx`.

## Signing scheme

Every request carries `X-API-Key`, `X-Aux-Date`, `X-Signature` and `version`. Order writes add
`trading-token`.

1. `X-Aux-Date` is an RFC 1123 GMT date: `Wed, 18 Mar 2026 16:14:37 GMT`. The clock is the
   injected connector clock, so a skewed machine is visible in `doctor()`.
2. `nonce` is 32 lowercase hex characters from `uuid.uuid4().hex`.
3. The signing string is exactly:

   ```
   (request-target): <method lowercase> <path without query string>
   x-aux-date: <the same date value>
   nonce: <the nonce>
   ```

   The query string, the body and `X-API-Key` are not signed. The SDK's `build_signature` uses
   the lowercase date header name in the second line and appends the nonce line only when a
   nonce is sent.
4. `signature = urlquote(base64(hmac_sha256(api_secret, signing_string)), safe="")` — the base64
   is percent-encoded, so `+`, `/` and `=` become `%2B`, `%2F`, `%3D`.
5. The header is assembled without spaces inside the fields:

   ```
   Signature keyId="<api_key>",algorithm="hmac-sha256",headers="(request-target) x-aux-date",signature="<encoded>",nonce="<nonce>"
   ```

The pinned document requires `X-Aux-Date`. The SDK's `get_date_header_name()` defaults to `Date`
unless `DATE_HEADER` is set; the document is authoritative here, and the signature rule is
identical with `x-aux-date` in both the header name and the signing string.

### The guide against the pinned document

DNSE's [authentication guide](https://developers.dnse.com.vn/docs/guide/intro/authentication/),
read on 2026-12-23, describes the same scheme: HMAC-SHA256 over request target, date and nonce,
base64, then percent-encoded. It differs from the pinned document in these points. The code follows
the pinned document, and the sandbox took it: the live test of 2026-12-23 signed in with it.

| Point | Guide | Pinned document and this code |
|---|---|---|
| Date header, and its line in the signing string | `Date`, "or a header name configured separately" | `X-Aux-Date` |
| Date value | `Fri, 15 May 2026 07:11:30 +0000` | the same instant ending in `GMT` |
| `version` in the samples | `2026-05-07` | `2026-07-23` |
| Trading-token path in the sample | `/openapi/registration/trading-token` | `/registration/trading-token` |
| Trading-token field of the answer | `trading-token` | `tradingToken` |

If a sign-in starts to fail, look here first: a refused signature points at the date header,
and `DNSE returned no trading token` at the last row.

## Auth steps

1. `credentials` — `api_key` (text), `api_secret` (secret). The connector signs
   `GET /accounts`; a 401/403 is `AuthFailed`. It reads the sub-account id (`accounts[].id`)
   and uses the `account_no` option when set.
2. `otp` — `otp_type` (select: `email_otp`, `smart_otp`) and `passcode` (optional six-digit
   `otp`). This is the only place the second-factor requests happen:
   - `otp_type=email_otp` with no `passcode` is the explicit send action:
     `POST /registration/send-email-otp`. The same step is returned with a hint.
   - A submitted `passcode` calls `POST /registration/trading-token` with
     `{"otpType": "email_otp" | "smart_otp", "passcode": "..."}`.
   - `smart_otp` without a passcode is `CONNECTOR_CONFIG` (`field: passcode`); no OTP is sent.
   - The response's `tradingToken` is a **session** value with `expires_at = now + 8 h`. The service
     stores it (below).
3. `complete` — the token is live. There is no human-free renewal: `refresh()` returns `False`.

**The stored token** (Spec 33 section 5.1). `export_session` hands the token, its expiry, the SHA-256 of
the API key it was minted for and the OTP method to the service, which keeps them in the encrypted
account document. `restore_session` gives them to the connector of the next process. It takes a token
only while it is live, for at most 8 hours ahead, and only for the same API key; anything else drops
the token and the next call asks for the `otp` step. A token DNSE refuses is deleted. There is no
sign-out call at DNSE: removing the account, or sending new credentials to `auth`, deletes the stored
token here, and DNSE's own copy ends after 8 hours. The code itself is never stored.

Expiry: the next `account`, `submit`, `cancel`, `open_orders` or `fills_since` raises
`AuthRequired` whose `details.step` is the `otp` descriptor (a challenge with a two-minute
local window).

**How long a code lasts.** DNSE's [FAQ](https://developers.dnse.com.vn/docs/guide/faq/), read on
2026-12-25: an email OTP 2 minutes, a smart OTP 30 seconds. The window of the `otp` step is the 2
minutes (`CHALLENGE_TTL`), counted anew when the email is asked for. The 30 seconds run from the
moment the DNSE app shows the code, which this connector cannot see: DNSE refuses a late one, and the
step then takes the next code.

The connector never sends an email OTP on its own, and `connect()`, `account()`, `instruments()`,
`constraints()` and `doctor()` never call either registration endpoint.

`send-email-otp` works only for accounts whose second factor is Email OTP. `POST
/registration/trading-token` answers HTTP 400 with code `OA-100` and the message `Invalid input:
otpType is not registered for this account`; that becomes `AuthFailed` with
`details.field = "otp_type"`, and `doctor()` reports it. `doctor()` reports `otp_method` and
`clock_skew` as not checked (`ok: false`, detail starting `not checked:`) until a token has been
minted or a DNSE `Date` header has been seen; green always has evidence behind it.

## Endpoints used

| Operation | Request |
|---|---|
| Accounts | `GET /accounts` |
| Cash | `GET /accounts/{accountNo}/balances` |
| Positions | `GET /accounts/{accountNo}/positions?marketType=STOCK` |
| Buying power | `GET /accounts/{accountNo}/ppse?marketType=STOCK&symbol=…&price=…&loanPackageId=…` |
| Loan packages | `GET /accounts/{accountNo}/loan-packages?marketType=STOCK&symbol=…` |
| Instruments | `GET /market/instruments?securityGroupId=ST&limit=100&page=N` |
| Trading rules | `GET /price/{symbol}/secdef?boardId=G1` |
| Touch (bid/ask) | `GET /price/{symbol}/quotes/latest?boardId=G1` |
| Order book | `GET /accounts/{accountNo}/orders?marketType=STOCK&orderCategory=NORMAL&pageIndex=N&pageSize=…` |
| Order detail | `GET /accounts/{accountNo}/orders/{orderId}?marketType=STOCK&orderCategory=NORMAL` |
| Executions | `GET /accounts/{accountNo}/executions/{orderId}?marketType=STOCK&orderCategory=NORMAL` |
| Send email OTP | `POST /registration/send-email-otp` |
| Trading token | `POST /registration/trading-token` |
| Submit | `POST /accounts/{accountNo}/orders?marketType=STOCK&orderCategory=NORMAL` |
| Cancel | `DELETE /accounts/{accountNo}/orders/{orderId}?marketType=STOCK&orderCategory=NORMAL` |

This card ships the `STOCK` market type only. `DERIVATIVE` (VN30 futures) and `BOND` are a later
card; no endpoint or field for them is used here.

## The sandbox's own behaviour

Seen in the live test of 2026-12-23. These rules read the connector's environment and hold on
`SANDBOX` only; on `LIVE` each of these answers stays the error it was.

| The sandbox | This connector, on `SANDBOX` only |
|---|---|
| `GET /market/instruments` answers 404 | no market data: tick 100 VND and lot 100 shares (DNO-R20), the coarsest of HOSE, HNX and UPCOM, because the exchange is unknown (`market: "unknown"`, no `max_qty`). Both are constants in `base.py`, with their source; no file of the core is read. A symbol must have the shape of a stock: three capitals or digits. `instruments()` is an error that says so, never an empty list |
| `GET /price/{symbol}/secdef` answers 404 | no price band: the order check says `price band not checked: the sandbox has no market data` and goes on; DNSE decides on the price |
| `GET /accounts/{accountNo}/executions/{orderId}` answers 404 | the fill is built from the order detail (below) |
| `GET /accounts/{accountNo}/positions` lists its rows under `deals` | read like `positions` (on `LIVE` too, below) |

- Only an exact 404 of these three reads counts, whatever its body holds. A 404 of any other read, a
  5xx, a 429 or a timeout keeps its error, and so does a 404 of the touch
  (`/price/{symbol}/quotes/latest`): an execution that needs a quote refuses.
- Without market data a LIMIT order, BUY or SELL, is valued at its own price, so the caps are computed
  from it; a SELL can fill higher. A MARKET order is refused (`details.reason: no_market_data`).
- **Holdings.** Rows are read from `positions` or `deals`. Neither name, a value that is not a list,
  rows under both, or a row whose quantity or price is missing, not a number, `NaN` or infinite is an
  error, never an empty list or a guessed number. The `LIVE` half reads both names too, but **no one has
  seen a production answer**: the pinned document names `positions`, the sandbox sent `deals`.
- **A fill from the order.** `fillQuantity` at `averagePrice`, once the order is final (`Filled`,
  canceled or expired after a partial fill). An order that is still filling shows its filled quantity
  in `open_orders` and gives no fill yet, because a fill id must not change its quantity. The fill
  carries `source: "order"`; without a price in the answer its price is `null`, "unknown", and its fee is
  too. The sandbox sends neither `averagePrice` nor `feeRate` in the list or the detail, so there the price
  and the fee of a fill are unknown, and vth's own store keeps no such fill: each new process reads it from
  DNSE once (DNO-R21). With `averagePrice` the fee is computed from `feeRate` as for an execution. A `fillQuantity` above the order's quantity, another
  order's id or a value that is not a number is an error. The order list decides whether the fill is
  returned (DNO-R18, "A page is complete up to its cursor").

### What the sandbox answers

Seen on 28 December 2026 with version 2.1.0 of `dnse-lightspeed-api-v2`. `fixtures/seen_*.json` has one
answer of each kind in this shape, with made-up values.

| Answer | Its shape |
|---|---|
| The order list | one field, `orders`. No `pageIndex`, `pageSize`, `totalPages` or `totalRecords`. It also lists the orders of earlier days |
| An order in the list and in the detail | the same 16 fields: `id` (a number), `accountNo`, `symbol`, `side`, `orderType`, `orderStatus`, `price`, `quantity`, `fillQuantity`, `leaveQuantity`, `canceledQuantity`, `loanPackageId`, `marketType`, `transDate`, `createdDate`, `modifiedDate`. No `averagePrice`, `lastPrice`, `lastQuantity`, `feeRate`, `taxRate`, `exchangeFeeRate`, `priceSecure`, `error` or `orderCategory` |
| The answer to an order | `id` is a text, `orderCategory` is there, and `quantity` is the only quantity. The first state after an order is `Pending` |
| `createdDate` | the UTC time at which DNSE took the order: 9 decimals in the answer to an order and in the stream, 3 in the list and the detail, which are equal |
| `transDate` | the UTC day, not the Vietnamese one: `2026-12-28` in the answer to an order, `2026-12-28T00:00:00.000Z` in the list and the detail |
| Holdings | rows under `deals`, with `pageIndex`, `pageNumber`, `pageSize` and `total`. A row has no `marketType` and no `overNightQuantity`, its `side` is `BUY`, and it adds `averageCostPrice`, `averageClosePrice`, `realizedProfit`, `unrealizedProfit` and `investorId` |
| Loan packages | `loanPackages` only; no `symbol` and no `marketType` beside it |
| Balances | a second part, `derivative`, beside `stock` |
| A wrong one-time code | HTTP 400 with the `code` `INVALID_OTP_PASSCODE` |
| An order event of the stream | has `averagePrice` and `feeRate` |
| Executions, the price band, the list of shares | 404 |

`transDate` is not read; the time of an order is its `createdDate`.

From the sandbox guide:

- The OTP is simulated: no code is sent, either `otp_type` is taken, and the guide publishes the one
  passcode that works. The person types it like any other code; no code, default or hint here fills
  it in. The trading token lives 8 hours, as in production.
- An order goes `PendingNew` (`Pending` in the answers above), `New`, `PartiallyFilled`, `Filled` by itself, so a cancel can come after
  the fill. That answer is normal and is shown as it is: `ORDER_UNKNOWN` with "is FILLED at DNSE, not
  cancelable" when the read before the cancel sees the fill, else DNSE's own refusal, with its code
  in the message and its text in `details.venue_message`.
- The guide does not describe a cancel, the trading hours or the fill price. DNSE may reset sandbox data.
- Sandbox accounts, balances and loan packages are not the production ones, and neither side's keys
  work on the other.

## The two reads of an order

`fills_since` reads an order twice: its row in the order book, then its executions by its number or, where
a sandbox lists none, its detail.

- **Both describe the same order** (DNO-R1, `wire.require_same_order`): number, symbol, side, quantity
  and price are equal. Amounts are compared as numbers, so `25000` and `25000.0` are equal. A price that
  neither has is equal; one that only one of them has is not. A value that cannot be read, or a second
  answer that is not an object, does not fit. The read then ends with `VENUE_UNAVAILABLE`, which names
  what differs and says that nothing was stored and to read again. There is no page and the cursor stays.
- **The creation time** (DNO-R2). `createdDate` of both is the same when the two are at most 1 second
  apart. A larger difference ends the read in the same way only in the environments of `_TIME_DECIDES`
  (`base.py`): the sandbox alone. Elsewhere the read goes on and one line is logged. A `createdDate` that
  one of the two does not have, or that cannot be read, is no difference.
- **Checked on the sandbox** on 2026-12-28: the order book and the order detail gave the same `createdDate`
  for three orders, to the millisecond
  ([the result](https://github.com/EquitySI/vth-community/issues/82#issuecomment-8158502728)).
- **`LIVE` is never in `_TIME_DECIDES`**: nobody can check a live answer yet.
- **The log line**, level warning, at most one for a read, in the local log only:
  `event=dnse_created_date_differs connector=<id> environment=<sandbox|live> read=<executions|detail>
  apart=<under_1m|under_1h|same_day|other_day> orders=<count>`. `read` and `apart` are those of the largest
  difference, a day is one at DNSE (UTC+7), and `orders` counts the orders that differ. It has no other
  field.
- The field `metadata` of an answer is never logged or stored.

## The order that was sent

DNSE's order body has no client id, so an order of this home is found by DNSE's number, and DNSE may give a
number again on another day.

- **The name** (DNO-R4, REMB-R1). An order of DNSE has this home's id when its number, its content (symbol, side,
  quantity, price) and, where the time decides, its send time fit: `createdDate` is at most 5 minutes before
  or after the send. Exactly 5 minutes fits, 1 second more does not. The day follows from the time. Any other
  order is `dnse-<number>` in `open_orders`, `fills_since` and `find_order`, its fills are returned under that
  name, and no read stops because of it.
- **The send time** is the time of DNSE's acknowledgement as vth stored it, in whole seconds
  (`remember_send_times`, which vth calls before `remember_orders`). The process that sent the order takes the
  time of its own acknowledgement, in whole seconds too, so that the next process gives the same name.
- **The clocks.** `createdDate` is on DNSE's clock and the send time on this one. The measured difference moves the
  limit on its own side outward and never narrows the other. Without a `Date` in the answers, or with more
  than 5 minutes between the clocks, nothing is widened. So the clock of this computer must be right within
  5 minutes: if it is not, orders sent from here are `dnse-<number>` on the sandbox and vth cannot cancel them;
  on live the time is only logged.
- **A cancel** (DNO-R5) reads the order first and goes out only for an open order that has this home's id by the same
  rule. Any other is `ORDER_UNKNOWN`, nothing was cancelled, and no cancel request is sent.
- **Without a time** (DNO-R6) number and content decide: an older vth that gives no send times, an audit row
  without one, and an answer without `createdDate`. A `createdDate` that is there and cannot be read is in doubt:
  where the time decides, the order is not this home's.
- **Where the time decides**: in the environments of `_TIME_DECIDES`, so on the sandbox alone. On live number and
  content decide, and a time that does not fit is only logged.
- **The log line**, level warning, at most one for a call, in the local log only:
  `event=dnse_send_time_differs connector=<id> environment=<sandbox|live> call=<orders|fills|find|cancel>
  apart=<under_1h|same_day|other_day> orders=<count>`. `apart` is that of the largest difference, a day is one
  at DNSE (UTC+7), and `orders` counts the orders that differ. It has no other field.
- **What it cannot tell**: an equal order under the same number and within the 5 minutes is taken for the one
  that was sent. A number given on two days belongs to the later order of this home.

## Which orders a read of the fills asks for

`fills_since` reads the order list every time and asks DNSE for the fills of the orders that can have a new
one. In doubt an order is asked again. The page is the one of a read that asks for every order (DNO-R10).

- **A settled order** (DNO-R11, `settled.py`). All of this holds: its state in the list is final (filled,
  cancelled, rejected or expired); the fills that were read add up to its `fillQuantity`, and a filled order has
  `fillQuantity` equal to `quantity`; both reads describe the same order (DNO-R1); its `modifiedDate` is at
  least 2 minutes old, `GRACE`, on DNSE's clock at that read. Exactly 2 minutes is old enough. DNSE's clock is
  the `Date` header of its answers: without one, or more than 5 minutes from this machine's clock, no order is
  settled. An order whose two creation times differ (DNO-R2) is not settled either, nor is one with a fill
  that has no price, but for the next point.
- **An unknown price** (DNO-R21) keeps no order from being settled on the sandbox, when the fill comes from the order
  detail. It stays unknown: the kept fill has price and fee `null`, as it was read. The price is unknown only while
  neither the list nor the detail names an `averagePrice`. An order with a price of 0 in the detail, or with a
  price that only the list names, is asked again. So is one with an execution without a price, and on `LIVE` every
  order with a fill without a price. When DNSE names a price later, the line of the list differs and the order is
  asked again.
- **What is kept**: the fills as they were read, under DNSE's name, and the line of the list: number,
  `createdDate`, `modifiedDate`, state, side, symbol, quantity, price, `fillQuantity` and `averagePrice` when
  there is one. No fill is made from the list alone, and the name of a fill is worked out at each read.
- **The list decides.** A settled order whose line is the same, letter by letter, is answered from memory with
  no request. When a kept field differs, or the order is not in the list any more, what was kept is dropped.
- **Asked at every read**: a final order whose fills are short, one inside the 2 minutes, an open order with a
  filled quantity, an order in an unknown state and a filled order whose `fillQuantity` in the list is still 0.
- **With a cursor**, also in a new process, a final order whose `modifiedDate` is at least 2 minutes before the
  time in the cursor is not asked: each of its fills is at or before that time, and the cursor leaves it out.
  One that was kept and whose line changed is asked all the same.
- **Assumed, not documented**: DNSE gives no execution a later time than the `modifiedDate` of its order. The
  grace time covers 2 minutes of it. And what DNSE says about the fills of a settled order changes only
  together with its line of the list.
- **Where it is kept**: in memory only, one for the process, for each environment, digest of the API key and
  account number, and shared by every connector of the package, because the web makes a new connector for each
  command. There is no file and no log line. Reads of several tasks and threads may overlap: each
  gets only orders whose line is the one in its own list. It
  holds at most the orders of the lists that were read last, of at most 64 accounts; the account that was
  read the longest ago goes first.
- **The list is read to its end, or the read fails** (DNO-R13), for the open orders, the fills and the search of
  an order. DNSE's sandbox names no number of pages: a full page (100 orders) is then followed by the next one,
  until a page is not full. A page that repeats an order already read, more than 100 pages, a page that is no
  list of orders and a `totalRecords` above the orders that were read are `VENUE_UNAVAILABLE`. An order is
  its number with its `createdDate`, because DNSE may give a number again on another day.

## A page is complete up to its cursor

DNSE may show a finished order before all of its fills. The page of `fills_since` then ends before that order, for
less than 2 minutes, and names it. The code is `settled.read_of`; `GRACE`, the sum of the fills and DNSE's clock
are those of the section above. Nothing sleeps, and no request is new: the next read asks again.

- **A waiting order** (DNO-R14). Its state in the list is final: filled, cancelled or expired, or rejected with a
  `fillQuantity` above 0. Its fills do not add up: to `quantity` for a filled order, also while the list says
  `fillQuantity` 0, and to `fillQuantity` for every other one. Its `modifiedDate` is less than 2 minutes old.
- **Where the page ends**: before the `createdDate` of the waiting order, the oldest one when there are several. The
  cursor is that of the last fill returned. Without a fill the page is empty and returns the cursor it was given.
- **The 2 minutes** (DNO-R15) count for each order from its own `modifiedDate`, on DNSE's clock at the moment of its
  answer. At exactly 2 minutes the read goes on. DNSE's `Date` has whole seconds, so a time up to 1 second ahead
  counts as now; one further ahead is not waited for. Neither is an order when the clock difference is not known,
  or when its `createdDate` or `modifiedDate` is missing or cannot be read.
- **After them** the page has all other fills and those of this order that DNSE gave. No fill and no quantity is
  made up. The order is asked again at later reads. Its fill comes with the next read without a cursor, and with
  one from a cursor before the fill (DNO-R16).
- **The mark.** `wire.DnseFillsPage` is the core's `FillsPage` with the field `incomplete`: the client order ids of
  the orders that were asked for and that are waited for, or whose 2 minutes are over, in alphabetical order. The
  document has the key only when an order is named. A caller that adds up fills reads it to know that more can come.
- **From the order detail** (DNO-R18), where DNSE lists no executions. A fill comes only for an order that is
  finished in the list, with the quantity the list names: `quantity` when filled, else `fillQuantity`. An order that
  is open in the list and finished in the detail gives no fill in this read, also when the quantities are equal. It
  waits, with the 2 minutes counted from the `modifiedDate` of the detail, and is named.
- **Executions of an order that is open in the list** (DNO-R19) are in the page up to the `fillQuantity` of the list,
  by the running total. The page ends before the first one above it. It is held back for less than 2 minutes after
  its own time, and not when the clock difference is not known or its time is more than 1 second ahead. The order
  is not named.
- **The list decides** also in these cases. A detail that still calls the order open gives no fill, whatever its
  quantity: the order does not add up. A list of several pages counts as one list. An order that is open in the
  list and in the second answer is never waited for, also when its executions are fewer than the list names.
- **What does not wait** (DNO-R17): the open orders, the account, the search of an order, an order and a cancel.
- **The log line**, level warning, at most one for a read, in the local log only, and only when an order is named
  that is not waited for: `event=dnse_fills_incomplete connector=<id> environment=<sandbox|live>
  clock=<known|unknown> orders=<count>`. `orders` counts the named orders that are not waited for. It has no other
  field.
- **Assumed, not documented**: DNSE gives no fill an earlier time than the `createdDate` of its order, and the
  `modifiedDate` of a finished order does not move.

## The check before an order and a cancel

`check_order(order)` and `check_cancel(client_order_id)` say whether the connector would send, before anything
is sent. A vth that knows the two methods asks them before it writes an order or a cancel down as sent, for a
dry run too. An older vth does not, and `submit` and `cancel` then check by themselves.

- **One check for both callers** (DNO-R7). `_check_order` holds every refusal of an order and the reads it
  needs, in this order: reduce-only, type and time in force, instrument, lot and price step, price band and
  halt, account number, loan package. `_check_cancel` does the same for a cancel: the id, then one read of the
  order, which must be the one that was sent (DNO-R5) and open. Both send `GET` only. An id that was used
  with other content is refused with no request; a repeat of the same order passes with no request, because
  `submit` answers it with the first acknowledgement.
- **A check is used once, for 60 seconds** (DNO-R8, DNO-R9). A check that passed keeps the address and the body
  of the one request it allows. The next `submit` or `cancel` of the same id takes it, and sends that request
  with no other read, when the content, or the order and its number, are the same, the API key is the same and
  the check passed at most 60 seconds before. In every other case it checks again first. A new check of an id
  replaces the one before it, also when it refuses. Checks that are too old are dropped at the next check.
- **The 60 seconds are counted on two clocks**: `now()`, the clock of every time here, and
  `time.monotonic()`, which never goes back. The older age counts, and a check with a time in the future
  is not used. Exactly 60 seconds still counts.
- **The sign-in** is asked for at the check and again at the request. A token that ended in between is the one
  refusal that `submit` or `cancel` makes alone.
- **What the band or the order does in between** is DNSE's to decide; its answer is reported as it always was.
- A check adds no request: the reads are those that `submit` and `cancel` make, to the same host.

## Touch

`quote()` reads `GET /price/{symbol}/quotes/latest?boardId=G1`: the pinned document's
*Dữ liệu bid/ask gần nhất* ("latest bid/ask"), a market-depth snapshot. `bid` and `offer` are
arrays of `{price, quantity}` levels; the touch is the **highest bid** and the **lowest offer**
with the quantity at that level. The array order is not trusted, and a malformed level makes the
whole side unusable (`None`) rather than letting a skipped level hide the true best.

- It is a **signed** market-data read: it needs `X-API-Key`, `X-Aux-Date` and `X-Signature` but
  not the 8-hour trading token, so it works while the OTP step is pending, like `instruments()`.
- Prices are **thousands of VND** (`24.55` = 24,550 VND), like `secdef` and unlike orders and
  positions. `wire.parse_quote` multiplies by `MARKET_DATA_PRICE_SCALE` (1000); sizes are shares
  and are not scaled.
- `time` is `YYYY-MM-DD HH:mm:ss.SSS` **GMT+7**; it becomes `Quote.at` in UTC. The caller's `at`
  is only the fallback when the row carries no time.
- A missing `bid` or `offer` side is `None` ("no book"); a published zero or inverted price is
  returned unchanged and refused by the executor as `EXEC_NO_QUOTE`. Nothing is repaired and no
  last-trade price is invented: `/price/{symbol}/trades/latest` is a trade, not a touch.

This endpoint is in the pinned document but was not used by CNX-02b, so its table above and this
section are the record of the touch source. The core `SANDBOX` half declares
`Capabilities.supports_quote = true` for it; the external `LIVE` half declares it in its own card
(CNX-05), and until then a LIVE account refuses with `EXEC_NO_QUOTE`.

## Order types

`capabilities.order_types` is `("LIMIT",)` and `tifs` is `("DAY",)`. The document also accepts
`MOK/MAK/MTL` (market), `ATO/ATC` (session) and `PLO` (after-hours). Those are not a plain core
`MARKET` order: their remainder, price protection and auction rules differ by board and session,
so mapping one of them to `MARKET` would promise semantics the venue does not give. This
connector therefore sends `orderType: "LO"` only and refuses another type locally with
`ORDER_CONSTRAINT` before any write.

`reduce_only=true` is refused locally as `ORDER_CONSTRAINT` before any request; DNSE has no
reduce-only. Every refusal here comes at the check, before the order counts as sent.

Submit body (the document's `NORMAL - STOCK` example):

```json
{"symbol": "ACB", "side": "NB", "orderType": "LO", "quantity": 100,
 "price": 1000000, "loanPackageId": 5757}
```

`side` is `NB` (buy) / `NS` (sell). `loanPackageId` is mandatory; the connector takes the
symbol's cash package (`initialRate == 1`) or the account option `loan_package_id`, and refuses
with `CONNECTOR_CONFIG` (`field: loan_package_id`) when neither exists.

## Constraints and the price band

The pinned document publishes **no** tick, lot, minimum or maximum per instrument:
`/market/instruments` carries identity only and `/price/{symbol}/secdef` carries the band. So:

| Rule | Value | Basis |
|---|---|---|
| Round lot / `step_size` | 100 shares | exchange round-lot board (`G1`) |
| `min_qty` | 100 shares | one round lot |
| `tick_size` | 100 VND | coarsest step; a multiple is valid at every HOSE/HNX/UPCoM price |
| HOSE `max_qty` | 500,000 shares | HOSE per-order cap |
| HNX/UPCoM `max_qty` | 0 (no local cap) | not in the pinned document; the venue enforces it |
| `min_notional` | 0 | no documented minimum value |

Consequence, recorded as a delta: the local tick check is **conservative**. A HOSE price below
50,000 VND is valid at a 10 or 50 VND step but is refused locally unless it is a multiple of
100 VND. That never sends an off-tick price; the venue would accept some prices we refuse.

The band comes from the `G1` row of `secdef`:

- `basicPrice` → reference, `ceilingPrice` → ceiling, `floorPrice` → floor; all three are in
  **thousands of VND** and are multiplied by 1000. Example: `basicPrice: 94.1` → 94,100 VND.
- A limit price outside `[floor, ceiling]` is `ORDER_REJECTED` with `details.floor`,
  `details.ceiling` and `details.reference` (VND strings), **before** the POST. Nothing is sent.
- `securityStatus: HALT` or `symbolTradingSanctionStatusCode` in `{SUS, DTL}` is `AccountHalted`
  (`reason: symbol_halted`) before the POST.
- No `G1` row or a row without the three prices means the band is unavailable: the connector
  does not guess one and lets the venue decide.

## Units

| Endpoint group | Unit |
|---|---|
| `/price/{symbol}/secdef` | thousands of VND (`94.1` = 94,100 VND) |
| `/price/{symbol}/quotes/latest` | thousands of VND for `bid[].price` / `offer[].price`; `quantity` is shares |
| orders, executions, `ppse`, balances, positions | VND |
| `/market/instruments` | no prices |

The `/positions/{positionId}` STOCK example in the pinned document shows `costPrice: 28000`,
`marketPrice: 25200`, confirming positions speak VND while `secdef` speaks thousands.

## Field mapping

| Venue field | Normalized field |
|---|---|
| `accounts[].id` | sub-account (`account_no` option, else the first) |
| `stock.availableCash` | `AccountSnapshot.cash` |
| `stock.totalCash` | equity part: `totalCash + Σ market_value - totalDebt` |
| `stock.totalDebt` | subtracted from equity |
| `ppse.pp0Buy` | `AccountSnapshot.buying_power` |
| `positions[].openQuantity` or `deals[].openQuantity` (negative for `side: NS`) | `Position.qty` |
| `positions[].costPrice` | `Position.avg_price` |
| `positions[].marketPrice` | `Position.market_price` (null when 0/absent) |
| `openQuantity × marketPrice` | `Position.market_value` (null when the mark is unknown) |
| `symbol`, `marketId` (`STO`/`STX`/`UPX`) | `Instrument.symbol`, `.market` (`hose`/`hnx`/`upcom`) |
| `securityGroupId == "ST"` | only cash stocks are accepted |
| order `side` `NB`/`NS` | `BUY`/`SELL` |
| order `quantity`, `price` | `OrderRequest.qty`, `.limit_price` (integers in VND) |
| `quotes[].bid[].price`, `quotes[].offer[].price` | `Quote.bid`, `Quote.ask` (best level, ×1000 to VND) |
| `quotes[].bid[].quantity`, `quotes[].offer[].quantity` | `Quote.bid_size`, `Quote.ask_size` (at the best level) |
| `quotes[].time` (GMT+7) | `Quote.at` (UTC) |
| `orderStatus` | `OrderStatus` (see below) |
| `orderType` | `LO`/`PLO` → `LIMIT`; `MOK`/`MAK`/`MTL` → `MARKET`; anything else keeps `LIMIT` and puts the raw word in `reject_reason` |
| `executions[].reports[].lastQuantity/lastPrice/fillQuantity/feeRate` | `Fill` |
| `executions[].reports[].modifiedDate` | `Fill.at` (UTC) |
| order detail `fillQuantity`, `averagePrice`, `feeRate`, `modifiedDate` (`SANDBOX`, no executions) | `Fill` with `source: "order"` |

The three amounts of `stock` are zero only when DNSE sent zero, and an amount below zero is shown as DNSE
sent it. One that is missing, empty or not a number (`NaN` and infinite included) is `VenueUnavailable`,
and the message names the field: the core's account has no "unknown" cash or debt, so no part of the
answer is shown. A number in a text (`"100"`) is read. The sandbox sends a second part, `derivative`,
beside `stock`; it is not read, and its amounts never stand in for one that `stock` lacks.

An unknown `orderType` is not silently treated as a member of the closed core vocabulary: it
keeps `LIMIT` as the safe normalized value and the raw word is visible in `reject_reason`.

Status words: `Pending`/`PendingNew` → `PENDING`, `New` → `NEW`, `PartiallyFilled` →
`PARTIALLY_FILLED`, `Filled` → `FILLED`, `Canceled`/`Cancelled` → `CANCELED`, `Rejected` →
`REJECTED`, `Expired`/`DoneForDay` → `EXPIRED`. `PendingReplace` and `PendingCancel` are
`UNKNOWN` and stay visible in `open_orders` for reconciliation; an unrecognized word is
`UNKNOWN` too, never guessed into `FILLED` or `CANCELED`.

A fill id is `<venue order id>-<cumulative fillQuantity>`, because the execution reports identify
a fill only by the cumulative quantity it brought the order to. The fills cursor is
`dnse1|<UTC timestamp with microseconds>Z|<fill id>`; it is strictly-after and echoed unchanged
on an empty page. It is not a venue cursor.

## Buying power

`/ppse` requires a symbol, a price and a `loanPackageId`, so `account()` asks for the configured
`buying_power_symbol` (default `HPG`) at that symbol's reference price with its cash package. The
number is the account's `pp0Buy`; this is a documented simplification, not a per-symbol maximum.
Override it with the account options `buying_power_symbol` and `loan_package_id`. On a sandbox without
market data there is no reference price, so the request names 23,000 VND, the price of the pinned
document's own example; only `pp0Buy`, an amount, is read.

## Errors

The error body is `{"status", "code", "message"}`. Mapping:

| Venue signal | Core error |
|---|---|
| 429, and 403 with code `OA-401` (the daily quota), on a read, an order or a sign-in | `RateLimited`; the trading token stays and nothing is sent again ("Rate limits") |
| 401, 403 with another code or none, or a refused signature/key | `AuthFailed`; on an order `AuthRequired`, and the trading token is dropped |
| `OA-003` / other 4xx on submit | `OrderRejected`, `details.venue_code` kept, `retryable: false` |
| `OA-009` or 5xx | `VenueUnavailable` |
| no answer: a time limit or no connection | `VenueUnavailable`; the next paragraph |
| `OA-100` on `trading-token` | `AuthFailed`, `details.field = otp_type` |
| 404 on a read | `ConnectorConfigError`; three reads differ on `SANDBOX` ("The sandbox's own behaviour") |
| cancel refused or an unknown/terminal order | `UnknownOrderState` |

Only an order or a cancel that was sent has an unknown outcome when no answer comes, and only its
message says so and says to reconcile (`Context.orders`). A sign-in, a read and a plan say that DNSE
could not be reached, that this request ordered and cancelled nothing, and to try again. That holds for
a read of a check too. When `submit` makes the check itself, the core has reserved the order's id by then,
so it refuses that id afterwards, as it always did.

Both venue-controlled strings (`code` and `message`) are scrubbed by one `_clean` at the response
boundary, before the log line, `map_error()` or `details` can see them. A value is copied only
when it contains no configured field value and no live trading token; otherwise it is dropped.
No signature, key, secret or token is ever in a message, log line, repr or `details`.

## Rate limits

DNSE publishes its limits, in the [rate-limit guide](https://developers.dnse.com.vn/docs/guide/ratelimits/)
and the [FAQ](https://developers.dnse.com.vn/docs/guide/faq/), both read on 2026-12-25. Each API key
has, for each endpoint, a number of requests an hour (the rate) and one for 24 hours (the quota):

| Endpoint | An hour | 24 hours |
|---|---|---|
| Place, replace or cancel an order | 50,000 | 100,000 |
| Order book, order detail | 50,000 | 100,000 |
| Balances, positions, loan packages, buying power, executions, latest quotes | 10,000 | 100,000 |
| Accounts, instruments, security definition | 1,000 | 10,000 |
| Send the email OTP, trading token | 100 | 1,000 |

The FAQ gives the order book and the order detail 100,000 an hour and 1,000,000 a day: the lower
numbers are the ones to count on.

- **Over the rate** DNSE answers HTTP 429 (`{"error": "Rate Limit Exceeded"}`); **over the quota**
  HTTP 403 with code `OA-401` and the message `Quota exceeded`. Both are `RateLimited`
  (`CONNECTOR_RATE_LIMITED`), for a read, an order and a sign-in. The key is not refused, so the
  trading token stays and no new OTP is needed.
- **An order or a cancel that meets a limit is sent once.** Nothing sends it again; the message says to
  wait and to reconcile.
- **The wait** (`details.retry_after`) is `Retry-After` first, else the epoch `X-Ratelimit-Reset`. The
  guides name `X-RateLimit-Limit`, `-Remaining` and `-Reset`, no `Retry-After` and no format of the
  reset; the pinned document's examples show an epoch. Without a usable header it is one second for a
  429. For the quota it is left out, because DNSE does not say when its 24 hours end.
- **`OA-401` has a second meaning.** The FAQ shows it, without an HTTP status, for a `version` header
  DNSE does not know. An account whose `api_version` option is wrong can therefore read as a used-up
  quota: check that option when a new key says so on its first request. A 401 with this code stays a
  refused key.
- **A read of the fills** makes one request for each page of the order list and one or, where the sandbox lists
  no executions, two for each order that can have a new fill (DNO-R12, "Which orders a read of the fills asks
  for"). 24 orders that finished 10 minutes apart: at most 50 requests, then at most 2 for the next read in the
  same process, and at most 4 in a new process that has the last cursor. A new process without a cursor asks for
  every order once. The same holds for the sandbox's orders, whose fills have no price (DNO-R21).
- The connector does not count its requests and has no rate limiter of its own.

## Permission requirements

- An OpenAPI key and secret per environment (sandbox and production keys differ).
- The account's second factor must be registered and must match the submission:
  `email_otp` or `smart_otp`. `OA-100` means it is not registered.
- Order entry (`POST`/`DELETE`) needs the 8-hour `trading-token`; reads do not.
- The pinned document documents no IP allowlist for API keys; `doctor()` says so instead of
  guessing.

## Fixtures

There are two kinds, and every value in both is made up. The files `seen_*.json` have the shapes in which
the sandbox answered on 28 December 2026 ("What the sandbox answers"). The others are sanitized response
shapes from the pinned document's examples, not live recordings. `DnseMock(as_seen=True)` answers in the
first kind, and `DnseMock()` in the second one, where a fill has a price and a fee. Account numbers are `0000000001`/`0000000000`, names are `PLACEHOLDER …`, the trading token is
`TOKEN-PLACEHOLDER-NOT-A-SECRET`, and no signature is stored. The mock in `testing.py` verifies
the signature of every request it receives.

| File | Shape |
|---|---|
| `accounts.json` | `GET /accounts` 200 |
| `balances.json` | `GET …/balances` 200 |
| `positions.json` | `GET …/positions` 200, STOCK + DERIVATIVE + CLOSED rows |
| `ppse.json` | `GET …/ppse` 200 |
| `loan_packages.json` | `GET …/loan-packages` 200, margin + cash packages |
| `instruments.json` | `GET /market/instruments` 200, stocks + a future + an ETF |
| `secdef.json` | `GET /price/{symbol}/secdef` 200, G1 + G4 boards |
| `quotes_latest.json` | `GET /price/{symbol}/quotes/latest` 200, three bid and three offer levels with a GMT+7 `time` |
| `order.json` | `POST …/orders` 200 and the detail row |
| `execution.json` | `GET …/executions/{orderId}` 200 with one report |
| `errors.json` | 401/429/503/400/404 bodies, including `OA-100`; the 403 `OA-401` body of the rate-limit guide |
| `seen_orders.json` | the sandbox's `GET …/orders` 200 with the orders of two days |
| `seen_order_detail.json` | the sandbox's `GET …/orders/{orderId}` 200 of a filled order |
| `seen_order_answer.json` | the sandbox's `POST …/orders` 200 |
| `seen_order_event.json` | the sandbox's order event of the stream |
| `seen_holdings.json` | the sandbox's `GET …/positions` 200 |
| `seen_loan_packages.json` | the sandbox's `GET …/loan-packages` 200 |
| `seen_balances.json` | the sandbox's `GET …/balances` 200 with `stock` and `derivative` |
| `seen_wrong_code.json` | the sandbox's `POST /registration/trading-token` 400 for a wrong one-time code |
| `seen_not_found.json` | the sandbox's 404 |

The table of the sandbox does not say everything. These parts of `seen_*.json` are chosen, not seen: the
number of decimals of `modifiedDate`, the other fields of the order event, the fields inside `derivative`,
the texts of the two errors and the `code` of the 404. The answer to a cancel, the list of accounts and the
buying power were not recorded: `DnseMock` gives the document's in both kinds.

## Known limitations

- **Client ids of other processes.** DNSE's order body has no client-supplied id. The service gives
  the connector the orders this home sent, from the account's order audit (`remember_orders`), so a new
  process names and cancels them. The link is DNSE's order id; the name is used only while the order
  under that id still has the symbol, side, quantity and price that were sent and, on the sandbox, was
  created near its send, in the process that sent it too ("The order that was sent"). An order sent from elsewhere is `dnse-<venue id>` and cannot be cancelled by a
  client id. This holds on both environments.
- **An order whose answer was lost** (`find_order`). It has no DNSE id here, so it is looked for by
  content in the order book: every page of it, NORMAL STOCK orders with the symbol, side, quantity and
  price that were sent, `createdDate` from the send to 5 minutes after it on DNSE's clock (DNO-R3),
  without the orders this home knows by DNSE's id. The measured clock difference, with the time of the
  read in it, moves the 5 minutes later and never earlier. One is the order, two or more are `ORDER_UNKNOWN`, reason `ambiguous`. An `orderType` that is not
  known counts as LIMIT, as in every other read, because it proves no other order. The book lists the
  orders of today, and on the sandbox those of earlier days too. An order is looked for on its own day only,
  on both: a day begins at 00:00 in UTC+7, and an order sent before that is `day_over` without a request. Assumed, not documented: a new order is in the book within 90 s, and `createdDate` is the time
  at which DNSE took the order. An equal order that another program sent after a lost one cannot be told
  from it.
- **Hardcoded tick/lot/cap.** The pinned document publishes no per-instrument tick, lot or cap;
  the 100 VND tick, 100-share lot and 500,000-share HOSE cap are exchange-wide constants. A valid
  HOSE price below 50,000 VND on the finer 10/50 VND tick can be refused locally. Nothing off-tick
  reaches the venue, so this is a usability limit, not a money-safety one.
- **Fixture venue signs with the connector's own `sign`.** A regression that changed both sides
  identically would not be caught by the mock. `test_signing_known_answers` in
  `tests/python/test_venue_halves.py` is the independent oracle for the signing rule, and the
  fixture venue never reaches a real host.

## Documented deltas

1. `otp_type` is the descriptor field name; the request body key is the venue's `otpType`.
   Core field names must match `[a-z][a-z0-9_]*`, so the camelCase spelling cannot be the
   `FieldSpec.name`.
2. `account()`, `open_orders()` and `fills_since()` require a live trading token. The venue
   accepts those signed reads without one; this connector asks for the token first so an expired
   session surfaces as `AuthRequired` with the OTP step on the next operation, as the card
   requires. `instruments()`/`constraints()` (market data) and `doctor()` only need the key;
   `doctor()` reports token expiry as a check.
3. `refresh()` is `False`: the pinned document offers no non-interactive renewal, and an OTP is
   not a refresh.
4. The local tick/lot/max rules are the conservative exchange-wide values above, because the
   document publishes none per instrument.
5. `MARKET` is not offered (see "Order types").
6. DNSE's order body has no client-supplied id, so idempotency is local: a repeat of the same
   `client_order_id` with the same content returns the stored ack with `duplicate: true` and
   sends nothing, and a different content is `ORDER_DUPLICATE`. If the network drops a `POST`
   after the venue accepted it, the connector raises `VENUE_UNAVAILABLE` and stores no ack; the
   caller reconciles with `open_orders` and `fills_since` (Spec 33 D9) and does not resend blindly.
