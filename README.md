---
kind: connector
title: "DNSE Lightspeed API v2"
summary: "Reads a real DNSE account of Vietnamese shares and never orders there; places test orders in DNSE's sandbox. Follows account events."
tags: [vth-community, broker, dnse, vietnam, stream]
license: MIT
support_url: https://github.com/kimnt93/dnse-lightspeed-api-v2/issues
former_names: [dnse, dnse-sandbox, kimnt93-dnse]
changelog:
  "2.1.3": |-
    - A finished order of DNSE's sandbox is read once and not again at every read, also when DNSE gives no price
      of its fill: 2 minutes after its last change it costs no request in the same vth process. The price and
      the fee stay unknown. When DNSE names a price later, the order is read again.
    - The error about the missing list of shares says that a limit order works for any stock with price step
      100 VND and lot 100.
    - No new request is sent to DNSE.
  "2.1.2": |-
    A stock order on DNSE's sandbox works again with a vth that ships no market profile. Without market data
    the price step is 100 VND and the lot 100 shares, as before. No request changes.
  "2.1.1": |-
    - On the sandbox an order at DNSE is the one you sent only when its number, symbol, side, size and price
      fit and DNSE created it at most 5 minutes before or after you sent it: DNSE may give a number again on
      another day. Any other order is shown under DNSE's number, such as dnse-1001, and vth sends no cancel
      for it. A vth that does not give the send time leaves the time out. On live the time is only logged.
    - vth can now ask before it sends whether a sandbox order or cancel would be refused. A vth that asks
      does not store a refused one as sent, and its order plan says the refusal.
    - When DNSE cannot be reached, a sign-in, a read and an order plan say that they ordered nothing and
      that you can try again. Only an order or a cancel that was sent says that its outcome is unknown.
    - An order that got no answer is looked for among the orders that DNSE created up to 5 minutes after
      it was sent.
    - When DNSE does not send the cash or the debt of an account, reading the account is an error that
      names the field. It showed zero before.
    - The fills are read only when DNSE's two answers about an order describe the same one: the same number,
      symbol, side, size and price, and on the sandbox the same creation time to the second. Else reading
      them is an error that says to read again, and nothing is stored.
    - Fills that have a price are read once when their order finished more than 2 minutes ago, and not again
      at every read. DNSE's sandbox gives no price, so its fills are still read each time.
    - A list of more than 100 orders is read to its end.
    - A page of fills is complete up to its cursor. While the fills of a finished order are not all there,
      the page ends before that order for up to 2 minutes, then it goes on. It names the order under the
      new key `incomplete`.
    - This page now says what DNSE's sandbox really answers: its list has orders of earlier days too, and a
      fill has no price and no fee. The tests of the sandbox connector use answers of that form.
    - No new request is sent to DNSE.
  "2.1.0": "Two new connectors. One reads a real account and never orders. One reads DNSE's sandbox and places and cancels test orders there, after a one-time code. Both follow the account's event stream. The older connector kimnt93-dnse-sandbox is gone: add your account again under the new name."
  "1.0.0": "The first version: the DNSE sandbox, read only."
---

DNSE Lightspeed API v2 shows a DNSE stock account in vth: cash, buying power, holdings, orders and their fills.
A vth that follows DNSE's event stream shows a change soon after it happens; an older one reads the account again
from time to time. On DNSE's sandbox it also places and cancels test orders.

## What it connects

| Connector | Account | Requests | Event stream |
|---|---|---|---|
| `dnse-lightspeed-api-v2` | your real DNSE account | `openapi.dnse.com.vn` | `ws-openapi.dnse.com.vn` |
| `dnse-lightspeed-api-v2-sandbox` | an account on DNSE's sandbox, with test money | `sb-openapi.dnse.com.vn` | `ws-sb-openapi.dnse.com.vn` |

## What it can and cannot do

- **The live connector `dnse-lightspeed-api-v2` never places or cancels an order.** It only reads, in this version
  and in later ones. Use DNSE's own app to trade.
- **The sandbox connector `dnse-lightspeed-api-v2-sandbox` places and cancels orders**, with test money: buy and
  sell, a limit price, for the day, in lots of 100 shares. It cancels an open order that this vth home sent.
- No market order, no reduce-only order, no odd lot, no change of an order.
- Both read cash, buying power, holdings, open orders and fills. Shares only: no derivatives.
- The live connector also reads the list of shares, the day's price band and the best bid and offer, and follows
  them for the symbols you watch, at most 49 at a time.
- The sandbox has no market data, and vth says so.

## Before you start

- **One connector per DNSE account.** Use a sandbox account in only one of `dnse-sandbox` and
  `dnse-lightspeed-api-v2-sandbox`: each has its own limits and order journal in vth, so neither counts
  what the other did.
- **Coming from `kimnt93-dnse-sandbox`?** It read a host that no longer answers. Add the account
  again under `dnse-lightspeed-api-v2-sandbox`.

## Install

```sh
vth plugins install kimnt93/dnse-lightspeed-api-v2
```

## Add an account

**A real account.** Make an API key at DNSE. Open Accounts, choose Add account, pick `dnse-lightspeed-api-v2` and
enter the API key and the API secret.

```sh
vth connectors add dnse-lightspeed-api-v2 --account main --env live
vth connectors auth dnse-lightspeed-api-v2:main
```

This connector never asks for a one-time code: DNSE needs one only to trade.

**A sandbox account.** Make a key for the [DNSE sandbox](https://developers.dnse.com.vn/docs/guide/sandbox/), pick
`dnse-lightspeed-api-v2-sandbox` and enter the key and the secret of the sandbox. Then choose the kind of one-time
code and type the code; DNSE's sandbox guide says which one to use.

```sh
vth connectors add dnse-lightspeed-api-v2-sandbox --account demo --env sandbox
vth connectors auth dnse-lightspeed-api-v2-sandbox:demo   # the key and the secret
vth connectors auth dnse-lightspeed-api-v2-sandbox:demo   # the one-time code
```

The code is good for 8 hours. vth asks for it before it reads or orders, and again when the 8 hours are over. It
asks DNSE to send a code only when you leave the code empty.

If your key has more than one sub-account, vth reads the first one that DNSE lists.

## Place a test order

Only `dnse-lightspeed-api-v2-sandbox` does this. `dnse-lightspeed-api-v2` refuses the same commands and sends nothing.

1. Say how much one order may be worth. vth sends no order without that cap.

   ```sh
   vth connectors enable dnse-lightspeed-api-v2-sandbox:demo --max-order-value 5000000 --caps-currency VND
   ```

2. Write the order into `order.json`. The price is in VND and the size in shares: here 100 shares at 25,000 VND.

   ```json
   {
     "client_order_id": "test-1",
     "symbol": "ACB",
     "side": "BUY",
     "type": "LIMIT",
     "qty": "100",
     "limit_price": "25000",
     "tif": "DAY"
   }
   ```

3. Look at the plan, then send it. The same `client_order_id` is sent once: a second time gives the first answer.

   ```sh
   vth connectors submit dnse-lightspeed-api-v2-sandbox:demo --order order.json          # the plan; nothing is sent
   vth connectors submit dnse-lightspeed-api-v2-sandbox:demo --order order.json --live   # one order, test money
   ```

4. See its state and its fill, or cancel it.

   ```sh
   vth connectors orders dnse-lightspeed-api-v2-sandbox:demo
   vth connectors fills dnse-lightspeed-api-v2-sandbox:demo
   vth connectors cancel dnse-lightspeed-api-v2-sandbox:demo --client-order-id test-1
   ```

On the sandbox an order fills by itself, so a cancel can come too late: "is FILLED at DNSE, not cancelable".

## Hosts and what it sends

It talks to the four DNSE hosts in the table above and to no other. No setting changes a host.

- Each request carries the API key, the time, a number used once and a signature. The API secret makes the
  signature and is never sent. The address holds the sub-account number, an order number or a symbol.
- The event stream sends the same kind of sign-in, then the names of the channels and the symbols you watch.
- The live connector sends `GET` only. It never asks DNSE for a one-time code or a trading token.
- The sandbox connector sends four more requests, to `sb-openapi.dnse.com.vn` only. The one-time code goes out once,
  when you sign in, and DNSE answers with a trading token. The token goes only with an
  order and a cancel. An order holds the symbol, side, price, size and the loan package's number.

| Request | Used for | Live | Sandbox |
|---|---|---|---|
| `GET /accounts` | check the key, find the sub-account | yes | yes |
| `GET /accounts/{accountNo}/balances` | cash and debt | yes | yes |
| `GET /accounts/{accountNo}/positions` | holdings | yes | yes |
| `GET /accounts/{accountNo}/ppse` | buying power | yes | yes |
| `GET /accounts/{accountNo}/loan-packages` | the cash package that buying power needs | yes | yes |
| `GET /accounts/{accountNo}/orders` | the orders that DNSE lists | yes | yes |
| `GET /accounts/{accountNo}/orders/{orderId}` | the fill of a finished order | never | yes |
| `GET /accounts/{accountNo}/executions/{orderId}` | the fills of an order | yes | asked; it has none |
| `GET /market/instruments` | the list of shares | yes | asked; it has none |
| `GET /price/{symbol}/secdef` | the day's price band | yes | asked; it has none |
| `GET /price/{symbol}/quotes/latest` | the best bid and offer | yes | never |
| `POST /registration/send-email-otp` | ask DNSE to send a one-time code | never | yes |
| `POST /registration/trading-token` | the one-time code for a trading token | never | yes |
| `POST /accounts/{accountNo}/orders` | place an order | never | yes |
| `DELETE /accounts/{accountNo}/orders/{orderId}` | cancel an order | never | yes |

What DNSE offers and vth uses:
[EquitySI/vth#1155](https://github.com/EquitySI/vth/issues/1155).

## Limits

- DNSE counts requests per second, hour and day. When one is used up, vth says so and waits; your sign-in stays.
- DNSE lists today's orders, and on the sandbox those of earlier days too.
- On the sandbox DNSE gives no price and no fee of a fill, so vth shows them as unknown and does not store such
  fills: each new vth process reads them once.
- While DNSE completes the fills of a finished order, that order and the fills after it can appear up to 2 minutes
  later.
- On the sandbox this computer's clock must be right within 5 minutes; if it is not, orders sent from here are shown
  under DNSE's number, such as `dnse-1001`, and vth cannot cancel them.
- A holding that cannot be read is an error, never zero or left out.
- An event of the stream only tells vth to read the account again; no fill comes from it.
- A price between two steps of 100 VND or a size that is no whole lot is refused, never rounded.
- When no clear answer comes to an order, vth shows it as unknown and never sends it again. Look for it at DNSE
  before you order again.
- The sandbox lists no executions, so a fill shows when the order is finished: filled, or cancelled after a part.
- The sandbox connector was tested on DNSE's sandbox, the live one on recorded answers.
