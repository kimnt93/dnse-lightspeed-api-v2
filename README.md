---
kind: connector
title: "DNSE Lightspeed API v2"
summary: "Reads a real DNSE account of Vietnamese shares and never orders there; places test orders in DNSE's sandbox. Follows account events."
tags: [vth-community, broker, dnse, vietnam, stream]
license: MIT
support_url: https://github.com/kimnt93/dnse-lightspeed-api-v2/issues
former_names: [dnse, dnse-sandbox, kimnt93-dnse]
changelog:
  "2.1.0": "Two new connectors. One reads a real account and never orders. One reads DNSE's sandbox and places and cancels test orders there, after a one-time code. Both follow the account's event stream. The older connector kimnt93-dnse-sandbox is gone: add your account again under the new name."
  "1.0.0": "The first version: the DNSE sandbox, read only."
---

DNSE Lightspeed API v2 shows a DNSE stock account in vth: cash, buying power, holdings, today's orders and
their fills. It follows the account's event stream, so a change shows soon after it happens. On DNSE's sandbox it
also places and cancels orders, with test money.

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
- No market order, no reduce-only order, no odd lot, no change of an order: vth sends none of them.
- Both read cash, buying power, holdings, today's open orders and today's fills. Shares only: no derivatives.
- The live connector also reads the list of shares, the day's price band and the best bid and offer, and follows
  them for the symbols you watch, at most 49 at a time.
- The sandbox has no market data. vth says so; it shows no empty list and no made-up price.

## Before you start

- **One connector per DNSE account.** Use a sandbox account in only one of `dnse-sandbox` and
  `dnse-lightspeed-api-v2-sandbox`: each has its own limits and its own order journal in vth, so neither counts
  what the other did.
- **Coming from `kimnt93-dnse-sandbox`?** That older connector (version 1.0.0) read a host that no longer answers.
  Add the account again under `dnse-lightspeed-api-v2-sandbox`.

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

The code is good for 8 hours. vth asks for it before it reads or orders, and again when the 8 hours are over. vth
never asks DNSE to send a code by itself: it does so only when you leave the code empty.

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

On the sandbox an order fills by itself, so a cancel can come too late. The answer is then "is FILLED at DNSE, not
cancelable", and that is correct.

## Hosts and what it sends

It talks to the four DNSE hosts in the table above and to no other. No setting changes a host.

- Each request carries the API key, the time, a number used once and a signature. The API secret makes the
  signature and is never sent. The address holds the sub-account number, an order number or a symbol.
- The event stream sends the same kind of sign-in, then the names of the channels and the symbols you watch.
- The live connector sends `GET` only. It never asks DNSE for a one-time code or a trading token.
- The sandbox connector sends four more requests, to `sb-openapi.dnse.com.vn` only. The one-time code goes out once,
  when you sign in, and DNSE answers with a trading token. The token goes with an order and a cancel and with no
  other request. An order holds the symbol, the side, the price, the size and the number of the loan package.

| Request | Used for | Live | Sandbox |
|---|---|---|---|
| `GET /accounts` | check the key, find the sub-account | yes | yes |
| `GET /accounts/{accountNo}/balances` | cash and debt | yes | yes |
| `GET /accounts/{accountNo}/positions` | holdings | yes | yes |
| `GET /accounts/{accountNo}/ppse` | buying power | yes | yes |
| `GET /accounts/{accountNo}/loan-packages` | the cash package that buying power needs | yes | yes |
| `GET /accounts/{accountNo}/orders` | today's orders | yes | yes |
| `GET /accounts/{accountNo}/orders/{orderId}` | the fill of a finished order | never | yes |
| `GET /accounts/{accountNo}/executions/{orderId}` | the fills of an order | yes | asked; the sandbox has none |
| `GET /market/instruments` | the list of shares | yes | asked; the sandbox has none |
| `GET /price/{symbol}/secdef` | the day's price band | yes | asked; the sandbox has none |
| `GET /price/{symbol}/quotes/latest` | the best bid and offer | yes | never |
| `POST /registration/send-email-otp` | ask DNSE to send a one-time code | never | yes |
| `POST /registration/trading-token` | the one-time code for a trading token | never | yes |
| `POST /accounts/{accountNo}/orders` | place an order | never | yes |
| `DELETE /accounts/{accountNo}/orders/{orderId}` | cancel an order | never | yes |

The full list of what DNSE offers and what vth uses is in
[EquitySI/vth#1155](https://github.com/EquitySI/vth/issues/1155).

## Limits

- DNSE counts requests per second, hour and day. When a count is used up, vth says so and waits; your sign-in stays.
- DNSE lists today's orders only. vth keeps the fills it has read.
- A holding that cannot be read is an error. It is never shown as zero or left out.
- An event of the stream only tells vth to read the account again. No fill is taken from an event.
- An order with a price between two steps of 100 VND or a size that is no whole lot is refused. It is never rounded.
- When no clear answer comes to an order, vth shows its state as unknown and never sends it again. Look for it in
  DNSE's sandbox before you order again.
- The sandbox gives no list of executions, so vth books a fill when the order is finished: filled, or cancelled after
  a part.
- This version was tested on recorded answers with made-up numbers, not on DNSE's own servers.
