---
kind: connector
title: "DNSE Lightspeed API v2"
summary: "Reads a DNSE account of Vietnamese shares (HOSE, HNX, UPCoM), real or in DNSE's sandbox, and follows its events."
tags: [vth-community, broker, dnse, vietnam, stream]
license: MIT
support_url: https://github.com/kimnt93/dnse-lightspeed-api-v2/issues
former_names: [dnse, dnse-sandbox, kimnt93-dnse]
changelog:
  "2.0.0": "Two new connectors: one reads a real account, one reads DNSE's sandbox. Both follow the account's event stream. Add your account again under the new name."
  "1.0.0": "The first version: the DNSE sandbox, read only."
---

DNSE Lightspeed API v2 shows a DNSE stock account in vth: cash, buying power, holdings, today's orders and
their fills. It follows the account's event stream, so a change shows soon after it happens.

## What it connects

| Connector | Account | Requests | Event stream |
|---|---|---|---|
| `dnse-lightspeed-api-v2` | your real DNSE account | `openapi.dnse.com.vn` | `ws-openapi.dnse.com.vn` |
| `dnse-lightspeed-api-v2-sandbox` | an account on DNSE's sandbox, with test money | `sb-openapi.dnse.com.vn` | `ws-sb-openapi.dnse.com.vn` |

## What it can and cannot do

- **The live connector never places or cancels an order.** It only reads, in this version and in later ones. Use
  DNSE's own app to trade.
- The sandbox connector does not place orders in this version.
- Both read cash, buying power, holdings, today's open orders and today's fills. Shares only: no derivatives.
- The live connector also reads the list of shares, the day's price band and the best bid and offer, and follows
  them for the symbols you watch, at most 49 at a time.
- The sandbox has no market data. vth says so; it shows no empty list and no made-up price.

## Before you start

- **One connector per sandbox account.** Use a DNSE account in only one of `dnse-sandbox` and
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

**A sandbox account.** Make a key for the [DNSE sandbox](https://developers.dnse.com.vn/docs/guide/sandbox/), pick
`dnse-lightspeed-api-v2-sandbox` and enter the key and the secret of the sandbox.

```sh
vth connectors add dnse-lightspeed-api-v2-sandbox --account demo --env sandbox
vth connectors auth dnse-lightspeed-api-v2-sandbox:demo
```

Neither connector asks for a one-time code: DNSE needs one only to trade.

If your key has more than one sub-account, vth reads the first one that DNSE lists.

## Hosts and what it sends

It talks to the four DNSE hosts in the table above and to no other. No setting changes a host.

- Each request carries the API key, the time, a number used once and a signature. The API secret makes the
  signature and is never sent. The address holds the sub-account number, an order number or a symbol.
- The event stream sends the same kind of sign-in, then the names of the channels and the symbols you watch.
- Every request is a `GET`. Neither connector asks DNSE for a one-time code or a trading token.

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

The full list of what DNSE offers and what vth uses is in
[EquitySI/vth#1155](https://github.com/EquitySI/vth/issues/1155).

## Limits

- DNSE counts requests per second, hour and day. When a count is used up, vth says so and waits; your sign-in stays.
- DNSE lists today's orders only. vth keeps the fills it has read.
- A holding that cannot be read is an error. It is never shown as zero or left out.
- An event of the stream only tells vth to read the account again. No fill is taken from an event.
- This version was tested on recorded answers with made-up numbers, not on DNSE's own servers. That DNSE's sandbox
  answers these reads without a trading token is not proven yet.
