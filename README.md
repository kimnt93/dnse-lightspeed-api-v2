---
kind: connector
title: "DNSE sandbox, read only"
summary: "A DNSE OpenAPI connector for the sandbox (UAT) only and read only: balances, positions, orders, fills, quotes. It sends no order."
tags: [vth-community, broker, dnse, vietnam, sandbox, read-only]
license: MIT
support_url: https://github.com/kimnt93/dnse-lightspeed-api-v2/issues
changelog:
  "1.0.1": "The code is in src/. Not released: the DNSE address of this version no longer answers."
  "1.0.0": "The first version: the DNSE sandbox, read only. Submit and cancel refuse; no OTP or trading token is requested."
---

DNSE sandbox, read only is a broker connector for vth, id `kimnt93-dnse-sandbox`. It reads a
DNSE OpenAPI sandbox (UAT) account: the sub-accounts, the cash balance, the stock positions,
today's orders and their fills, the listed HOSE, HNX and UPCoM stocks and the latest quote.

## What it refuses

It is sandbox only and read only, and the code proves both before anything is sent:

- An account in any environment but SANDBOX is refused when it is opened.
- A base URL that is not `https://openapi-uat.dnse.com.vn` (port 443, no user information, the
  exact host) is refused when the account is opened. The host is a constant in the code
  (`guard.py`); no field, option or environment variable changes it.
- `submit` and `cancel` refuse with `CONNECTOR_HALTED` (reason `sandbox_read_only`) and send
  nothing. It never asks for an OTP or a trading token, which only order entry needs.
- Every request is checked twice before it is sent, on the request and in the HTTP transport:
  anything but a GET over https to the sandbox host is refused and nothing is sent.

The guard follows the core's demo-only guard (`vector_trading.connectors.demo_guard`): the same
URL rules, read by two parsers. With `VT_DEMO_ONLY=1` the core allows only its own `dnse-sandbox`
and `binance-sandbox` connectors, so it refuses this one too.

## Hosts and what it sends

One host, `openapi-uat.dnse.com.vn`, and only once a person adds a sandbox account with a DNSE
sandbox API key and secret. Each request is a GET signed as DNSE asks (HMAC-SHA256 of the method,
the path, a date and a nonce): it carries the API key, the date, the nonce and the signature in
its headers, and the sub-account id and a symbol in its path or query. The secret signs the
request and is never sent. No credential is in this repository; the tests use made-up values and
a recording transport, and open no socket.

## Use it

Install it with `vth plugins install`, add an account with
`vth connectors add kimnt93-dnse-sandbox --account main` (it takes the connector's one
environment, SANDBOX), and enter the sandbox key and secret at
`vth connectors auth kimnt93-dnse-sandbox:main`. The core's own
`dnse-sandbox` connector is the one that trades the sandbox; this one only reads it.

## Check it

`make install` once, then `make check`: the checker of the vth community catalog
(EquitySI/vth-community at the commit in `checker.txt`, with the core it pins) runs the core
checker, `python -m vector_trading.extensions.check --type connector`, and the tests in
`tests/`. CI runs the same with no secret.

`docs/` holds the guides of this kind, and `.agents/skills/connector-developer/SKILL.md` the
contract and the checks for an agent.
