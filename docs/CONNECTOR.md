# How this connector is built

## The parts

| Part | Holds |
|---|---|
| `src/vth/community_kimnt93/dnse_lightspeed_api_v2/live.py` | `dnse-lightspeed-api-v2`: its id, hosts and capabilities |
| `.../sandbox.py` | `dnse-lightspeed-api-v2-sandbox`: the same for the sandbox, its one-time code step and its orders |
| `.../key.py` | what is the live connector's own: the sign-in with the key and the secret alone, and the refusal of every order |
| `.../reads.py` | the requests each side may send; any other is refused before it is made |
| `.../stream.py` | the words of DNSE's event stream |
| `.../_dnse/` | a copy of `shared/dnse/` of EquitySI/vth-community: signing, requests, answers, errors, fills, and DNSE's stand-in for tests. `NOTES.md` there names the DNSE pages it follows |

The core of vth owns the account, the fill journal, the HTTP client, the WebSocket and the right to order. The
connector only translates.

## The sign-in

Both connectors ask for the key and the secret and sign `GET /accounts`. When DNSE accepts it, the live account is
signed in; a new process does the same with the stored key.

The sandbox account then needs the one-time code. DNSE gives a trading token for it, good for 8 hours. The core
stores the token encrypted, so a new process goes on with it. Without a valid token vth asks for the code and sends
nothing: no order, no cancel and no read. An account that is signed in with the key alone stays, and is asked for
the code.

The core gives a connector without orders a client that sends `GET` only. That holds for the live connector.

## An order

The order, the cancel and their checks are those of `_dnse/`; this package adds no other way to send one. The core
checks the right to order, the cap and the id before the connector is asked. `reads.py` lets the trading token go
with `POST /accounts/{accountNo}/orders` and `DELETE /accounts/{accountNo}/orders/{orderId}`, for the sandbox, and with
no other request.

A cancel reads the order first. It is sent only when the order is open and still the one that was sent.

## The stream

The core opens the connection, holds DNSE's times (30 seconds to sign in, one minute to answer a ping) and connects
again after a drop. `stream.py` says what to send and what a message means:

| Message | Becomes |
|---|---|
| `order.STOCK` | `OrdersChanged`: the core reads the open orders and the fills |
| `position.STOCK` | `AccountChanged`: the core reads the account |
| `top_price.G1` (live) | `QuoteChanged`: the best bid and offer, to show |
| `security_definition.G1` (live) | `RulesChanged`: the price band and a halt, to show |
| `ping` | a `pong` with the same time |
| anything else | an error that the core counts; the connection stays |

DNSE's pages show the fields of the data messages and not the letter in `T` that tells them apart. The letters are
those of DNSE's own [SDK](https://github.com/dnse-tech/openapi-sdk). DNSE's guide allows 200 channels on a
connection and the answer to a sign-in names 100: the lower one counts, two for each symbol and two for the account.

## The rules and their tests

| Rule | Test |
|---|---|
| the live connector refuses submit, cancel and enable with zero requests, also when only the core refuses | `test_live_refuses.py` |
| both classes meet the core's contract | `test_contract.py` |
| a full round sends the rows of the README's table and no other request; the live one sends `GET` only | `test_requests.py` |
| LSO-R1: an order, a cancel and an enable reach DNSE only from the sandbox connector | `test_order_rules.py`, `test_live_refuses.py` |
| LSO-R2: only a limit order for the day, in whole lots and on the price step, is sent; a reduce-only one is refused | `test_order_rules.py` |
| LSO-R3: price and quantity reach DNSE as given, as whole numbers | `test_order_rules.py` |
| LSO-R4: an order is worth at most the account's cap | `test_order_rules.py` |
| LSO-R5: one `client_order_id` makes at most one order request | `test_order_rules.py` |
| LSO-R6: an order without a clear answer is unknown and is not sent again | `test_order_rules.py` |
| LSO-R7: a used-up limit sends nothing again and keeps the trading token | `test_order_rules.py` |
| LSO-R8: a cancel is sent only for an open order of this home that is still the same at DNSE | `test_order_rules.py` |
| LSO-R9: without a valid trading token no order and no cancel is sent | `test_order_rules.py` |
| LSO-R10: the fills of an order add up to what DNSE filled, each once, with and without the stream | `test_order_rules.py` |
| LSO-R11: the only writes are one order, one cancel and the two sign-in calls | `test_order_rules.py` |
| a 404, a 429 and a 403 `OA-401` are named for what they are on every request | `test_requests.py` |
| missing market data, an unknown list of holdings and an unreadable number are errors | `test_requests.py` |
| an event starts a read and books no fill | `test_stream.py` |
| install, add, sign in, read, follow the stream, order, cancel and remove, in a new process | `test_functional.py` |

No test opens a connection to another machine, and every key and number in them is made up.

## Change it

- Never edit `_dnse/`. Change `shared/dnse/` in EquitySI/vth-community, move `checker.txt` to that commit, run
  `make install`, and copy the folder again. `make check` compares every file.
- A new request needs a row in `reads.py` and in the table of `README.md`.
- The ids, the hosts and the meaning of an order, a fill or a balance do not change in a released version.
