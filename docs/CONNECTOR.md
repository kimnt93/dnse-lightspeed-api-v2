# How this connector is built

## The parts

| Part | Holds |
|---|---|
| `src/vth/community_kimnt93/dnse_lightspeed_api_v2/live.py` | `dnse-lightspeed-api-v2`: its id, hosts and capabilities |
| `.../sandbox.py` | `dnse-lightspeed-api-v2-sandbox`: the same for the sandbox |
| `.../key.py` | the sign-in of both: the key and the secret alone |
| `.../reads.py` | the requests each side may send, and the refusal of every order |
| `.../stream.py` | the words of DNSE's event stream |
| `.../_dnse/` | a copy of `shared/dnse/` of EquitySI/vth-community: signing, requests, answers, errors, fills, and DNSE's stand-in for tests. `NOTES.md` there names the DNSE pages it follows |

The core of vth owns the account, the fill journal, the HTTP client, the WebSocket and the right to order. The
connector only translates.

## The sign-in

Both connectors ask for the key and the secret and sign `GET /accounts`. When DNSE accepts it, the account is signed
in. A new process does the same with the stored key. `_dnse/` also knows DNSE's one-time code and trading token, which
only an order needs: no request here asks for either, and the core gives a connector without orders a client that
sends `GET` only.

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
| a full round sends the rows of the README's table and no other request; both send `GET` only | `test_requests.py` |
| a 404, a 429 and a 403 `OA-401` are named for what they are on every request | `test_requests.py` |
| missing market data, an unknown list of holdings and an unreadable number are errors | `test_requests.py` |
| an event starts a read and books no fill | `test_stream.py` |
| install, add, sign in, read, follow the stream and remove, in a new process | `test_functional.py` |

No test opens a connection to another machine, and every key and number in them is made up.

## Change it

- Never edit `_dnse/`. Change `shared/dnse/` in EquitySI/vth-community, move `checker.txt` to that commit, run
  `make install`, and copy the folder again. `make check` compares every file.
- A new request needs a row in `reads.py` and in the table of `README.md`.
- The ids, the hosts and the meaning of an order, a fill or a balance do not change in a released version.
