# How this connector is built

## The parts

| Part | Holds |
|---|---|
| `src/vth/community_kimnt93/dnse_lightspeed_api_v2/live.py` | `dnse-lightspeed-api-v2`: its id, hosts and capabilities |
| `.../sandbox.py` | `dnse-lightspeed-api-v2-sandbox`: the same for the sandbox, its one-time code step and its orders |
| `.../key.py` | what is the live connector's own: the sign-in with the key and the secret alone, and the refusal of every order, every cancel and their checks |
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

`check_order` and `check_cancel` say, with `GET` requests only, whether an order or a cancel would be refused.
`submit` and `cancel` use the same check: one that passed at most 60 seconds before for the same order, else they
make it themselves first. Then each sends its one request. `_dnse/NOTES.md` has the details. The live connector
refuses in both checks as in `submit` and `cancel`, with no request.

A cancel is sent only when the order is open and still the one that was sent.

## The order that was sent

DNSE keeps no id of ours, and may give a number again on another day. An order is ours when its number, its content
and, on the sandbox, its send time fit: DNSE created it at most 5 minutes before or after the acknowledgement that
vth stored, and the difference of the clocks only widens that. Any other order is `dnse-<number>`, with its fills,
and no cancel request is sent for it. On live, with an older vth and without one of the two times, number and
content decide; a time that does not fit is then only logged. `_dnse/NOTES.md` has the details.

## A read of the fills

The order list is read every time. An order whose fills are settled is answered from memory while its line of the list
stays the same; every other order with a filled quantity, or that is filled, is asked for again. With a cursor a final
order that did not change since 2 minutes before it is not asked. `_dnse/settled.py` holds what is kept and when, in
memory only, for each environment, key and account number, and `_dnse/NOTES.md` has the details. The sandbox gives a
fill no price: its order is settled all the same, and the price stays unknown (DNO-R21).

A page is complete up to its cursor. While the fills of a finished order do not add up yet, the page ends before that
order, for less than 2 minutes after its last change on DNSE's clock. Then the read goes on. The page names the order
in `incomplete`, and later reads ask for it again. The order list decides what a page may hold: a fill from the order
detail has the quantity of the list, and the executions of an open order go up to it. No other read, no order and no
cancel waits, and no request is new.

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
| the live connector refuses submit, cancel, both checks and enable with zero requests, also when only the core refuses | `test_live_refuses.py` |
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
| REMB-R1: an order has our id only while DNSE's number still holds the order that was sent: number, content and, where the time decides, send time | `test_r8_no_cancel_when_the_number_is_another_order_now` and `test_dno_r4_*` in `test_order_rules.py` |
| DNO-R1: both reads of an order describe the same one: number, symbol, side, quantity, price. Else the read is `VENUE_UNAVAILABLE`, nothing is stored and the cursor stays | `test_reads_describe_same_order` and `test_dno_r1_*` in `test_order_rules.py` |
| DNO-R2: the creation time decides only in an environment where it was checked: the sandbox, never live. Elsewhere a time that differs is logged and the read goes on | `test_created_date_decides_only_where_checked` and `test_live_time_never_stops_a_read` in `test_order_rules.py` |
| DNO-R3: an order without a known answer is looked for from its send to 5 minutes after it, on DNSE's clock | `test_find_order_has_an_upper_time_limit` and `test_dno_r3_*` in `test_order_rules.py` |
| DNO-R4: an order is named by its number, its day and its send time | `test_an_order_is_named_by_number_day_and_send_time` and `test_dno_r4_*` in `test_order_rules.py` |
| DNO-R5: a cancel is sent only for an open order that DNO-R4 names | `test_cancel_uses_the_send_time` and `test_dno_r5_*` in `test_order_rules.py` |
| DNO-R6: without a send time or a creation time, and on live, number and content decide | `test_without_a_time_the_content_decides` and `test_dno_r6_*` in `test_order_rules.py` |
| DNO-R7: the check refuses exactly the orders that `submit` refuses, with the same code, and sends `GET` only | `test_the_check_refuses_what_submit_refuses` and `test_dno_r7_*` in `test_order_rules.py`; `test_a_check_sends_get_only_and_changes_no_request` in `test_requests.py` |
| DNO-R8: an order request leaves only for an order whose own check passed at most 60 seconds before | `test_submit_uses_only_its_own_check` and `test_dno_r8_*` in `test_order_rules.py` |
| DNO-R9: a cancel request leaves only after a check that found the order open and to be the one that was sent | `test_a_cancel_follows_its_check` and `test_dno_r9_*` in `test_order_rules.py` |
| DNO-R10: a read that leaves orders out returns the same fills, under the same names, as a read that asks for every order | `test_the_fills_are_those_of_a_full_read` and `test_dno_r10_*` in `test_order_rules.py` |
| DNO-R11: only a settled order is kept: final, its fills add up, and 2 minutes old | `test_only_a_settled_order_is_kept` and `test_dno_r11_*` in `test_order_rules.py` |
| DNO-R12: requests for one read follow the number of orders that changed, not of all orders. 24 orders finished 10 minutes apart: at most 50 requests, then at most 2 in the process, and at most 4 in a new one with the last cursor | `test_old_orders_cost_no_requests` and `test_dno_r12_*` in `test_order_rules.py`; `test_a_read_that_leaves_orders_out_sends_only_requests_of_a_full_read` in `test_requests.py` |
| DNO-R13: a list of orders is read to its end, or the read fails | `test_the_order_list_is_read_to_its_end` and `test_dno_r13_*` in `test_order_rules.py` |
| DNO-R14: a page of fills ends before the oldest waiting order, and its cursor stops there | `test_a_page_is_complete_up_to_its_cursor` and `test_dno_r14_*` in `test_order_rules.py` |
| DNO-R15: an order is waited for less than 2 minutes after its `modifiedDate`, and never without a measured clock. Then the read goes on and names it | `test_an_order_is_waited_for_at_most_two_minutes` and `test_dno_r15_*` in `test_order_rules.py` |
| DNO-R16: a fill that comes later is returned once by a read from before it | `test_a_later_fill_is_booked_once` in `test_order_rules.py` |
| DNO-R17: a waiting order delays the read of the fills only | `test_only_the_fills_wait` in `test_order_rules.py`; `test_a_page_that_ends_early_sends_the_requests_of_a_whole_one` in `test_requests.py` |
| DNO-R18: a fill from the order detail is returned only for an order that is finished in the order list, with the quantity the list names: `quantity` when filled, else `fillQuantity` | `test_the_detail_and_the_list_name_one_quantity` and `test_dno_r18_*` in `test_order_rules.py` |
| DNO-R19: an execution of an open order is in the page only up to the quantity of the list, for less than 2 minutes after its own time | `test_an_open_order_gives_what_the_list_names` and `test_dno_r19_*` in `test_order_rules.py` |
| DNO-R20: without market data an order is checked with tick 100 VND and lot 100, whatever profiles the core ships | `test_dno_r20_*` in `test_order_rules.py` |
| DNO-R21: an unknown price keeps no order from being settled on the sandbox, when the fill comes from the order detail. It stays unknown | `test_dno_r21_an_unknown_price_can_be_settled` and `test_dno_r21_*` in `test_order_rules.py`; `test_dno_r21_*` in `test_seen_answers.py` |
| a caller that asks the check before it stores and sends stores no refused order | `test_a_caller_that_checks_first_stores_no_refused_order` in `test_order_rules.py` |
| a 404, a 429 and a 403 `OA-401` are named for what they are on every request | `test_requests.py` |
| missing market data, an unknown list of holdings and an unreadable number are errors | `test_requests.py` |
| the sandbox connector reads each answer in the shape that DNSE's sandbox sent, with exactly its fields | `test_the_sandbox_answers_in_its_real_shape` and the other tests of `test_seen_answers.py` |
| an event starts a read and books no fill | `test_stream.py` |
| install, add, sign in, read, follow the stream, order, cancel and remove, in a new process | `test_functional.py` |

The tests of the sandbox connector run on answers in the shape that DNSE's sandbox sent (`_dnse/NOTES.md`, "What the
sandbox answers"), where a fill has no price and no fee. A test that needs the price of a fill, its executions or times
with microseconds uses the form of DNSE's document and says so: `prices=True`, or a list of executions. The core's
contract suite uses that form too, because it reads the list of shares.

No test opens a connection to another machine, and every key and number in them is made up.

## Change it

- Never edit `_dnse/`. Change `shared/dnse/` in EquitySI/vth-community, move `checker.txt` to that commit, run
  `make install`, and copy the folder again. `make check` compares every file.
- A new request needs a row in `reads.py` and in the table of `README.md`.
- The ids, the hosts and the meaning of an order, a fill or a balance do not change in a released version.
