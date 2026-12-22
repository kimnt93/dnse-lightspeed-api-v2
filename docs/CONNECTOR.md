# Writing a connector

A connector is one class that speaks the core's connector contract for one venue's LIVE
environment. The core owns the account, the fill journal, retries and rate limits; the connector
only translates.

## Start from the fake venue

The template's class extends the core's `FakeConnector`: an in-memory venue that fills orders at
the price it is given and contacts no host. Every contract test passes from the first commit, and
no order leaves the machine.

## Move to the venue

1. Change the base class to `vector_trading.extensions.contracts.Connector`.
2. Put the venue's host in `hosts` (in the class and in `[tool.vth] hosts` of `pyproject.toml`)
   and its base URL in `base_urls`.
3. Write each `async` method against the venue through the core's `Http`, one method at a time,
   and keep `tests/test_contract.py` green. Record the venue's answers as fixtures with fake ids
   and amounts; never a real key or account.
4. Name every credential field the connector reads in `[tool.vth] credentials`.

## Money

Quantities, prices and fees are `Decimal`. An order, a cancel, a fill or a balance whose meaning
changes needs a test that replays it, and a maintainer's review.
