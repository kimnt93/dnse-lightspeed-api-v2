---
name: connector-developer
description: Build or change a vth community connector entry in this folder, from the template to a pull request that `make check` passes. Use when asked to write, fix or release this entry.
---

# connector-developer

## Purpose

This package reads a DNSE account for vth through the core's connector contract: balances, positions, orders,
fills and events. `dnse-lightspeed-api-v2` reads a real account, sends `GET` only and never orders.
`dnse-lightspeed-api-v2-sandbox` reads one on DNSE's sandbox; only this one also places and cancels orders, with
test money. It lives in its own repository and is checked as
`connector/kimnt93/dnse-lightspeed-api-v2` of EquitySI/vth-community. `vth plugins install` installs it.

## When to use

- You are asked to build, change, fix or release this connector entry.

## The contract

Files: `pyproject.toml` (`[tool.vth] kind = "connector"`, `hosts`, `sends`, `credentials`, two
entry points in `vector_trading.connectors`), `src/vth/community_kimnt93/dnse_lightspeed_api_v2/`,
`tests/`.

- A connector class with `id`, `name`, `version`, `description`, `contract_revision = 2`,
  `capabilities`, and `hosts` and `base_urls` per `Environment`.
- One class serves one environment: `live.py` `LIVE`, `sandbox.py` `SANDBOX`.
- The live one has `supports_orders = False` and keeps it for good. It signs in with the key alone (`key.py`), sends
  `GET` only and never a `/registration/` address. The core's table of the connectors that may order has no row for
  its id.
- The sandbox one has `supports_orders = True` and a row in that table. It signs in with the key and the one-time
  code. Its only writes are the two `/registration/` calls, one order and one cancel, to `sb-openapi.dnse.com.vn`.
- `reads.py` lists every request with the side that may send it. A request without a row is refused before it
  is made. A new request needs a row there and in the table of `README.md`.
- `stream.py` holds the words of the event stream. An event starts a read; it never carries a fill.
- What signs, sends or reads is in `_dnse/`, a copy of `shared/dnse/` of EquitySI/vth-community at the commit in
  `checker.txt`. Never edit the copy: change `shared/dnse/` there, move `checker.txt`, and copy the folder again.
- Every base URL is on a host in `hosts`; any other host is refused. `credentials` names every field
  the connector asks the account for.
- The connector ids never change: the accounts and the core's table name them.

The code is in `src/`, and no folder is named after a version: the version is a value in the
manifest.

Every entry also has `README.md`, the plugin's page in vth: YAML front matter (`kind`, `title`, a
`summary` of 140 characters at most, `tags`, `license`, `support_url`, a `changelog` note for every
version, and optional `cover` and `screenshots`, 1280x720) and markdown for the person who installs
the plugin, with pictures from `assets/` where they belong (no HTML, links only `https://`).
`docs/CONTRIBUTING.md` has the layout, the picture limits and the release steps, and
`docs/CONNECTOR.md` the details of this kind.

## Start

1. Read this file, `docs/CONNECTOR.md` (the parts, the rules and their tests) and `_dnse/NOTES.md` (the venue
   pages the code follows).
2. `make install` once, then `make check`: it must pass before you change anything.

## Build it

1. Write the test first. A rule of `docs/CONNECTOR.md` that you touch needs its allowed and its refused case.
2. Change the class, `reads.py` or `stream.py`; for `_dnse/`, see the contract above.
3. For a new version, raise `[project].version` in `pyproject.toml` and `version` of both classes, and add its note
   to `changelog` in `README.md`. The maintainer sets the tag after the merge.

## Prefer built-ins

- The core has no venue code: every venue is a package, such as `connector/equitysi/okx-sandbox` and
  the legacy package `connector/equitysi/connectors`. A connector that places orders needs a row in
  the core's table first (`ORDER_ROWS` in `vector_trading/connectors/demo_guard.py`, EquitySI/vth#1189);
  one that only reads needs none.
- Use the core's models (`vector_trading.connectors.models`: `Environment`, `Fill`, ...), its
  credential handling (`vector_trading.connectors.auth`) and its `Http`. Do not reimplement retries,
  rate limits or the fill journal.

## Checks

`make check` runs, on a copy of the files git tracks:

- the core checker, `python -m vector_trading.extensions.check`: entry, manifest, syntax,
  contract, hard-coded hosts and orders, secrets;
- `_dnse/` compared byte for byte with `shared/dnse/`;
- pytest on `tests/`, offline. `docs/CONNECTOR.md` says what each file proves.

Its rules are listed with their fixtures in the core (`vector_trading/extensions/rules.py`). Each
finding names its rule, file and line. Fix the cause; there is no ignore comment.

## Commands

| Command | Does |
|---|---|
| `make install` | the checker of `checker.txt` and the core it names, in `.vth-tools/` |
| `make check` | every check of this entry |
| `make check-static` | the checks that run none of its code |
| `make build` | the entry built and loaded as `vth plugins install` does |

## Do not

- This is a money path. Do not change order, fill, position or balance semantics without a replay
  test, and do not guess decimals: use `Decimal`.
- Do not contact a host `hosts` does not name, and do not log or store a credential.
- Do not add an order, a cancel or a request that is not `GET` to the live connector, and no host to either.
- Do not sign in to a real account, and do not send a request to a DNSE host from a test.
- Do not put a real key, account or venue answer in the tests: fake values only.
- Do not change `src/` of a released version without a new version number, and do not make a folder
  named after a version.
- Do not move or create a tag: a release is the maintainer's.
- Do not add a secret, a token or a credential anywhere. CI needs none.

## Definition of done

- `make check` exits 0 with no placeholder left.
- `make build` exits 0.
- Every behaviour you added has a test, and `README.md` has the version's `changelog` note and shows
  the screen as it is now.

## PR

- The title is a Conventional Commits title. The body says what changed, which hosts it reaches and what it sends
  there, and has the test summary.
- CI (`.github/workflows/check.yml`) runs `make check` with no secret. A maintainer reviews and
  merges.
