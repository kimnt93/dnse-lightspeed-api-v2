---
name: connector-developer
description: Build or change a vth community connector entry in this folder, from the template to a pull request that `make check` passes. Use when asked to write, fix or release this entry.
---

# connector-developer

## Purpose

A connector is a Python package that trades one venue's LIVE environment for vth: it places and
cancels orders and reads balances, positions and fills through the core's connector contract. It
lives in `connector/<owner>/<name>/` of EquitySI/vth-community. `vth plugins install` installs it
after the repository's checks pass.

## When to use

- You are asked to build, change, fix or release this connector entry.
- You are starting a new connector: run `make new TYPE=connector OWNER=<login> SLUG=<name>` at the
  repository root first. It copies `_template/connector` and writes your identity.

## The contract

Files: `pyproject.toml` (`[tool.vth] kind = "connector"`, `hosts`, `sends`, `credentials`, one
entry point in `vector_trading.connectors`), `src/vth/community_<owner_>/<name_>/__init__.py`,
`tests/test_contract.py`.

- A connector class with `id`, `name`, `version`, `description`, `contract_revision = 2`,
  `capabilities`, and `hosts` and `base_urls` per `Environment`.
- A community connector serves LIVE only, under the venue's own id. The core ships the sandbox
  halves (`<venue>-sandbox`).
- The template starts as the core's in-memory `FakeConnector` under your id, so every contract test
  passes from the first commit and no order leaves the machine. Then change the base class to
  `vector_trading.extensions.contracts.Connector` and write each `async` method against the venue
  through the core's `Http`.
- Every base URL is on a host in `hosts`; any other host is refused. `credentials` names every field
  the connector asks the account for.

The code is in `src/`, and no folder is named after a version: a version is a release tag.
Entries the catalog already lists keep the former version folder until
EquitySI/vth-community#40 and #41; the catalog takes a new entry with `src/` after #40.

Every entry also has `README.md`: YAML front matter (`kind`, `title`, a `summary` of 140
characters at most, `tags`, `license`, `support_url`, a `changelog` note for every version, and an
optional `cover` and `screenshots` in `assets/`, 1280x720) and a markdown description (no HTML,
images only from `assets/`, links only `https://`). `docs/CONTRIBUTING.md` has the layout and
`docs/CONNECTOR.md` the details of this kind.

## Start

1. Read this file, the repository's `AGENTS.md`, `docs/` and the template's code comments.
2. `make new TYPE=connector OWNER=<login> SLUG=<name>`. The owner is your GitHub login in lower case.
   A pull request may only touch folders of its author's login.
3. `make check TYPE=connector ENTRY=connector/<login>/<name>` fails on the placeholder rule
   (ENT-PLACEHOLDER). That is expected until step 4 of Build it.

## Build it

1. Change the example behaviour to yours, smallest step first, and keep `make check` green after
   each step.
2. Replace every value that names the example (the vendor, host or market) with yours.
3. Write the tests for what you added.
4. Replace every placeholder mark of the template (ENT-PLACEHOLDER names each file): the
   `summary` and the description in `README.md`.
5. For a new version, raise `[project].version` in `pyproject.toml`, change `src/`, and add the
   version's note to `changelog` in `README.md`. A version is a release tag; no folder is copied.
   The catalog workflow adds the version's line after the merge.

## Prefer built-ins

- The core ships the `binance`, `bybit`, `okx` and `dnse` venues
  (`vector_trading.connectors.venues`) and the legacy package `vth_connectors`
  (`connector/equitysi/connectors`). Do not write a connector for a venue the core already trades.
- Use the core's models (`vector_trading.connectors.models`: `Environment`, `Fill`, ...), its
  credential handling (`vector_trading.connectors.auth`) and its `Http`. Do not reimplement retries,
  rate limits or the fill journal.

## Checks

`make check TYPE=connector ENTRY=<folder>` (or `make check` in the entry folder) runs:

- the core checker, `python -m vector_trading.extensions.check`: entry, manifest, syntax,
  contract, hard-coded hosts and orders, secrets;
- pytest: `tests/test_contract.py` runs the core's connector contract suite against the class,
  offline.

Its rules are listed with their fixtures in the core (`vector_trading/extensions/rules.py`). Each
finding names its rule, file and line. Fix the cause; there is no ignore comment.

## Commands

| Command | Does |
|---|---|
| `make new TYPE=connector OWNER=<login> SLUG=<name>` | the entry from its template (repository root) |
| `make check` | every check of this entry (entry folder) |
| `make check-static` | the checks that run none of its code |
| `make build` | the entry built and loaded as `vth plugins install` does |
| `make check` (repository root) | the catalog and every entry your branch changed |

## Do not

- This is a money path. Do not change order, fill, position or balance semantics without a replay
  test, and do not guess decimals: use `Decimal`.
- Do not contact a host `hosts` does not name, and do not log or store a credential.
- Do not ship a sandbox environment; the core owns those.
- Do not put a real key, account or venue answer in the tests: fake values only.
- Do not change `src/` of a released version without a new version, and do not make a folder named
  after a version.
- Do not edit `index.json`: the catalog workflow writes it after the merge.
- Do not touch another owner's folder, `_template/`, `scripts/` or `.github/` in an entry's pull
  request.
- Do not add a secret, a token or a credential anywhere. CI needs none.

## Definition of done

- `make check TYPE=connector ENTRY=<folder>` exits 0 with no placeholder left.
- `make build TYPE=connector ENTRY=<folder>` exits 0.
- Every behaviour you added has a test, and `README.md` has the version's `changelog` note.
- `git status` shows only files in your entry's folder.

## PR

- One entry per pull request, from a branch of your fork, opened by the owner's login.
- Title: `feat(connector/<owner>/<name>): <what it adds>`. The body says what it does, which hosts it
  reaches and what it sends there, and pastes the `make check` summary.
- CI (`.github/workflows/check.yml`) runs the same `make check` with no secret. A maintainer
  reviews and merges; the catalog line appears after the merge.
