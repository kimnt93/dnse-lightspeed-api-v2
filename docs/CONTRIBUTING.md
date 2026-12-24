# Contributing a connector

## The layout

```
connector/<owner>/<name>/
  README.md        the listing: front matter and the markdown description
  assets/          the cover and screenshots the listing names (optional)
  pyproject.toml   the manifest, with the version
  src/             the Python package
  tests/           the tests, run by pytest
  docs/            guides for people
  .agents/skills/  the skill for an agent
  Makefile         make check, make check-static, make build in this folder
```

All code is in `src/`. No folder is named after a version: a version is a release tag.
Entries the catalog already lists keep the former version folder until
EquitySI/vth-community#40 and #41; the catalog takes a new entry with `src/` after #40.

The owner is your GitHub login in lower case. A pull request may only touch folders of its
author's login, and holds one entry.

## The listing

`README.md` starts with YAML front matter:

| Key | Holds |
|---|---|
| `kind` | `connector` |
| `title` | the name people see |
| `summary` | one line, 140 characters at most |
| `tags` | 1 to 8 tags of `[a-z0-9-]` |
| `license` | an SPDX id the catalog accepts, such as `MIT` |
| `support_url` | where people ask for help (an `https://` URL) |
| `changelog` | a note for every version, the version quoted (`"1.0.0": ...`) |
| `cover`, `screenshots` | optional: `{file: assets/<name>.webp, alt: "..."}`, 1280x720 |

The description below the front matter is markdown: no HTML, images only from `assets/`, links
only to `https://` URLs.

## A new version

Raise `[project].version` in `pyproject.toml`, change `src/` and `tests/`, and add the version's
note to `changelog` in `README.md`. The version is a release: its tag, `v<version>` in a repository
of the plugin's own, fixes what `src/` held on that day. No folder is copied, and a released version
never changes. The catalog workflow writes the version's line after the merge.

## Checks

| Command | Runs |
|---|---|
| `make check TYPE=connector ENTRY=<folder>` | the core checker, the entry's tests |
| `make check-static` (in the entry folder) | the checks that run none of its code |
| `make build TYPE=connector ENTRY=<folder>` | the entry built and loaded as `vth plugins install` does |

A finding names its rule (`ENT-*`, `MAN-*`, `SYN-*`, `CON-*`, `HC-*`, `SEC-*`), file and line. Fix
the cause; there is no ignore comment.

## The pull request

Title it `feat(connector/<owner>/<name>): <what it adds>`. The body says what the entry does, which
hosts it reaches and what it sends there, and pastes the `make check` summary. CI runs the same
checks with no secret. A maintainer reviews and merges; the catalog line appears after the merge.
