# Contributing a connector

A connector is a Python package that trades one venue's LIVE environment for vth: it places and
cancels orders and reads balances, positions and fills through the core's connector contract.

## The layout

```
connector/<owner>/<name>/
  README.md        the plugin's page in vth: front matter, text and pictures
  assets/          the pictures
  pyproject.toml   the manifest, with the version
  src/             the Python package
  tests/           pytest
  docs/            guides for people
  .agents/skills/  the skill for an agent
  Makefile         make check, make check-static, make build in this folder
```

All code is in `src/`. No folder is named after a version: the version is a value in the manifest.

The owner is your GitHub login in lower case. A pull request may only touch folders of its author's
login, and holds one entry.

## The name

Name the plugin for what it does, without your login: `trading-stats`, not
`kimnt93-trading-stats`. vth shows `<owner>/<name>`, so the owner is there already. Another owner
may use the same name. You may not use one name for two kinds.

## Start

1. Fork EquitySI/vth-community and run `make install` at the root once.
2. Run `make new TYPE=connector OWNER=LOGIN SLUG=NAME` at the root. It copies the template to
   `connector/LOGIN/NAME/` and writes your identity in it.
3. Write the connector in `src/`, smallest step first, with a test in `tests/` for each behaviour.
4. Write `README.md` for the person who installs the plugin, and put your own pictures in `assets/`.
   Replace every placeholder of the template; `make check` names each file that still holds one
   (ENT-PLACEHOLDER).
5. Run `make check` and `make build` in the entry's folder until both exit 0.
6. Open one pull request with only your entry's folder.

## README.md

It is the plugin's page in vth. It starts with YAML front matter:

| Key | Holds |
|---|---|
| `kind` | `connector` |
| `title` | the name people see |
| `summary` | one line, 140 characters at most |
| `tags` | 1 to 8 tags of `[a-z0-9-]`; `vth-community` is one of them |
| `license` | an SPDX id the catalog accepts, such as `MIT` |
| `support_url` | where people ask for help (an `https://` URL) |
| `changelog` | a note for every version, the version quoted (`"1.0.0": ...`) |
| `cover`, `screenshots` | optional pictures for the list: `{file: assets/<name>.webp, alt: "..."}`, 1280x720 |
| `repository` | optional: the plugin's own repository, `https://github.com/<login>/<name>` |
| `former_names` | optional: names this plugin or its repository had before, so that the old name still finds it |

The text below it is markdown for the person who installs the plugin.

- A picture stands where you write it, alone on its line: `![what it shows](assets/<file>)`.
- A picture lies directly in `assets/`. It is a PNG, JPEG or WebP, not animated, of at most 400 KB
  and 4,096 pixels a side. A README has at most 12, and an entry at most 3 MB of pictures.
- No HTML, no picture from another address, links only to `https://`.
- vth shows the README and the pictures of the release. People see a fix of the README with the next
  release.

## Release a version

1. Raise `[project].version` in `pyproject.toml`.
2. Change `src/` and its tests.
3. Add the version's note to `changelog` in `README.md`, and new pictures if the screen changed.
4. Merge. That commit is the release. The catalog workflow writes it to `index.json` and sets the
   tag `connector/<owner>/<name>/v<version>`.

A released version never changes: `make check` refuses a change of `src/`, or of what
`pyproject.toml` builds, under a released version. Every release stays installable with `vth plugins
install <owner>/<name> --version <version>`.

## Your own repository

A plugin may live in a repository of its own. The example repositories, such as
`kimnt93/trading-stats`, show how one checks itself.

- The repository has the plugin's name, without your login.
- Its root holds what the entry's folder holds here.
- A release is the tag `v<version>`, with a GitHub release for people. The tag equals the version in
  the manifest, and it never moves.
- To yank a release, add the tag `yanked/v<version>`. Never delete a release tag.
- Its CI checks out the whole history (`fetch-depth: 0`), so that the check can compare with the
  released tag.
- The topic `vth-community` lets the catalog's collector find it.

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
