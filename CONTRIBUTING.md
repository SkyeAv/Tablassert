# Contributing to Tablassert

Thank you for helping make Tablassert reliable. Reliability here includes the developer experience: a new contributor should be able to build, test, and understand the project without guesswork.

## Prerequisites

- Python 3.11 or newer.
- A stable Rust toolchain with `cargo`, `rustfmt`, and `clippy`.
- [uv](https://docs.astral.sh/uv/) for Python dependency and command management.
- GNU Make for the local task runner. `just` is useful in many projects, but this repo uses a minimal `Makefile` so the default loop works on this tree without extra tooling.

## One-time setup

```bash
git clone https://github.com/SkyeAv/Tablassert.git
cd Tablassert
uv sync --group dev --extra cli --extra qc --extra log --extra excel --extra webui
uv run maturin develop --manifest-path rust/Cargo.toml
uv run tablassert --help
```

`uv sync --group dev --extra cli --extra qc --extra log --extra excel --extra webui` installs the development tools plus the CLI runtime, optional QC runtime, loguru logging, Excel (`calamine`) support, and the Web UI server. `maturin develop` builds the PyO3 extension from `rust/` and installs it into the uv-managed environment.

Shortcut:

```bash
make setup
```

## Daily edit/check loop

```bash
# after changing Rust code, or when the extension may be stale
make dev

# fastest focused checks
uv run pytest tests/test_lib.py::test_idxname_single_letter
cargo test --manifest-path rust/Cargo.toml fullmap::tests::clean_strips_matching_and_duplicate_quotes

# before commit
make check
```

Use `make build` when you need a release-mode extension for local performance checks. Normal development should use `make dev`; a release build can hide debug-only behavior and a later debug build replaces the editable extension in the same environment.

## Task runner

The `Makefile` is intentionally small and mirrors the underlying commands:

| Target | Runs |
| --- | --- |
| `make setup` | `uv sync --group dev --extra cli --extra qc --extra log --extra excel --extra webui` and debug `maturin develop` |
| `make dev` | Debug editable extension build |
| `make build` | Release editable extension build |
| `make test` | Python tests with coverage |
| `make test-rust` | Rust tests |
| `make webui-check` | Bun install (`--frozen-lockfile`), Biome format check & lint, SolidJS 2.0 typecheck, Vite build, bundle freshness check, and `bun test` |
| `make lint` | Ruff lint |
| `make fmt` | Ruff format and `cargo fmt` |
| `make fmt-check` | Ruff format check and `cargo fmt --check` |
| `make typecheck` | Pyright |
| `make deadcode` | Vulture dead-code scan (unused functions, methods, classes, and attributes beyond what ruff and pyright catch) |
| `make lint-sql` | Check SQLite query syntax and join structure |
| `make lint-workflows` | Run actionlint on GitHub Actions workflows |
| `make check` | Python, SQL, and workflow lint; format, type, and dead-code checks; Web UI frontend gate (`webui-check`); Python and Rust tests; Clippy |
| `make patch` | Increment the release version's patch part in `pyproject.toml`, `uv.lock`, and `CITATION.cff`, and roll the `CHANGELOG.md` Unreleased section |
| `make minor` | Same as `make patch` for the minor part (resets the patch) |
| `make major` | Same as `make patch` for the major part (resets minor and patch) |
| `make paper-check` | JOSS paper gate: front matter, citation resolution, word budgets |
| `make paper-image` | Build the JOSS paperdraft compiler image (local Docker layer cache) |
| `make paper-pdf` | Compile `paper/paper.pdf` from `paper/paper.md` with Docker |
| `make paper` | JOSS paper gate plus PDF compile |
| `make preprint` | Generate standalone preprint LaTeX (`paper/preprint.tex`) from `paper/paper.md` with pandoc |
| `make preprint-pdf` | Compile the preprint LaTeX to PDF with two XeLaTeX passes |
| `make clean` | Local build/test/doc artifacts |

The three bump targets run `scripts/bump_version.py`, which updates every file a release touches and leaves the changelog prose to you: an existing `## Unreleased` section becomes the dated `## X.Y.Z - YYYY-MM-DD` heading (body kept), and with no Unreleased section an empty dated section opens above the last release. Review the diff, write the release notes, and commit as `chore(release): X.Y.Z`; that commit on main is what triggers the CI, tag, and PyPI publish workflows. CI (`.github/workflows/ci.yml`) runs only on such a release commit or on manual dispatch (`gh workflow run ci.yml --ref main`), not on pull requests, so run `make check` before opening one. The `tablassert-rs` crate in `rust/Cargo.toml` is versioned independently and stays untouched.

Changelog entries accompany the changes they describe: every pull request adds at least one bullet under the `## Unreleased` heading of `CHANGELOG.md`. The pre-push hook enforces this locally; release rolls (`chore(release):`) and dependency bumps (`chore(deps):`) are exempt, recognized by their title or commit subject prefix, and documentation-only pull requests (every changed path is markdown or under `docs/`) are exempt via `--exempt-docs-only`. For an instant local check without pushing, run `uv run python scripts/check_changelog.py --base origin/main`.

## Project layout

```text
src/tablassert/       Python package and CLI
rust/src/             PyO3 Rust extension exposed as tablassert.rs
tests/                Python tests and fixtures
docs/                 MkDocs site
.github/              CI and docs workflows, issue and PR templates
Makefile              Local task runner mirroring the stable commands
mkdocs.yml            Documentation navigation and theme settings
pyproject.toml        Python metadata, dependencies, pytest/ruff settings
rust/Cargo.toml       Rust crate metadata and dependencies
.pre-commit-config.yaml  Local pre-commit quality hooks
```

The layout is deliberately flat. Prefer small, direct changes over new framework layers.

## Quality gates

Run the full local gate before opening a PR:

```bash
make check
```

The stable commands are:

```bash
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run vulture
uv run deptry .
uv run pytest -q
cargo fmt --check --manifest-path rust/Cargo.toml
cargo test --manifest-path rust/Cargo.toml
cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings
```

What the gates cover:

- **Ruff linting and formatting.** The current tree enforces core pycodestyle/pyflakes safety checks plus stale-suppression detection. It also enforces an expanded rule set covering common bug patterns (bugbear), simplifications, Python-version upgrades, pytest style, import order, and comprehensions. Treat `uv run ruff check .` and `uv run ruff format --check .` as the stable interface rather than relying on individual rule codes.
- **Pyright.** Type checking runs through `uv run pyright`; the project is tightening this as a strict-inference ratchet over time.
- **Python tests.** The suite is offline and runs in parallel by default via [pytest-xdist](https://pypi.org/project/pytest-xdist/) (`-n auto` in `pyproject.toml`'s addopts, which also enable `--cov` so coverage is reported inline); Disable parallelism for a single serial run with `pytest -n 0`. CI installs the `ci` dependency group with the `cli`, `qc`, `log`, `excel`, and `webui` extras (`--no-default-groups --group ci --extra cli --extra qc --extra log --extra excel --extra webui`) and runs the suite as a single job rather than sharding it across a matrix of runners: most of a run is fixed overhead (interpreter start, imports, xdist worker spin-up, coverage init) rather than test execution, so splitting the suite would cost more in per-runner setup than it recovers.
- **Rust tests.** `cargo test --manifest-path rust/Cargo.toml` runs the extension's Rust unit tests.
- **Rust style and lints.** `cargo fmt --check` enforces formatting; clippy runs all targets with warnings denied.
- **Dead code.** `uv run vulture` finds unused Python functions, methods, classes, and attributes that ruff and pyright cannot see; its scope and suppressions live in `[tool.vulture]` and `scripts/vulture_whitelist.py` (names used dynamically, like config-vocabulary enum members and pydantic fields). `uv run deptry .` finds unused declared dependencies and imports that only work through a transitive dependency; its ignores live in `[tool.deptry]`. On the Rust side, clippy already denies `dead_code`, and cargo-machete (CI `rust` job and pre-push hook, no local install required) rejects unused crate dependencies.
- **Changelog.** `scripts/check_changelog.py` (pre-push hook) requires every pull request to add a bullet under `## Unreleased` in `CHANGELOG.md` relative to its merge base; release-bump and dependency-bump pull requests are exempt by title prefix.
- **Security.** `.github/workflows/security.yml` is not path-gated: gitleaks scans every PR's commits for leaked secrets, `pip-audit --strict` audits the locked Python environment, and cargo-audit audits `rust/Cargo.lock` against the RustSec database, all on a weekly schedule for main as well. The gitleaks pre-commit hook additionally stops secrets at the commit stage, before they enter history.

## Pre-commit hooks

Install hooks after setup. A bare `pre-commit install` wires up both stages: the config declares `default_install_hook_types: [pre-commit, pre-push]`, so no `--hook-type` flags are needed.

```bash
uv run pre-commit install
```

Hooks are split across two stages so that committing stays cheap while the checks that most often break CI still run before anything leaves your machine.

On every **commit**, fast and auto-fixing:

- `ruff`: fixes lint issues where possible.
- `ruff-format`: formats Python files.
- `gitleaks`: scans staged changes for hardcoded secrets.
- `cargo-fmt`: runs `cargo fmt --check --manifest-path rust/Cargo.toml`.
- `uv-lock-check`: runs `uv lock --check` when `pyproject.toml` or `uv.lock` changes, so a dependency edit that was never relocked fails here instead of as an opaque CI sync error.

On every **push**, the whole-repo gates:

- `pyright`: the same type check CI runs.
- `cargo-clippy`: all targets, warnings denied, including the performance group.
- `lint-sql`: SQLite query lint for Python and `.sql` sources.
- `actionlint`: GitHub Actions lint when workflows or local composite-action metadata change.
- `vulture`: dead-code scan over the `[tool.vulture]` paths.
- `deptry`: dependency-hygiene scan when `src/`, `pyproject.toml`, or `uv.lock` changes.
- `cargo-machete`: unused-Rust-dependency scan when a Cargo manifest changes (the hook builds the tool itself on first run).
- `webui-check`: runs `make webui-check` when `frontend/` or `src/tablassert/_webui_dist/` changes.

The ruff hooks cover the **whole tree**, matching CI's `ruff check .`. They used to be scoped to `src/` and `tests/`, which meant `examples/` could only ever fail in CI.

The full pytest suite and `cargo test` are deliberately in neither stage: they rebuild the Rust extension, which is too slow and too stateful for a commit/push hook, and CI runs them when a release is cut (the Python suite as a single job, deliberately not sharded across a matrix). Use `make check` when you want everything locally.

## Running subsets

```bash
# one Python test
uv run pytest tests/test_lib.py::test_idxname_single_letter

# Python tests by keyword
uv run pytest -k "encoding"

# Rust-only tests
cargo test --manifest-path rust/Cargo.toml

# one Rust test by name
cargo test --manifest-path rust/Cargo.toml fullmap::tests::clean_strips_matching_and_duplicate_quotes
```

## Fullmap development notes

Fullmap builds are the heaviest local workflow. The build tunables are documented in [Fullmap: Build Tunables](docs/fullmap.md#build-tunables-environment); keep that page as the source of truth for spill settings, producer counts, cache sizing, and related environment variables.

If a full BABEL build fails with `EMFILE`, `Too many open files`, or another NOFILE-limit error, raise the shell limit before rerunning:

```bash
ulimit -n 65535
```

If your OS hard limit is lower, raise the system/user NOFILE limit first, then open a new shell and rerun the build.

## Pull requests

- Use conventional commits (`docs:`, `fix:`, `feat:`, `test:`, `chore:`, etc.).
- Keep PRs focused on one concern.
- Include tests or explain why none are needed.
- Run `make check` and include the result in the PR description.
- For documentation changes, also run the docs guards (`uv run pytest tests/test_docs_source_of_truth.py tests/test_docs_cli_coverage.py tests/test_docs_examples.py`) and `uv run mkdocs build --strict`; doc pages are bound to live models, CLI flags, and output by those tests.
- PRs are squash-merged to `main`; write commits and PR titles so the squashed history stays clear.

## Getting help

- **Usage questions:** open an issue with the `question` label at
  [github.com/SkyeAv/Tablassert/issues](https://github.com/SkyeAv/Tablassert/issues).
- **Bugs and feature requests:** use the bug-report or feature-request template in the same tracker,
  with reproduction steps, the command you ran, its full output, `tablassert --version`, and your OS
  and Python version.
- **Documentation drift:** the published site at
  [skyeav.github.io/Tablassert](https://skyeav.github.io/Tablassert/) is the reference for the CLI,
  configuration schema, and API. When prose and source disagree, `src/tablassert/models.py` and
  `src/tablassert/cli.py` are the authority; file an issue for the drift.
- **Security problems:** do not open a public issue. Email the maintainers listed in
  [`CITATION.cff`](CITATION.cff) so the report stays private until a fix ships.
- **Conduct:** all contributors are expected to follow the [Code of Conduct](CODE_OF_CONDUCT.md);
  violations go to the enforcement contacts named there.

## License

By contributing to Tablassert, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
