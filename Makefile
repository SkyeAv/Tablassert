.PHONY: setup build dev test test-rust webui-check lint lint-sql lint-workflows fmt fmt-check typecheck deadcode check patch minor major clean paper paper-check paper-pdf paper-image preprint preprint-pdf

# Install Python dev dependencies, CLI/QC/log extras, and the editable Rust extension.
setup:
	uv sync --group dev --extra cli --extra qc --extra log --extra excel --extra webui
	uv run maturin develop --manifest-path rust/Cargo.toml

# Build and install the Rust extension in release mode for local performance checks.
build:
	uv run maturin develop --release --manifest-path rust/Cargo.toml

# Build and install the Rust extension in debug mode for normal development.
dev:
	uv run maturin develop --manifest-path rust/Cargo.toml

# Run the Python test suite.
test:
	uv run pytest

# Format-check, lint, typecheck, build, verify bundle freshness, and test the SolidJS 2.0 Web UI frontend with Bun.
webui-check:
	cd frontend && bun install --frozen-lockfile && bun run format:check && bun run lint && bun run typecheck && bun run build && bun test
	git diff --exit-code -- src/tablassert/_webui_dist
	test -z "$$(git status --porcelain -- src/tablassert/_webui_dist)"

# Run the Rust test suite.
test-rust:
	cargo test --manifest-path rust/Cargo.toml

# Run Python lint checks.
lint:
	uv run ruff check .

lint-sql:
	uv run --isolated --locked --only-group lint-sql python -m unittest discover -s scripts -p test_lint_sql.py
	uv run --isolated --locked --only-group lint-sql python scripts/lint_sql.py

lint-workflows:
	uv run pre-commit run actionlint --all-files --hook-stage pre-push

# Format Python and Rust code.
fmt:
	uv run ruff format .
	cargo fmt --manifest-path rust/Cargo.toml

# Check Python and Rust formatting without changing files.
fmt-check:
	uv run ruff format --check .
	cargo fmt --check --manifest-path rust/Cargo.toml

# Run Python type checks.
typecheck:
	uv run pyright

# Run Python dead-code checks (unused symbols and dependency hygiene).
deadcode:
	uv run vulture
	uv run deptry .

# Run the full local quality gate.
check: lint lint-sql lint-workflows fmt-check typecheck deadcode webui-check test test-rust
	cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings

# Increment the release version's patch part everywhere the release workflow looks.
patch:
	uv run python scripts/bump_version.py patch

# Increment the release version's minor part and reset the patch.
minor:
	uv run python scripts/bump_version.py minor

# Increment the release version's major part and reset minor and patch.
major:
	uv run python scripts/bump_version.py major

# Remove local build, test, documentation, and compiled-extension artifacts.
clean:
	rm -rf build dist site htmlcov .coverage .pytest_cache .ruff_cache rust/target src/tablassert/*.so .paperdraft paper/paper.pdf paper/preprint.pdf paper/preprint.tex paper/preprint.aux paper/preprint.log paper/preprint.out

# Validate the JOSS paper draft: front matter, citation resolution, word budgets.
paper-check:
	uv run pytest tests/test_paper.py -q

# Clone + patch the JOSS paperdraft sources once; the stamp file keeps the patches
# single-application across repeated make runs.
.paperdraft/.patched:
	git clone --depth 1 https://github.com/openjournals/whedon.git .paperdraft/whedon
	# Qualify the base image registry so podman-based runtimes (no unqualified-search
	# registries) resolve it exactly like Docker does, and pin tlmgr to the frozen
	# TeXLive 2021 historic repo: the base image (pandoc/latex:2.11.2 ships TeXLive 2021)
	# points tlmgr at the live tlnet, which now serves a newer TeXLive, so the stock
	# tlmgr install calls silently install nothing.
	sed -i 's|^FROM pandoc/latex|FROM docker.io/pandoc/latex|' .paperdraft/whedon/paperdraft.Dockerfile
	sed -i '/^RUN tlmgr update --self/i RUN tlmgr option repository https://ftp.math.utah.edu/pub/tex/historic/systems/texlive/2021/tlnet-final' .paperdraft/whedon/paperdraft.Dockerfile
	# The JOSS template loads biblatex before pandoc's polyglossia and the frozen
	# TeXLive 2021 polyglossia forbids that order; pandoc citeproc renders the
	# bibliography anyway, so the biblatex block is vestigial and gets stripped.
	perl -0pi -e 's/\\usepackage\[\n  backend=biber,\n%[^\n]*\n%[^\n]*\n\]\{biblatex\}\n\\bibliography\{[^}]*\}\n//; s/\\renewcommand\{\\bibfont\}\{[^{}]*\}\n//' .paperdraft/whedon/resources/joss/latex.template
	touch .paperdraft/.patched

# Build the JOSS paperdraft compiler image from the openjournals/whedon resources.
# whedon is archived (frozen 2024-04-16) but its paperdraft.Dockerfile and LaTeX templates
# are still the official JOSS compilation path; the old openjournals/whedon Docker Hub
# image is gone, so the image is built locally. Docker layer cache makes this a no-op
# after the first build.
paper-image: .paperdraft/.patched
	docker build -f .paperdraft/whedon/paperdraft.Dockerfile -t paperdraft .paperdraft/whedon

# Compile paper/paper.md to paper/paper.pdf with the JOSS paperdraft image.
paper-pdf: paper-image
	docker run --rm -v $(PWD)/paper:/paper -w /paper paperdraft paper.md

# Full JOSS paper gate: validate the draft, then compile the PDF.
paper: paper-check paper-pdf

# Generate standalone preprint LaTeX with Pandoc.
preprint: paper-check
	cd paper && pandoc paper.md --citeproc --standalone --output=preprint.tex

# Compile the generated preprint LaTeX to PDF; two XeLaTeX passes resolve references.
preprint-pdf: preprint
	cd paper && xelatex -interaction=nonstopmode -halt-on-error preprint.tex && xelatex -interaction=nonstopmode -halt-on-error preprint.tex
