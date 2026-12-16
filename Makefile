# Development tasks. All Python commands run through uv, which rebuilds the native
# extension when Rust sources change.

.PHONY: help sync check lint fmt typecheck test test-fast test-rust e2e-rust docs-check doc-examples reference fuzz fuzz-seeds wheels sdist clean

help:  ## List targets
	@grep -E '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-12s %s\n", $$1, $$2}'

sync:  ## Install dependencies and build the extension
	uv sync

check: lint typecheck docs-check test-rust test  ## Everything CI runs

lint:  ## Format check and lint (Rust + Python + workflows)
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
	uv run ruff format --check python tests examples scripts
	uv run ruff check python tests examples scripts
	uvx --from actionlint-py==1.7.12.25 actionlint

fmt:  ## Format and auto-fix
	cargo fmt --all
	uv run ruff format python tests examples scripts
	uv run ruff check --fix python tests examples scripts

typecheck:  ## Python type checking (pyrefly and ty; the typing suite, examples and docs' examples with pyright, mypy, pyrefly and ty)
	uv run pyrefly check
	uv run ty check python/dynamoxy
	uv run python scripts/check_typing.py

test:  ## Python tests (unit, integration on every backend, e2e), one worker per CPU
	uv run pytest -n auto --dist worksteal

test-fast:  ## Python tests without the emulator
	uv run pytest -n auto --dist worksteal -m "not e2e"

test-rust:  ## Rust unit tests (and parity scenarios on the in-memory backend)
	cargo test --workspace

e2e-rust:  ## Rust parity tests against the emulator (needs DYNAMOXY_TEST_ENDPOINT_URL)
	cargo test -p dynamoxy-core --test emulator

docs-check:  ## Code/docs consistency checks (also the API that the docs' prose names)
	uv run python scripts/check_consistency.py

doc-examples:  ## Run the Python blocks of the docs (part of `test`; type-checked by `typecheck`)
	uv run pytest -n auto --dist worksteal tests/integration/test_doc_examples.py

reference:  ## Regenerate generated reference docs
	uv run python scripts/generate_reference.py

FUZZ_TARGETS ?= expr partiql number
FUZZ_SECONDS ?= 300

fuzz:  ## Fuzz each target for FUZZ_SECONDS (fuzz/, needs a nightly toolchain and cargo-fuzz)
	@for target in $(FUZZ_TARGETS); do \
		mkdir -p fuzz/corpus/$$target; \
		echo "==> $$target ($(FUZZ_SECONDS) s)"; \
		(cd fuzz && cargo +nightly fuzz run --debug-assertions $$target corpus/$$target seeds/$$target -- \
			-max_total_time=$(FUZZ_SECONDS) -timeout=2 -rss_limit_mb=2048 -dict=dict/$$target.dict \
			-print_final_stats=1) || exit 1; \
	done

fuzz-seeds:  ## Regenerate the fuzz targets' seed corpora from the tests
	uv run python scripts/fuzz_seeds.py

WHEEL_TARGETS ?= x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-unknown-linux-musl aarch64-unknown-linux-musl

wheels:  ## Release wheels (dist profile) for x86_64/aarch64 × glibc/musl, built like release.yml (needs zig)
	@for target in $(WHEEL_TARGETS); do \
		case $$target in *-musl) compat=musllinux_1_2 ;; *) compat=manylinux2014 ;; esac; \
		echo "==> $$target ($$compat)"; \
		maturin build --locked --profile dist --zig --target $$target --compatibility $$compat --out target/wheels || exit 1; \
	done

sdist:  ## Source distribution
	maturin sdist --out target/wheels

clean:  ## Remove build artifacts
	cargo clean
	rm -rf target/wheels .pytest_cache .ruff_cache
