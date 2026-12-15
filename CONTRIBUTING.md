# Contributing

Thank you for helping! In short:

1. Install Rust (stable) and [uv](https://docs.astral.sh/uv/), then run `uv sync` (it builds the
   native extension).
2. Make your change with tests and docs, following [AGENTS.md](AGENTS.md) (it is written for
   humans too): where code belongs, checklists for common changes, and the invariants in
   [docs/architecture.md](docs/architecture.md).
3. Run `make check` (what CI runs) and open a pull request with a conventional-commit title
   (`feat: ...`, `fix: ...`, `docs: ...`).

Bug reports are most useful with a failing test or a small script using
`dynamoxy.testing.memory_client()`.

## Fuzzing

Input that dynamoxy parses but does not control, such as cursors web clients send back,
expressions and PartiQL statements in the in-memory backend, and numbers, is fuzzed with
[cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) (libFuzzer) in `fuzz/`, a crate
outside the workspace that needs a nightly toolchain:

```bash
rustup toolchain install nightly --profile minimal
cargo install cargo-fuzz --locked
make fuzz                                  # each target for FUZZ_SECONDS (default 300)
make fuzz FUZZ_TARGETS=expr FUZZ_SECONDS=1200
```

The targets are `expr` (the expression language: parsing, evaluation, key conditions, updates,
projections), `partiql` (statements on seeded in-memory tables) and `number` (`Number` against a
reference implementation of DynamoDB's numbers, and item sizes). Their inputs are text, and each
target's header comment describes its format. They start from `fuzz/seeds/`, which
`make fuzz-seeds` regenerates from the tests' expressions, statements and numbers, and grow
`fuzz/corpus/` (not committed). The checks are: no panic, no stack overflow (each input runs on a
2 MiB stack, the size of the runtime's threads), at most 2 seconds an input, refusals that are
validation errors with a message, and answers equal to the reference's. The Python side of the
same input (`query.decode_cursor`, `dynamoxy.from_wire`) has property tests in
`tests/unit/test_untrusted_input.py`.

The [Fuzz workflow](.github/workflows/fuzz.yml) runs every target for ten minutes each week, and
for 30 seconds on pull requests that change `crates/dynamoxy-core`. A crash saves its input in
`fuzz/artifacts/<target>/` (the workflow uploads it): reproduce it with
`cargo +nightly fuzz run <target> <file>` in `fuzz/`, then fix it like any bug, starting with a
regular unit test that reproduces it.
