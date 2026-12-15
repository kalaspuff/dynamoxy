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

## Property tests

`tests/integration/test_model_invariants.py` and `test_single_table_invariants.py` are hypothesis
state machines: they run random sequences of model operations (writes by instance and by key,
upserts, transactions, batches, partial instances, the default client), with another writer racing
a step and faults injected into the in-memory backend, and check after every step that the table
holds what a reference model says (items, unique guards, versions, timestamps). The regular suite
runs a few dozen examples each; the scheduled `Property tests` workflow runs thousands every week,
and you can run as many locally, one machine at a time:

```sh
HYPOTHESIS_PROFILE=long HYPOTHESIS_MAX_EXAMPLES=2000 uv run pytest \
  tests/integration/test_model_invariants.py::TestMembers -p no:logging --timeout=0 --hypothesis-show-statistics
```

A failure prints the shrunk sequence of steps. Write it as a regular test first (it fails), then
fix the library; when the failure is DynamoDB's own behaviour, adjust the invariant in
`tests/invariants.py` or the machine, with a comment that says why.
