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
runs a few dozen examples each; the [Fuzz workflow](.github/workflows/fuzz.yml) runs thousands
every week, and you can run as many locally, one machine at a time:

```sh
HYPOTHESIS_PROFILE=long HYPOTHESIS_MAX_EXAMPLES=2000 uv run pytest \
  tests/integration/test_model_invariants.py::TestMembers -p no:logging --timeout=0 --hypothesis-show-statistics
```

A failure prints the shrunk sequence of steps. Write it as a regular test first (it fails), then
fix the library; when the failure is DynamoDB's own behaviour, adjust the invariant in
`tests/invariants.py` or the machine, with a comment that says why.

`tests/integration/test_every_sequence.py` tries every sequence of calls on one instance, cut ones included, against
a plain model of the item: those of two in every run, and those of three with `HYPOTHESIS_PROFILE=long`, as jobs of their own
in the CI workflow do. The state machines leave to it which of two values is right after several cut writes. Longer ones are drawn
by a fixed seed, so that no pull request fails by luck, and in the Fuzz workflow by a new one every week, many more of them. The
output shows the seed; `DYNAMOXY_TEST_SEED=<seed>` ([tests/draws.py](tests/draws.py)) draws the same cases again:

```sh
DYNAMOXY_TEST_SEED=<seed> HYPOTHESIS_PROFILE=long uv run pytest -n auto tests/integration/test_every_sequence.py -k long_sequence
```

`tests/integration/test_backend_differential.py` generates sequences of DynamoDB requests at the
native level (conditions, updates, return values, queries and scans of every index projection,
batches, transactions, numbers, sizes and nesting at DynamoDB's limits), runs each on the
in-memory backend and on MiniStack, and compares their answers and the stored items. It runs 100
examples in the regular suite, derandomized (the same examples each run, so that it cannot fail an
unrelated pull request at random), and thousands of random ones in the Fuzz workflow
(`::test_backends_agree` with the command above). Add each failure the Fuzz workflow finds to the
test's `EXAMPLES_FOUND`, which every run tries first. When the backends disagree, find out which one is right: the DynamoDB
documentation, [docs/parity](docs/parity/README.md), and DynamoDB Local (LocalStack, which
docs/parity shows how to run) settle most cases. Fix the in-memory backend with a rule test in
`backend/memory/tests.rs`, or add the case to the test's `QUIRKS` with its source and to
docs/parity; a case nothing settles gets a probe in the next round of `scripts/probe_dynamodb.sh`.
`tests/integration/test_partiql_differential.py` does the same with PartiQL statements, batches and
transactions, with `QUIRKS` of its own.
Once that round is merged, ask the maintainer directly to run it against AWS, with the exact
command, what it creates and costs, how long it takes and which log to send back; never open a
GitHub issue for it.

## Hostile network

`tests/integration/test_hostile_network.py` runs dynamoxy against MiniStack through a proxy that
breaks on purpose (`tests/hostile.py`): it refuses and resets connections at every point of a
request, delays, trickles and loses answers, damages their bodies, answers with error pages, and
goes away for seconds. Every fault is tried alone on every kind of call, and
`tests/hostile_workload.py` runs many concurrent model operations through a seeded mix of them,
remembers what each caller was told and compares it with what is stored. The regular suite runs
three short seeds, and histories of instance writes on the in-memory backend whose calls are cut
without a network (tokens, transactions, conditions, hooks, partial instances, models without a
version or write ids, another writer), sixty in a second; the Fuzz workflow runs random ones with outages for 20 minutes a week and checks
that memory, file descriptors, threads and connections do not grow:

```sh
DYNAMOXY_HOSTILE_SEEDS=979041080 uv run pytest tests/integration/test_hostile_network.py -k told_what_is_stored
HYPOTHESIS_PROFILE=long DYNAMOXY_HOSTILE_SECONDS=300 uv run pytest \
  tests/integration/test_hostile_network.py -k "leave_nothing_behind or histories" -p no:logging --show-capture=no
```

A failure names its seed and the calls that led to it. The seed decides the operations and the
faults, not how tasks and threads interleave, so a race may need several runs of it: write what the
calls show as a step-by-step test with a middleware or `inject_fault()` first, then fix the library.

## What a call costs

The job "Instructions per call" ([cost.yml](.github/workflows/cost.yml)) counts the instructions of a dozen
common calls on the in-memory backend, with a pull request and with what it is merged into, on one
machine. It fails when a call takes over 2% more in each of three measurements, or leaves more
objects to the garbage collector, and names the call. Look first whether the work is needed on
every call (a check that can be made once per model, a value computed twice). Where it is, accept it
with a line in the message of a commit, which the failure spells out; an empty commit will do:

```sh
git commit --allow-empty -m "chore: accept what the check costs" -m "Costs-more: get() +5% (checks each item's type)"
```

A call that main cannot make, as it uses something new, is left out and the others are compared. When main can make
none of them, the check fails and prints the line that accepts it.

To see the numbers on Linux, with `valgrind` installed and the other version's package, native
module included, in a directory of its own:

```sh
uv run python scripts/count_instructions.py check ../main/python
```

It counts neither the AWS SDK (`cargo bench -p dynamoxy-core --bench aws_adapter -- instructions`
does) nor what the kernel and waiting cost (`scripts/benchmark.py` measures time).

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
