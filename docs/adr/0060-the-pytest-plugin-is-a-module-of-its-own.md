# 0060: The pytest plugin is a module of its own, `dynamoxy.pytest_plugin`

Status: Accepted

## Context

Every application writes the same fixtures around the in-memory store (issue #191). A plugin can bring them, but
dynamoxy has no required dependencies, `dynamoxy.testing` is used without pytest too (in scripts and examples), and
a plugin that is active in every project with dynamoxy installed would add fixtures nobody asked for. The issue named it
`dynamoxy.testing.pytest`, which needs `dynamoxy.testing` to become a package.

## Decision

* The plugin is `dynamoxy.pytest_plugin`, the name that anyio and others use. `dynamoxy.testing` stays a module, so its
  imports, pickled references and the file that people read stay where they are, and no module of dynamoxy is called
  `pytest`, where `from dynamoxy.testing import pytest` would hide the real one.
* It is enabled by hand (`pytest_plugins`, or `-p`), without an entry point. Nothing in dynamoxy imports it, and
  `scripts/check_consistency.py` leaves it out of the submodules that `dynamoxy/__init__.py` must bind.
* Its fixtures are synchronous. A client of the in-memory store has nothing to connect or close, so tests of
  pytest-asyncio (either mode), of anyio and without an event loop take the same ones.
* `dynamoxy_models`, `dynamoxy_seed` and `dynamoxy_client_options` are fixtures to override, in a `conftest.py` or a module. The seeded store
  is kept by the values they return, not in a session fixture made of them: pytest would hand the first module's store to
  a module that overrides them.
* After a test that passed, an injected fault that did not fire as often as asked is an error. Each test has a store of its
  own, so a leftover cannot reach another test; it means that the failure under test did not happen.
  A `times=None` fault that fired is an outage, and may stay.
* `testing.load()` runs `create()` on an event loop in a thread of its own rather than planning the write a second way: validation,
  hooks, guards and errors are those of the application's writes.

## Consequences

* A suite needs one line to enable the plugin and two fixtures. The testing guide leads with the hand-written fixtures, which
  show what happens and need no plugin, and offers the plugin as the same thing ready-made.
* Session-scoped overrides are seeded once per process. An override that returns a new list for each test seeds each time.
* `testing.load()` blocks an event loop that is running while its hooks run. A hook that waits for that loop would
  wait for ever; seed such models with `await`.
