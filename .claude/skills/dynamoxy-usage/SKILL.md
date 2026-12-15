---
name: dynamoxy-usage
description: Write or review code that uses dynamoxy (examples, docs snippets, tests, the usage guide) following the library's recommended patterns. Use when editing examples/, docs/guides/, python/dynamoxy/AGENT_GUIDE.md or skills/dynamoxy/SKILL.md, or when answering how to use dynamoxy.
---

# Writing code that uses dynamoxy

1. Read `python/dynamoxy/AGENT_GUIDE.md`: it is the canonical usage reference and ships in the
   wheel (`dynamoxy guide`). Keep it, `skills/dynamoxy/SKILL.md`, the guides and the examples
   consistent with each other.
2. Patterns to show: one shared client (`async with`), repositories (subclasses with domain
   methods), the right write (`create`/`save`/`update`/`put`), atomic update actions, conditions,
   unique fields, versions, transactions for multi-item invariants, cursors for pagination,
   `dynamoxy.testing.memory_client()` in tests.
3. Anti-patterns to avoid in docs: scans on request paths, read-modify-write without a version,
   formatting values into PartiQL or `condition()` text, logging items, creating clients per
   request.
4. Examples (`examples/*.py`) expose `async def main(client=None)`, run on the memory backend by
   default, return something `tests/integration/test_examples.py` can assert on, and are listed in
   `examples/README.md` (checked).
5. Code blocks in `python/dynamoxy/AGENT_GUIDE.md` are formatted by `ruff format` (run it after
   editing the guide; it leaves the setup comments below alone); keep them valid Python.
6. Every ```python block of README.md, `docs/guides/`, AGENT_GUIDE.md, `skills/dynamoxy/SKILL.md` and `examples/README.md`
   runs, in order and in one namespace per document, and type-checks with pyright, mypy, pyrefly
   and ty (`scripts/doc_examples.py`; AGENTS.md, "Documentation duties", has the details). Write
   blocks a reader can run one after another: no item used after the block deleted it, no
   instance saved after a write by key made it stale, no `...` standing for arguments, results
   in comments that are what the code returns. Give what a block uses but does not show in a
   hidden setup right before it, and mark blocks only when they cannot run:

   ```markdown
   <!-- example: setup
   client = dynamoxy.testing.memory_client(tables=(User,))
   await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
   -->

   <!-- example: no-run: a Lambda handler, which AWS invokes -->
   <!-- example: new-namespace: a second version of the fixture above -->
   <!-- example: skip: wrong on purpose -->
   ```

   Check a change with `uv run python scripts/doc_examples.py run <document>` (add `--part N` for
   a document's later namespaces), `uv run python scripts/check_typing.py` and
   `uv run python scripts/check_consistency.py`, which also resolves the API named in inline code.
