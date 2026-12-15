"""The documentation checks: scripts/doc_examples.py (blocks and markers) and scripts/doc_api_names.py."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[2] / "scripts"))

import doc_api_names
import doc_examples

DOCUMENT = """# A guide

<!-- example: setup
import dynamoxy
-->

```python
client = dynamoxy.testing.memory_client()
await client.list_tables()
```

Some prose.

<!-- example: no-run: a Lambda handler -->
```python
def handler(event, context):
    return None
```

<!-- example: skip: deliberately wrong -->
```python
this is not Python
```

```bash
echo not checked
```

<!-- example: new-namespace: declares the client again -->
```python
x = 1
```

<!-- example: setup
assert x == 1
-->
"""


def test_parse_reads_blocks_and_markers() -> None:
    first, second = doc_examples.parse("guide.md", DOCUMENT)
    assert [(block.hidden, block.run, block.line) for block in first.blocks] == [
        (True, True, 4),
        (False, True, 8),
        (False, False, 16),
    ]
    assert first.blocks[2].reason == "a Lambda handler"
    assert [block.code.strip() for block in second.blocks] == ["x = 1", "assert x == 1"]
    assert (first.name, second.name) == ("guide.md", "guide.md#1")


def test_generate_splits_definitions_and_awaited_code() -> None:
    part = doc_examples.parse("guide.md", DOCUMENT)[0]
    generated = doc_examples.generate(part)
    module, function = generated.source.split("async def _run_document() -> None:")
    assert "client = dynamoxy.testing.memory_client()" in module
    assert "    await client.list_tables()" in function
    assert "if _typing.TYPE_CHECKING:  # not run: a Lambda handler" in module
    assert not generated.needs_endpoint
    line = generated.source.splitlines().index("    await client.list_tables()")
    assert generated.lines[line] == 9  # the document line, for errors


def test_statements_after_an_await_stay_in_order() -> None:
    text = "```python\nimport dynamoxy\n\nawait f()\ndynamoxy.set_default_client(None)\n\n\nclass A:\n    pass\n```\n"
    source = doc_examples.generate(doc_examples.parse("guide.md", text)[0]).source
    module, function = source.split("async def _run_document() -> None:")
    assert "class A:" in module
    assert function.index("await f()") < function.index("set_default_client(None)")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("<!-- example: run-later -->\n```python\nx = 1\n```\n", "unknown example marker 'run-later'"),
        ("<!-- example: no-run -->\n```python\nx = 1\n```\n", "'no-run' needs a reason"),
        ("<!-- example: no-run: why -->\n```bash\nls\n```\n", "precedes a block that is not Python"),
        ("<!-- example: skip: why -->\n", "'skip' precedes no Python block"),
        ("```python\nx = (\n```\n", "invalid Python"),
    ],
)
def test_markers_and_blocks_that_are_refused(text: str, message: str) -> None:
    def check() -> None:
        for part in doc_examples.parse("guide.md", text):
            doc_examples.generate(part)

    with pytest.raises(doc_examples.DocExampleError, match=message):
        check()


def test_locate_names_the_document_line() -> None:
    mapping = {"doc_guide.py": ("docs/guides/guide.md", [0, 12, 13])}
    output = "/repo/build/doc_examples/doc_guide.py:3:5 - error: nope"
    assert doc_examples.locate(output, mapping) == "docs/guides/guide.md:13:5 - error: nope"


@pytest.mark.parametrize(
    ("span", "problem"),
    [
        ("client.transaktion()", "Client has no transaktion"),
        ("dynamoxy.UniqueError", "dynamoxy has no UniqueError"),
        ('users.query(customer_id="c1").firstt()', "Query has no firstt"),
        ('client.transaction(tokn="x")', "Client.transaction() takes no tokn"),
        ("User.visits.ad(1)", "Attr has no ad"),
        ("user.sav()", "models have no sav()"),
        ("field(uniq=True)", "field() takes no uniq"),
        ("dynamoxy.testing.memory_clint()", "dynamoxy.testing has no memory_clint"),
        ("ItemMissingError", "dynamoxy has no ItemMissingError"),
        ('await users.get_or_raise("u1")', None),
        ("User.visits.add(1)", None),
        ('User.address["city"].set("Lund")', None),
        ('Projection.include("a")', None),
        ('client.transaction(token="x")', None),
        ("query.after(cursor).page()", None),
        ("ValueError", None),
        ("model_dump()", None),
    ],
)
def test_api_names(span: str, problem: str | None) -> None:
    assert doc_api_names.check_chain(span.removeprefix("await "), {"User"}, set()) == problem
