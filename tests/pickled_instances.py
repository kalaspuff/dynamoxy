r"""Instances as a release pickled them (``tests/stored/pickles/<release>.json``), for ``test_pickles.py``.

A queue, a cache or another process may hold instances that an earlier version pickled. A file is written by the
release itself, from PyPI, on its in-memory backend, and never changed after::

    uv run --isolated --no-project --with 'dynamoxy[pydantic]==0.10.0' \
        python -c 'import tests.pickled_instances as it; it.write()' > tests/stored/pickles/0.10.0.json

So this module uses only what that release has, and pickles name it: neither it nor its models may be renamed.
"""

from __future__ import annotations

import asyncio
import base64
import json
import pickle
import uuid
from typing import Annotated, Any

from pydantic import Field

import dynamoxy
from dynamoxy import Attr, Model, PydanticModel, field, partition_key, testing


class Doc(Model, table="pickled-docs"):
    """Two defaults that each read makes anew, one of them in an attribute of another name."""

    doc_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="", attribute_name="t")
    visits: Attr[int] = field(default=0)
    uid: Attr[uuid.UUID] = field(default_factory=uuid.uuid4)
    secret: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex, attribute_name="s")


class PydanticDoc(PydanticModel, table="pickled-pydantic-docs"):
    doc_id: Annotated[str, dynamoxy.PartitionKey()]
    title: Annotated[str, dynamoxy.AttributeName("t")] = ""
    visits: int = 0
    uid: uuid.UUID = Field(default_factory=uuid.uuid4)
    secret: Annotated[str, dynamoxy.AttributeName("s")] = Field(default_factory=lambda: uuid.uuid4().hex)


TABLES: dict[Any, str] = {Doc: "pickled-docs", PydanticDoc: "pickled-pydantic-docs"}

#: An item that an earlier version of the application stored: it lacks both defaults.
ITEM: dict[str, Any] = {"doc_id": "d1", "t": "first", "visits": 1}


async def main() -> None:
    pickles: dict[str, dict[str, str]] = {}
    for model in TABLES:
        async with testing.memory_client(tables=(model,)) as client:
            docs = client.model(model)
            await client.table(TABLES[model]).put(dict(ITEM))
            read = await docs.get_or_raise(model.doc_id.eq("d1"))
            changed = await docs.get_or_raise(model.doc_id.eq("d1"))
            changed.title, changed.secret = "mine", "my own"
            behind = await docs.get_or_raise(model.doc_id.eq("d1"))
            state: Any = dynamoxy.schema_of(model).state(behind)
            state.behind = True  # as after an update that could not be read back
            samples = {"read": read, "changed": changed, "behind": behind, "made": model(doc_id="d1")}
            pickles[model.__name__] = {
                name: base64.b64encode(pickle.dumps(one, protocol=4)).decode() for name, one in samples.items()
            }
    print(json.dumps({"release": dynamoxy.__version__, "pickles": pickles}, indent=2))


def write() -> None:
    asyncio.run(main())
