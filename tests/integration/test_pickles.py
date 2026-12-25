"""Instances that another version of dynamoxy pickled: a queue, a cache or another process may hold them."""

from __future__ import annotations

import base64
import copy
import json
import pickle
from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from dynamoxy import schema as schemas
from tests.pickled_instances import ITEM, TABLES

FILES = sorted((Path(__file__).parents[1] / "stored" / "pickles").glob("*.json"))


def pickled(file: Path, model: Any, name: str) -> Any:
    return pickle.loads(base64.b64decode(json.loads(file.read_text())["pickles"][model.__name__][name]))


@pytest.mark.parametrize("file", FILES, ids=lambda file: file.stem)
@pytest.mark.parametrize("model", list(TABLES))
@pytest.mark.parametrize("again", ["as it was", "copied", "pickled again"])
async def test_the_defaults_that_a_read_made_are_no_changes_in_the_pickle_of_another_version(
    client: dynamoxy.Client, file: Path, model: Any, again: str
) -> None:
    """They were taken for the application's own, and a save() stored them over those of another writer."""
    docs = await setup(client, model)
    read, changed = pickled(file, model, "read"), pickled(file, model, "changed")
    if again == "copied":
        read, changed = copy.copy(read), copy.deepcopy(changed)
    elif again == "pickled again":
        read, changed = (pickle.loads(pickle.dumps(one)) for one in (read, changed))
    with dynamoxy.use(client):
        assert dynamoxy.changes(read) == []
        assert sorted(str(action.path) for action in dynamoxy.changes(changed)) == ["s", "t"]
    other = await docs.get_or_raise(model.doc_id.eq("d1"))
    await docs.save(other)  # stores the defaults that it made
    await docs.update(read, model.visits.add(1))
    assert (read.uid, read.secret) == (other.uid, other.secret)
    await docs.save(read)
    now = await docs.get_or_raise(model.doc_id.eq("d1"), consistent=True)
    assert (now.uid, now.secret, now.title, now.visits) == (other.uid, other.secret, "first", 2)
    await docs.update(changed, model.visits.add(1))
    assert (changed.uid, changed.secret, changed.title) == (other.uid, "my own", "mine")


@pytest.mark.parametrize("file", FILES, ids=lambda file: file.stem)
@pytest.mark.parametrize("model", list(TABLES))
async def test_an_instance_that_was_behind_its_item_is_so_in_the_pickle_of_another_version(
    client: dynamoxy.Client, file: Path, model: Any
) -> None:
    docs = await setup(client, model)
    behind, made = pickled(file, model, "behind"), pickled(file, model, "made")
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="could not be read back"):
        await docs.save(behind)
    await docs.refresh(behind)
    await docs.save(behind)
    await docs.delete(behind)
    assert not made.is_loaded
    await docs.create(made)


async def setup(client: dynamoxy.Client, model: Any) -> Any:
    await client.create_tables(model)
    await client.table(TABLES[model]).put(dict(ITEM))
    return client.model(model)


@pytest.mark.parametrize("model", list(TABLES))
def test_a_pickle_of_a_later_version_says_so(model: Any) -> None:
    instance = model(doc_id="d1")
    state = dynamoxy.schema_of(model).state(instance)
    assert state is not None
    function, (form, *values) = state.__reduce__()
    assert form == schemas._PICKLED
    with pytest.raises(pickle.UnpicklingError, match="pickled by a later version of dynamoxy"):
        function(form + 1, *values, "more")


def test_no_earlier_version_takes_a_pickle_for_one_of_its_own() -> None:
    """0.10.0 called the class with the values in its own order, and has no function of this name."""
    function, _ = schemas.ModelState().__reduce__()
    assert (function.__module__, function.__name__) == ("dynamoxy.schema", "_unpickled_state")


@pytest.mark.parametrize("model", list(TABLES))
async def test_a_pickled_projection_knows_which_fields_it_never_read(client: dynamoxy.Client, model: Any) -> None:
    """What was assigned to one of those was refused after an update, as if another writer had changed it."""
    docs = await setup(client, model)
    key = model.doc_id.eq("d1")
    projected = (await docs.query(key).project(model.doc_id, model.visits, as_model=True).all())[0]
    projected = pickle.loads(pickle.dumps(pickle.loads(pickle.dumps(projected))))
    projected.title = "mine"
    await docs.update(projected, model.visits.add(1))
    assert projected.title == "mine"
    await docs.save(projected)
    now = await docs.get_or_raise(key, consistent=True)
    assert (now.title, now.visits) == ("mine", 2)
