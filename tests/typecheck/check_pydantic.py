"""Static typing of ``PydanticModel`` classes, also with pydantic's mypy plugin (``scripts/check_typing.py``).

Nothing here runs. Like ``check_models.py``, ``assert_type`` pins what each checker infers and
``# type: ignore[<mypy's code>]`` marks the lines each must refuse. The script also checks this
suite with mypy and ``plugins = ["pydantic.mypy"]`` (``mypy-pydantic.ini``): the plugin reads a
``PydanticModel`` as the pydantic model it is, with the fields it inherits from a plain pydantic
model, and refuses unannotated class attributes, so indexes are declared ``ClassVar``.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, ClassVar, assert_type

import pydantic

import dynamoxy


class Article(pydantic.BaseModel):
    """An existing API model, stored unchanged by the model below."""

    title: str
    author: str
    published_at: datetime | None = None


class ArticleRecord(Article, dynamoxy.PydanticModel, table="typing-articles"):
    article_id: Annotated[str, dynamoxy.PartitionKey()]
    slug: Annotated[str, dynamoxy.Unique()]

    by_author: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="author", sort_key="published_at")


class Draft(ArticleRecord, table="typing-articles"):
    """A subclass of a stored model: it inherits the fields and the index."""

    reviewer: str | None = None


def constructors() -> None:
    record = ArticleRecord(article_id="a1", slug="hello", title="Hello", author="ada")
    assert_type(record, ArticleRecord)
    assert_type(record.title, str)
    assert_type(record.published_at, datetime | None)
    ArticleRecord(article_id="a1", slug="hello", author="ada")  # type: ignore[call-arg]
    ArticleRecord(article_id="a1", slug="hello", title=3, author="ada")  # type: ignore[arg-type]
    record.title = 3  # type: ignore[assignment]
    assert_type(Draft(article_id="a2", slug="draft", title="Draft", author="bo", reviewer="ada"), Draft)
    Draft(article_id="a2", slug="draft", author="bo")  # type: ignore[call-arg]
    assert_type(ArticleRecord.by_author, dynamoxy.GlobalIndex)
    assert_type(Draft.by_author, dynamoxy.GlobalIndex)


async def reads(client: dynamoxy.Client) -> None:
    record = await ArticleRecord.create(client, article_id="a1", slug="hello", title="Hello", author="ada")
    assert_type(record, ArticleRecord)
    await ArticleRecord.create(client, article_id="a1", slug="hello", author="ada")  # type: ignore[call-overload]
    assert_type(await ArticleRecord.get(client, dynamoxy.attr(ArticleRecord.article_id).eq("a1")), ArticleRecord | None)
    assert_type(
        await ArticleRecord.get_or_raise(client, dynamoxy.attr(ArticleRecord.article_id).eq("a1")), ArticleRecord
    )
    assert_type(await ArticleRecord.exists(client, dynamoxy.attr(ArticleRecord.article_id).eq("a1")), bool)
    assert_type(
        await ArticleRecord.batch_get(client, [dynamoxy.attr(ArticleRecord.article_id).eq("a1")]), list[ArticleRecord]
    )
    by_author = ArticleRecord.query(
        client, dynamoxy.attr(ArticleRecord.author).eq("ada"), index=ArticleRecord.by_author
    )
    assert_type(by_author, dynamoxy.Query[ArticleRecord])
    records = client.model(ArticleRecord)
    assert_type(
        await records.patch(record, {"title": "Hi"}, fields=[ArticleRecord.title, dynamoxy.attr(ArticleRecord.author)]),
        ArticleRecord,
    )
    await records.patch(record, {"title": "Hi"}, fields=[3])  # type: ignore[list-item]
    assert_type(dynamoxy.changes(record), list[dynamoxy.UpdateAction[ArticleRecord]])
    await record.update(*dynamoxy.changes(record))
    with dynamoxy.use(client):
        assert_type(await Draft.get_or_raise(dynamoxy.attr(Draft.article_id).eq("a2")), Draft)
        assert_type(await Draft.batch_get([dynamoxy.attr(Draft.article_id).eq("a2")]), list[Draft])
