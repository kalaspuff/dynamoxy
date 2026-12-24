"""The article catalogue: unique codes, removing a supplier, and the pages of its articles."""

from __future__ import annotations

import base64

import pytest

import dynamoxy
from app import Article, add_article, remove_supplier, supplier_page
from dynamoxy import testing


def article(article_id: str, supplier: str, ean: str | None = None, ref: str | None = None) -> Article:
    return Article(
        article_id=article_id,
        supplier_id=supplier,
        ean=ean or f"{ean_base(article_id):08d}",
        supplier_ref=ref or f"{supplier}-{article_id}",
        name=f"article {article_id}",
    )


def ean_base(article_id: str) -> int:
    """EAN codes that differ between the prefixes of the tests' seeds (``a00003`` and ``b00003``)."""
    return (ord(article_id[0]) - 96) * 10_000_000 + int(article_id[1:])


async def seed(client: dynamoxy.Client, supplier: str, count: int, prefix: str = "a") -> None:
    for n in range(count):
        await add_article(client, article(f"{prefix}{n:05d}", supplier))


async def ids_of_supplier(client: dynamoxy.Client, supplier: str) -> set[str]:
    found = await client.model(Article).query(Article.supplier_id.eq(supplier), index=Article.by_supplier).all()
    return {item.article_id for item in found}


async def test_an_ean_code_is_unique_across_suppliers(client: dynamoxy.Client) -> None:
    await add_article(client, article("a1", "S1", ean="40100000001"))

    with pytest.raises(dynamoxy.UniqueConstraintError):
        await add_article(client, article("b1", "S2", ean="40100000001"))


async def test_a_supplier_reference_is_unique_across_suppliers(client: dynamoxy.Client) -> None:
    await add_article(client, article("a1", "S1", ref="REF-1"))

    with pytest.raises(dynamoxy.UniqueConstraintError):
        await add_article(client, article("b1", "S2", ref="REF-1"))


async def test_a_malformed_ean_is_refused_before_any_write(client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ValidationError):
        await add_article(client, article("a1", "S1", ean="4010-0"))
    assert testing.items(client, Article) == []


async def test_removing_a_supplier_frees_its_codes_at_once(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 30)
    await add_article(client, article("keep1", "S2", ean="40900000001", ref="S2-keep"))
    code = str(ean_base("a00003"))

    result = await remove_supplier(client, "S1")

    assert result.removed == 30 and result.left == ()
    assert await ids_of_supplier(client, "S1") == set()
    assert await ids_of_supplier(client, "S2") == {"keep1"}
    await add_article(client, article("new1", "S3", ean=code, ref="S1-a00003"))


async def test_a_removal_that_was_stopped_is_finished_by_starting_again(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 20)
    testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=None)

    with pytest.raises(dynamoxy.ItemsNotDeletedError):
        await remove_supplier(client, "S1")
    testing.clear_faults(client)
    result = await remove_supplier(client, "S1")

    assert result.left == ()
    assert await ids_of_supplier(client, "S1") == set()


async def test_articles_that_others_keep_changing_are_listed_as_left(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 5)
    # Every delete of this run meets a conflict, as if another writer changed each article meanwhile.
    testing.inject_fault(client, operation="TransactWriteItems", error="conflict", times=None)

    result = await remove_supplier(client, "S1")

    assert result.removed == 0
    assert sorted(result.left) == [f"a{n:05d}" for n in range(5)]
    testing.clear_faults(client)
    again = await remove_supplier(client, "S1")
    assert again.left == () and await ids_of_supplier(client, "S1") == set()


async def test_a_page_has_fifty_articles_and_a_cursor_to_the_next(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 120)

    first = await supplier_page(client, "S1")
    second = await supplier_page(client, "S1", first.cursor)
    third = await supplier_page(client, "S1", second.cursor)

    assert [len(page.articles) for page in (first, second, third)] == [50, 50, 20]
    assert first.cursor is not None and second.cursor is not None and third.cursor is None
    seen = [a.article_id for page in (first, second, third) for a in page.articles]
    assert seen == [f"a{n:05d}" for n in range(120)]


async def test_the_pages_of_one_supplier_hold_only_its_articles(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 3)
    await seed(client, "S2", 3, prefix="b")

    page = await supplier_page(client, "S2")

    assert [a.article_id for a in page.articles] == ["b00000", "b00001", "b00002"]
    empty = await supplier_page(client, "nobody")
    assert empty.articles == () and empty.cursor is None


async def test_a_cursor_cannot_be_read(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 60)
    page = await supplier_page(client, "S1")
    assert page.cursor is not None

    readable = base64.urlsafe_b64decode(page.cursor + "=" * (-len(page.cursor) % 4))
    assert b"a00049" not in readable and b"S1" not in readable and "a00049" not in page.cursor


async def test_a_changed_cursor_is_refused(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 60)
    page = await supplier_page(client, "S1")
    assert page.cursor is not None
    middle = len(page.cursor) // 2  # a character whose every bit is read, unlike the padding of the last one
    flipped = page.cursor[:middle] + ("A" if page.cursor[middle] != "A" else "B") + page.cursor[middle + 1 :]

    with pytest.raises(dynamoxy.InvalidCursorError):
        await supplier_page(client, "S1", flipped)
    with pytest.raises(dynamoxy.InvalidCursorError):
        await supplier_page(client, "S1", "not-a-cursor")


async def test_a_cursor_of_another_supplier_is_refused(client: dynamoxy.Client) -> None:
    await seed(client, "S1", 60)
    await seed(client, "S2", 60, prefix="b")
    page = await supplier_page(client, "S1")
    assert page.cursor is not None

    with pytest.raises(dynamoxy.InvalidCursorError):
        await supplier_page(client, "S2", page.cursor)


async def test_an_empty_supplier_id_is_refused_before_the_request(client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ValidationError):
        await supplier_page(client, "")
