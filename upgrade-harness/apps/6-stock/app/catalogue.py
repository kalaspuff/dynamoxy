"""The article catalogue: adding articles, removing a supplier's articles, and listing them for a web page."""

from __future__ import annotations

from dataclasses import dataclass

from dynamoxy import Client, ItemsNotDeletedError, Page

from app.models import Article

PAGE_SIZE = 50


@dataclass(frozen=True, slots=True)
class RemovalResult:
    """What a removal left: the article ids that were not removed (changed by others meanwhile)."""

    removed: int
    left: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ArticlePage:
    """One page of a supplier's articles. ``cursor`` is opaque; None on the last page."""

    articles: tuple[Article, ...]
    cursor: str | None


async def add_article(client: Client, article: Article) -> Article:
    """Add an article. Its EAN code and its supplier reference must be unused (``UniqueConstraintError``)."""
    return await client.model(Article).create(article)


async def remove_supplier(client: Client, supplier_id: str) -> RemovalResult:
    """Remove every article of a supplier, with their EAN codes and supplier references.

    The codes are free again when this returns. Articles that another writer changed meanwhile are
    not removed and are listed in ``left``: run the job again for them. The job may be stopped and
    started again at any time; it raises the ``ItemsNotDeletedError`` of a stopped run (throttling,
    a lost connection) instead of reporting ``left``. The supplier's articles are found through a
    global index, which can lag a moment behind a write: an article added just before the call may
    be missed, so run the job again after such an addition.
    """
    articles = client.model(Article)
    query = articles.query(Article.supplier_id.eq(supplier_id), index=Article.by_supplier)
    try:
        removed = await articles.delete_many(query)
    except ItemsNotDeletedError as error:
        if error.error is not None:
            raise
        left = tuple(str(failed.key.get("article_id")) for failed in error.failed)
        return RemovalResult(removed=error.deleted, left=left)
    return RemovalResult(removed=removed, left=())


async def supplier_page(client: Client, supplier_id: str, cursor: str | None = None) -> ArticlePage:
    """One page of 50 articles of a supplier, in article id order.

    The cursor is sealed by the client's ``cursor_secret``: the caller can pass it back and cannot
    read or change it (``InvalidCursorError`` for one it did not get from this call).
    """
    query = (
        client.model(Article)
        .query(Article.supplier_id.eq(supplier_id), index=Article.by_supplier)
        .page_size(PAGE_SIZE)
        .limit(PAGE_SIZE)
    )
    if cursor is not None:
        query = query.after(cursor)
    page: Page[Article] = await query.page()
    return ArticlePage(articles=tuple(page.items), cursor=page.cursor)
