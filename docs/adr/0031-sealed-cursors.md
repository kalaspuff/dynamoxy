# 0031: Sealed cursors: `Client(cursor_secret=...)` encrypts and binds cursors to their query

Status: Accepted (amends [0008](0008-stored-formats.md)), amended by [0043](0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md) (scan cursors bound to their segment)

## Context

`page.cursor` is how web APIs page through a query, so cursors go out to clients and come back
from them. ADR 0008 made them base64url JSON of the `LastEvaluatedKey`: anyone can read the key
values in them (an email address in a key leaks to every client that pages through it), and
change them. Since 0.8, `after()` refuses cursors that do not decode and cursors of another
partition before any request, but a client can still continue another query of the same
partition, read the keys it holds, and forge keys within the partition it is given. Issue #186
proposed opt-in signing or encryption, bound to the table, index and partition, and a size limit
before decoding.

## Decision

* `Client(cursor_secret=...)` takes a secret of at least 32 bytes (`str` as UTF-8, or `bytes`),
  or a sequence of them. Each gives a 32-byte key with HKDF-SHA256 (no salt, info
  `dynamoxy cursor key v1`); the client keeps the keys, not the secret. The first key seals,
  every key opens: a new secret goes first, and the old one stays until the cursors sealed with
  it have expired from clients' hands.
* A sealed cursor is base64url (no padding) of `0x01 || nonce (12 bytes) || ciphertext || tag (16
  bytes)`: the cursor's JSON (ADR 0008's) encrypted with AES-256-GCM-SIV under a random nonce.
  The associated data, which the cursor does not hold, is length-prefixed: `dynamoxy cursor v1`,
  the operation (`Query` or `Scan`), the table's name in DynamoDB (after `table_prefix` and
  `table_names`), the index name (empty for the table), and each equality of the key condition
  (the partition key, and a sort key value the query fixes) by attribute name, with its value as
  DynamoDB compares it (`N` and the canonical number, `S` and UTF-8, `B` and the bytes). The
  cipher runs in the Rust core (aws-lc-rs, which the AWS SDK's TLS stack builds already), not in
  a Python dependency.
* Encrypt and authenticate, not sign only: the point of opting in is that key values stay out of
  clients' hands; a signature alone would still show them. GCM-SIV rather than GCM because the
  nonces are random and a busy API seals billions of cursors under one key: a repeated nonce in
  GCM gives away the authentication key, in GCM-SIV only that two cursors hold the same key.
* While a secret is set, `query.after(cursor)` opens the cursor with the query's own associated
  data and raises `InvalidCursorError` for anything else: an unsealed cursor, one sealed with
  another secret, changed or cut, or one of another table, index, partition or operation. A raw
  `LastEvaluatedKey` (a `dict`) stays accepted: it comes from the application's code.
* Without a secret, cursors stay ADR 0008's format. Either way, cursors longer than 65,536
  characters, or with characters outside base64url, are refused before decoding (no cursor of a
  key needs more), and an unsealed cursor whose key does not hold exactly the key attributes of
  what a model read targets raises `InvalidCursorError` before the request (DynamoDB answered such
  a key with a service `ValidationError`). Dict-level reads leave that to DynamoDB: their key
  names take a `DescribeTable` request, which an application allowed to read a table may not be
  allowed to make.
* A sort key range set with `where()`, filters and limits are not bound: a cursor continues
  wherever the query's own conditions allow, which the application decides.

## Consequences

* Applications that turn on a secret change every cursor they hand out: cursors already in
  clients' hands stop working (answered as 400 by `InvalidCursorError`). That is the price of the
  switch, paid once; rotating secrets later costs nothing.
* A cursor from staging does not open in production (other table names), and a cursor stays
  valid as long as its secret is listed: there is no expiry. Applications that need one put a
  time in their own response and check it.
* A sealed cursor is 29 bytes longer before base64 (about 39 characters).
* `cursor_keys()`, `encode_cursor()` and `decode_cursor()` in `dynamoxy.query` stay available for
  code that handles cursors itself.
