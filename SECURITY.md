# Security policy

## Supported versions

While dynamoxy is 0.x, only the latest minor release receives security fixes.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub's "Report a vulnerability" (Security
advisories) on the repository, or by email to hello@carloscar.com.

## Security-relevant behaviour

[docs/guides/security.md](docs/guides/security.md) has the threat model, what dynamoxy
guarantees, and what an application must do itself.

- **Credentials** come from the AWS credential chain unless `Credentials` are passed; their
  secrets are hidden in `repr()` and never logged. A client keeps the identity that it connected
  with when they are renewed. Prefer IAM roles over static keys.
- **No payload logging.** Events, logs, spans and metrics contain operation names, table and
  index names, counts, durations, error codes and request ids, never item contents or key values.
  `Telemetry(record_expressions=True)` adds expressions with placeholders only, never values.
  `FieldError` keeps the offending value but leaves it out of `str()`. Where DynamoDB quotes
  values in a message (`AttributeValue: {...}`, as for a `between()` whose bounds are reversed),
  dynamoxy leaves them out, on both backends.
- **No injection.** All values in expressions are expression attribute values and all attribute
  names are placeholders; PartiQL helpers take `?` parameters. Never format user input into
  PartiQL statements or `dynamoxy.condition()` text.
- **Cursors** come back from clients. `query.after()` refuses, before any request, cursors that
  do not decode, are longer than any key needs, continue another partition, or do not hold the
  key attributes of a model's query. By default a cursor is base64url JSON of the last key read, which
  clients can read and change; `Client(cursor_secret=...)` seals cursors (AES-256-GCM-SIV, bound
  to the operation and the query's table, index and partition) so they show no key values and cannot be forged.
  Never derive authorization from a cursor: the partition key of a query must come from trusted
  code.
- **Unique constraints** rely on guard items that only dynamoxy maintains; other writers must not
  bypass them.
- **Endpoints**: `endpoint_url` must be `http://` or `https://`, without credentials in it (it
  is logged when the client connects). The client honours `HTTPS_PROXY`, `HTTP_PROXY` and
  `NO_PROXY` from the environment, as the AWS SDKs do; TLS certificates are always verified. Use `http://` only for local
  emulators; credentials are sent signed (SigV4), but item data travels in clear text over HTTP.
- **Dependencies**: the Python package has no required dependencies; the Rust core uses the
  AWS SDK for Rust and Tokio. Wheels are built in GitHub Actions with build provenance
  attestations.
