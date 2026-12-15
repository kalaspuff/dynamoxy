//! Classification of SDK errors: the one place where AWS SDK errors become [`crate::Error`].
//!
//! Service errors keep DynamoDB's code, message, request id and HTTP status; conditional check
//! failures keep the returned item and canceled transactions their reasons. Timeouts and I/O
//! failures are retryable transport errors; credential problems are [`Error::Credentials`].
//! Failures to connect (refused, DNS, TLS, no file descriptors, connect timeout) sent nothing:
//! their transport errors say so (`sent: false`), so a write may be sent again.

use aws_sdk_dynamodb::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::operation::RequestId;
use aws_sdk_dynamodb::types as sdk;

use super::convert::optional_item;
use crate::error::{CancellationReason, Error, ErrorKind, ServiceError};
use crate::value::Item;

/// Details some error codes carry.
pub enum Extra {
    /// Nothing beyond code and message.
    None,
    /// `ConditionalCheckFailedException`: the item, when `ALL_OLD` was requested.
    Item(Option<Item>),
    /// `TransactionCanceledException`: one reason per operation.
    Reasons(Vec<CancellationReason>),
}

/// The item of a `ConditionalCheckFailedException`.
pub fn condition_item(error: &sdk::error::ConditionalCheckFailedException) -> Extra {
    Extra::Item(optional_item(error.item().cloned()).ok().flatten())
}

/// The reasons of a `TransactionCanceledException`.
///
/// Codes are DynamoDB's documented reason codes (`ConditionalCheckFailed`, `DuplicateItem`, ...);
/// an `Exception` suffix that some emulators add is removed.
pub fn cancellation_reasons(error: &sdk::error::TransactionCanceledException) -> Extra {
    Extra::Reasons(
        error
            .cancellation_reasons()
            .iter()
            .map(|reason| CancellationReason {
                code: reason_code(reason.code()),
                message: reason.message().map(|message| crate::error::without_values(message.to_owned())),
                item: optional_item(reason.item().cloned()).ok().flatten(),
            })
            .collect(),
    )
}

fn reason_code(code: Option<&str>) -> String {
    let code = code.unwrap_or("None");
    code.strip_suffix("Exception").filter(|stripped| !stripped.is_empty()).unwrap_or(code).to_owned()
}

/// Whether a failure happened while connecting, before any byte of the request was sent: the
/// SDK's HTTP client (hyper-util's legacy client) reports DNS, TCP connect, TLS handshake and
/// connect timeout failures, and running out of file descriptors for the socket, as
/// `legacy::Error`s whose `is_connect()` is true, somewhere in the source chain.
fn failed_to_connect(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        error
            .downcast_ref::<hyper_util::client::legacy::Error>()
            .is_some_and(hyper_util::client::legacy::Error::is_connect)
    })
}

fn mentions_credentials(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("credential") || lower.contains("no identity") || lower.contains("identity resolver")
}

/// What went wrong in a transport failure, in a few words: the innermost error of the chain,
/// which names the cause (`Connection refused (os error 111)`, `failed to lookup address
/// information: ...`, `invalid peer certificate: ...`), with what it was doing when the SDK says
/// so (`dns error`, `tcp connect error`). The SDK's `Debug` dump of the whole chain stays out.
fn cause(error: &(dyn std::error::Error + 'static)) -> String {
    let chain: Vec<&(dyn std::error::Error + 'static)> =
        std::iter::successors(Some(error), |error| error.source()).collect();
    let innermost = chain.last().map(ToString::to_string).unwrap_or_default();
    let mut stage = None;
    for error in &chain {
        let text = error.to_string();
        if text == "dns error" {
            stage = Some("DNS lookup failed");
        } else if text.contains("tls") || text.contains("TLS") || text.contains("certificate") {
            stage = stage.or(Some("TLS handshake failed"));
        }
    }
    match stage {
        Some(stage) if !innermost.is_empty() => format!("{stage}: {innermost}"),
        Some(stage) => stage.to_owned(),
        None if innermost.is_empty() => "the connection failed".to_owned(),
        None => innermost,
    }
}

/// Converts an SDK error. `endpoint` is where the request went (for failures to connect) and
/// `extra` extracts code-specific details from the modeled error.
pub fn map_error<E, R>(
    endpoint: &str,
    operation: &'static str,
    error: SdkError<E, R>,
    extra: impl FnOnce(&E) -> Extra,
) -> Error
where
    E: ProvideErrorMetadata + RequestId + std::error::Error + Send + Sync + 'static,
    R: std::fmt::Debug + HttpStatus,
{
    // The failure structs inside SdkError do not implement Error: the whole error is rendered
    // where its text decides the kind (credentials), and only then.
    let render = |error: &SdkError<E, R>| DisplayErrorContext(error).to_string();
    match error {
        SdkError::ServiceError(context) => {
            let status = context.raw().status_code();
            let error = context.err();
            let code = error.code().unwrap_or("UnknownError").to_owned();
            let message = error.message().unwrap_or_default().to_owned();
            let mut service = ServiceError::new(code, message).with_operation(operation);
            service.status = Some(status);
            service.request_id = error.request_id().map(str::to_owned);
            if service.kind == ErrorKind::Other && status >= 500 {
                service.kind = ErrorKind::Internal;
            }
            match extra(error) {
                Extra::None => {}
                Extra::Item(item) => service.item = item,
                Extra::Reasons(reasons) => service.cancellation_reasons = reasons,
            }
            service.into()
        }
        SdkError::TimeoutError(_) => {
            Error::Transport { operation, message: "the request timed out".into(), retryable: true, sent: true }
        }
        SdkError::DispatchFailure(ref failure) => {
            let rendered = render(&error);
            if mentions_credentials(&rendered) {
                return Error::Credentials(rendered);
            }
            let retryable = failure.is_io() || failure.is_timeout() || failure.is_other();
            let connector = failure.as_connector_error();
            let connect = connector.is_some_and(|error| failed_to_connect(error));
            let detail = connector.map_or_else(|| "the connection failed".to_owned(), |error| cause(error));
            let message = if connect {
                let detail = if failure.is_timeout() { format!("timed out ({detail})") } else { detail };
                format!("cannot connect to {endpoint}: {detail}")
            } else if failure.is_timeout() {
                format!("the connection to {endpoint} timed out: {detail}")
            } else {
                format!("the connection to {endpoint} failed: {detail}")
            };
            Error::Transport { operation, message, retryable, sent: !connect }
        }
        SdkError::ResponseError(ref response) => {
            let detail = std::error::Error::source(&error).map_or_else(|| format!("{response:?}"), cause);
            Error::Transport {
                operation,
                message: format!("could not read the response: {detail}"),
                retryable: true,
                sent: true,
            }
        }
        SdkError::ConstructionFailure(_) => {
            let rendered = render(&error);
            if mentions_credentials(&rendered) { Error::Credentials(rendered) } else { Error::Validation(rendered) }
        }
        _ => {
            let rendered = render(&error);
            Error::Transport { operation, message: rendered, retryable: false, sent: true }
        }
    }
}

/// The HTTP status of a raw response (abstracted for testing).
pub trait HttpStatus {
    /// The status code.
    fn status_code(&self) -> u16;
}

impl HttpStatus for aws_sdk_dynamodb::config::http::HttpResponse {
    fn status_code(&self) -> u16 {
        self.status().as_u16()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_reasons_leave_out_quoted_values() {
        let reason = sdk::CancellationReason::builder()
            .code("ValidationError")
            .message("lower bound operand: AttributeValue: {S:ada@example.com}")
            .build();
        let error = sdk::error::TransactionCanceledException::builder().cancellation_reasons(reason).build();
        let Extra::Reasons(reasons) = cancellation_reasons(&error) else { panic!("reasons") };
        assert_eq!(reasons[0].message.as_deref(), Some("lower bound operand: (values left out)"));
    }

    #[test]
    fn credential_messages_are_recognized() {
        assert!(mentions_credentials("failed to load credentials from the environment"));
        assert!(mentions_credentials("no identity resolver was configured"));
        assert!(!mentions_credentials("connection refused"));
    }

    #[test]
    fn reason_codes_use_the_documented_names() {
        assert_eq!(reason_code(None), "None");
        assert_eq!(reason_code(Some("ConditionalCheckFailed")), "ConditionalCheckFailed");
        assert_eq!(reason_code(Some("DuplicateItemException")), "DuplicateItem");
        assert_eq!(reason_code(Some("Exception")), "Exception");
    }

    /// A put through the SDK to `endpoint` (a local address), with static credentials.
    async fn put_to(endpoint: String) -> Error {
        use crate::backend::Backend;
        use crate::config::ClientConfig;
        use crate::types::PutItemInput;
        use crate::value::{AttributeValue, item};

        let config = ClientConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            access_key_id: Some("key".into()),
            secret_access_key: Some("secret".into()),
            ..ClientConfig::default()
        };
        let backend = super::super::AwsBackend::connect(&config).await.unwrap();
        let input =
            PutItemInput { table_name: "t".into(), item: item([("pk", AttributeValue::s("a"))]), ..Default::default() };
        backend.put_item(input).await.unwrap_err()
    }

    #[tokio::test]
    async fn a_refused_connection_sent_nothing() {
        // A port that nothing listens on: bound, then released.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let error = put_to(format!("http://127.0.0.1:{port}")).await;
        assert!(
            matches!(error, Error::Transport { sent: false, retryable: true, .. }),
            "a failure to connect is retryable and sent nothing: {error:?}"
        );
        assert!(!error.may_have_been_applied());
        // A short message that names the endpoint and the cause, without the SDK's Debug dump.
        let message = error.to_string();
        let expected = format!("PutItem failed: cannot connect to http://127.0.0.1:{port}: ");
        assert!(message.starts_with(&expected), "{message}");
        assert!(message.to_lowercase().contains("refused"), "{message}");
        assert!(!message.contains("DispatchFailure") && !message.contains("ConnectorError"), "{message}");
        // The OS wording varies (longer on Windows); the SDK's dump was about 390 characters.
        assert!(message.len() < 200, "{message}");
    }

    #[tokio::test]
    async fn a_host_name_that_does_not_resolve_says_so() {
        // `.invalid` never resolves (RFC 2606).
        let error = put_to("http://dynamodb.example.invalid:8000".into()).await;
        let message = error.to_string();
        assert!(
            message.starts_with(
                "PutItem failed: cannot connect to http://dynamodb.example.invalid:8000: DNS lookup failed"
            ),
            "{message}"
        );
        assert!(!message.contains("DispatchFailure") && !message.contains("ConnectorError"), "{message}");
        assert!(matches!(error, Error::Transport { sent: false, .. }), "{error:?}");
    }

    #[tokio::test]
    async fn a_failed_tls_handshake_says_so() {
        // An https endpoint that answers in plain text.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0; 1024];
            let _ = stream.read(&mut buffer);
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n");
        });
        let error = put_to(format!("https://127.0.0.1:{port}")).await;
        server.join().unwrap();
        let message = error.to_string();
        let expected = format!("PutItem failed: cannot connect to https://127.0.0.1:{port}: TLS handshake failed: ");
        assert!(message.starts_with(&expected), "{message}");
        assert!(!message.contains("DispatchFailure") && !message.contains("ConnectorError"), "{message}");
        assert!(message.len() < 200, "{message}");
    }

    #[tokio::test]
    async fn a_connection_closed_after_the_request_may_have_been_applied() {
        // Accepts the connection, reads the request, and closes it without an answer.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            use std::io::Read;
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0; 1024];
            let _ = stream.read(&mut buffer);
        });
        let error = put_to(format!("http://127.0.0.1:{port}")).await;
        server.join().unwrap();
        assert!(matches!(error, Error::Transport { sent: true, .. }), "the request was sent: {error:?}");
        assert!(error.may_have_been_applied());
    }
}
