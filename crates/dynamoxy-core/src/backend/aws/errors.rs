//! Classification of SDK errors: the one place where AWS SDK errors become [`crate::Error`].
//!
//! Service errors keep DynamoDB's code, message, request id and HTTP status; conditional check
//! failures keep the returned item and canceled transactions their reasons. Timeouts and I/O
//! failures are retryable transport errors; credentials that could not be loaded are
//! [`Error::Credentials`], and ones that DynamoDB refused are loaded again for one retry.
//! Failures to connect (refused, DNS, TLS, no file descriptors, connect timeout) sent nothing:
//! their transport errors say so (`sent: false`), so a write may be sent again. A `200 OK` that
//! cannot be read (cut short, damaged, a proxy's page) is a lost answer: DynamoDB may have applied
//! the request.

use aws_sdk_dynamodb::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::operation::RequestId;
use aws_sdk_dynamodb::types as sdk;

use std::time::{Duration, SystemTime};

use super::convert::optional_item;
use super::credentials::{Cache, LoadFailure};
use crate::backend::Attempt;
use crate::error::{CLOCK_SKEW_CODES, CancellationReason, Error, ErrorKind, ServiceError, ThrottlingReason};
use crate::value::Item;

/// A signature error whose response's `Date` is further than this from the local clock is a
/// clock skew error: SigV4 accepts 5 minutes, so a refusal within them is not the clock's doing.
/// (The SDK's threshold is 4 minutes, which would take a wrong secret key on a host 4 to 5 minutes
/// off for skew.)
const SKEW_THRESHOLD: Duration = Duration::from_secs(5 * 60);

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

/// The `ThrottlingReasons` of a throttling error (`ProvisionedThroughputExceededException`,
/// `ThrottlingException`, `RequestLimitExceeded`), found as the source of the operation's error.
fn throttling_reasons(error: &(dyn std::error::Error + 'static)) -> Vec<ThrottlingReason> {
    let Some(source) = error.source() else { return Vec::new() };
    let reasons = if let Some(error) = source.downcast_ref::<sdk::error::ProvisionedThroughputExceededException>() {
        error.throttling_reasons()
    } else if let Some(error) = source.downcast_ref::<sdk::error::ThrottlingException>() {
        error.throttling_reasons()
    } else if let Some(error) = source.downcast_ref::<sdk::error::RequestLimitExceeded>() {
        error.throttling_reasons()
    } else {
        return Vec::new();
    };
    reasons
        .iter()
        .filter_map(|reason| {
            Some(ThrottlingReason {
                reason: reason.reason()?.to_owned(),
                resource: reason.resource().map(str::to_owned),
            })
        })
        .collect()
}

/// Whether the clock of the service that sent a response with this `Date` header differs from
/// the local clock by more than [`SKEW_THRESHOLD`] (`now`: the local clock).
fn skewed(date: Option<&str>, now: SystemTime) -> bool {
    use aws_sdk_dynamodb::primitives::{DateTime, DateTimeFormat};
    let Some(server) = date
        .and_then(|date| DateTime::from_str(date, DateTimeFormat::HttpDate).ok())
        .and_then(|date| SystemTime::try_from(date).ok())
    else {
        return false;
    };
    let skew = server.duration_since(now).unwrap_or_else(|error| error.duration());
    skew > SKEW_THRESHOLD
}

fn reason_code(code: Option<&str>) -> String {
    let code = code.unwrap_or("None");
    code.strip_suffix("Exception").filter(|stripped| !stripped.is_empty()).unwrap_or(code).to_owned()
}

/// Whether a failure happened while connecting, before any byte of the request was sent: the
/// SDK's HTTP client (hyper-util's legacy client) reports DNS, TCP connect, TLS handshake and
/// connect timeout failures, and running out of file descriptors for the socket, as
/// `legacy::Error`s whose `is_connect()` is true, somewhere in the source chain.
pub(super) fn failed_to_connect(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        error
            .downcast_ref::<hyper_util::client::legacy::Error>()
            .is_some_and(hyper_util::client::legacy::Error::is_connect)
    })
}

/// What went wrong in a transport failure, in a few words: what happened to the connection, or the
/// innermost error of the chain, which names the cause (`Connection refused (os error 111)`), with what
/// was going on (`DNS lookup failed`, `TLS handshake failed`). A proxy is named as such: the
/// caller's sentence is about the endpoint. The SDK's `Debug` dump of the whole chain stays out.
pub(super) fn cause(error: &(dyn std::error::Error + 'static)) -> String {
    let chain: Vec<&(dyn std::error::Error + 'static)> =
        std::iter::successors(Some(error), |error| error.source()).collect();
    // The type of what a proxy did is private to hyper-util: these are its texts.
    let tunnel = chain
        .iter()
        .enumerate()
        .find_map(|(at, error)| error.to_string().strip_prefix("tunnel error: ").map(|text| (at + 1, text.to_owned())));
    let Some((below, text)) = tunnel else { return happened(&chain, failed_to_connect(error)) };
    match text.as_str() {
        // Any status but 200 and 407: a proxy that forbids it, or one that cannot reach it either.
        "unsuccessful" => "the proxy did not connect to it".to_owned(),
        "proxy authorization required" => {
            "the proxy refused the user name and password of its URL, or wants some".to_owned()
        }
        "unexpected end of file" => "the proxy closed the connection instead of connecting to it".to_owned(),
        "failed to create underlying connection" => {
            format!("the proxy could not be reached: {}", happened(&chain[below..], true))
        }
        _ if below < chain.len() => {
            format!("the connection to the proxy was lost: {}", happened(&chain[below..], false))
        }
        _ => format!("the proxy failed: {text}"),
    }
}

/// What happened to a connection, by the errors of `chain`; while `connecting` or later.
fn happened(chain: &[&(dyn std::error::Error + 'static)], connecting: bool) -> String {
    let texts: Vec<String> = chain.iter().map(ToString::to_string).collect();
    let says = |text: &str| texts.iter().any(|said| said == text);
    let innermost = texts.last().map(String::as_str).filter(|text| !text.is_empty());
    let Some(innermost) = innermost else { return "the connection failed".to_owned() };
    let lost = chain.iter().filter_map(|error| error.downcast_ref()).any(was_lost);
    if let Some(time) = texts.iter().find_map(|text| text.strip_prefix("HTTP connect timeout occurred after ")) {
        format!("timed out after {time}")
    } else if says("dns error") {
        format!("DNS lookup failed: {innermost}")
    } else if innermost == "tls handshake eof" {
        "connection closed during the TLS handshake".to_owned()
    } else if connecting && lost && !says("tcp connect error") {
        // Once TCP has connected, the handshake is all that is left of connecting.
        format!("connection lost during the TLS handshake: {innermost}")
    } else if says("TLS handshake failed") {
        format!("TLS handshake failed: {innermost}")
    } else if CLOSED.iter().any(|text| innermost.starts_with(text)) {
        "connection closed before the answer was complete".to_owned()
    } else if OF_TLS.iter().any(|text| innermost.starts_with(text)) {
        format!("TLS failed: {innermost}")
    } else {
        innermost.to_owned()
    }
}

/// Whether the other side, or the network, broke the connection. An `io::Error` may wrap another one,
/// which its chain of sources leaves out.
fn was_lost(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
    matches!(error.kind(), ConnectionReset | ConnectionAborted | BrokenPipe)
        || error.get_ref().and_then(|inner| inner.downcast_ref()).is_some_and(was_lost)
}

/// How hyper (before and in the body of an answer) and rustls say that the other side closed the
/// connection. rustls's goes on with a link to its manual.
const CLOSED: [&str; 3] = [
    "connection closed before message completed",
    "end of file before message length reached",
    "peer closed connection without sending TLS close_notify",
];

/// How rustls's errors begin that can come after the handshake, or in one with a proxy.
const OF_TLS: [&str; 6] = [
    "received fatal alert",
    "received corrupt message",
    "invalid peer certificate",
    "cannot decrypt peer's message",
    "peer is incompatible",
    "peer misbehaved",
];

/// An answer that did not arrive whole, or is not DynamoDB's: the request may have been applied.
fn unreadable(operation: &'static str, detail: &str) -> Error {
    Error::Transport {
        operation,
        message: format!("could not read the response: {detail}"),
        retryable: true,
        sent: true,
    }
}

/// The error of a call that got no credentials ([`super::credentials`]).
fn failed_load(error: &(dyn std::error::Error + 'static)) -> Option<Error> {
    std::iter::successors(Some(error), |error| error.source()).find_map(|error| {
        let failure = error.downcast_ref::<LoadFailure>()?;
        Some(Error::Credentials { message: failure.message.clone(), retryable: failure.transient })
    })
}

/// Whether a refusal is about the credentials themselves, and other ones may be accepted: they
/// expired, or were revoked or rotated. DynamoDB applied nothing.
fn refuses_credentials(code: &str) -> bool {
    matches!(code, "ExpiredTokenException" | "ExpiredToken" | "UnrecognizedClientException" | "InvalidClientTokenId")
}

/// Where the requests of a client go, and what they are signed with.
#[derive(Clone, Debug)]
pub struct Origin {
    /// For the messages of failures to connect: the `endpoint_url`, or DynamoDB's endpoint of the
    /// region.
    pub endpoint: std::sync::Arc<str>,
    /// The credentials of the chain (`None`: static ones, which cannot be loaded again).
    pub credentials: Option<Cache>,
}

/// Converts an SDK error. `origin` is where the request went and
/// `extra` extracts code-specific details from the modeled error.
pub fn map_error<E, R>(
    origin: &Origin,
    operation: &'static str,
    error: SdkError<E, R>,
    extra: impl FnOnce(&E) -> Extra,
) -> Error
where
    E: ProvideErrorMetadata + RequestId + std::error::Error + Send + Sync + 'static,
    R: std::fmt::Debug + HttpStatus + 'static,
{
    let render = |error: &SdkError<E, R>| DisplayErrorContext(error).to_string();
    match error {
        // The SDK reports a success it cannot parse as an error of the service without a code.
        SdkError::ServiceError(context) if context.raw().status_code() < 300 => {
            unreadable(operation, &cause(context.err()))
        }
        SdkError::ServiceError(context) => {
            let status = context.raw().status_code();
            let error = context.err();
            let code = error.code().unwrap_or("UnknownError").to_owned();
            let message = match (error.code(), error.message()) {
                (None, None) => {
                    format!("HTTP {status} without an error of DynamoDB's (a proxy or load balancer may have answered)")
                }
                (_, message) => message.unwrap_or_default().to_owned(),
            };
            let mut service = ServiceError::new(code, message).with_operation(operation);
            service.status = Some(status);
            service.request_id = error.request_id().map(str::to_owned);
            if service.kind == ErrorKind::Other && status >= 500 {
                service.kind = ErrorKind::Internal;
            }
            // A signature refused while the clocks are minutes apart: the SDK corrected its
            // clock from this response's `Date`, and a retry is signed with it.
            if CLOCK_SKEW_CODES.contains(&service.code.as_str())
                && skewed(context.raw().header("date"), SystemTime::now())
            {
                service.kind = ErrorKind::ClockSkew;
            }
            if refuses_credentials(&service.code)
                && let (Some(credentials), Some(number)) = (&origin.credentials, Attempt::signed_with())
            {
                service.credentials_renewable = credentials.refused(number);
            }
            if service.kind == ErrorKind::Throttling {
                service.throttling_reasons = throttling_reasons(error);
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
            if let Some(failure) = failed_load(&error) {
                return failure;
            }
            let endpoint = &origin.endpoint;
            let retryable = failure.is_io() || failure.is_timeout() || failure.is_other();
            let connector = failure.as_connector_error();
            let connect = connector.is_some_and(|error| failed_to_connect(error));
            let detail = connector.map_or_else(|| "the connection failed".to_owned(), |error| cause(error));
            let message = if connect {
                let timed_out = failure.is_timeout() && !detail.starts_with("timed out");
                let detail = if timed_out { format!("timed out ({detail})") } else { detail };
                format!("cannot connect to {endpoint}: {detail}")
            } else if failure.is_timeout() {
                format!("the connection to {endpoint} timed out: {detail}")
            } else {
                format!("the connection to {endpoint} failed: {detail}")
            };
            Error::Transport { operation, message, retryable, sent: !connect }
        }
        SdkError::ResponseError(_) => {
            let detail = std::error::Error::source(&error).map_or_else(|| "it was lost".to_owned(), cause);
            unreadable(operation, &detail)
        }
        SdkError::ConstructionFailure(_) => failed_load(&error).unwrap_or_else(|| Error::Validation(render(&error))),
        _ => {
            let rendered = render(&error);
            Error::Transport { operation, message: rendered, retryable: false, sent: true }
        }
    }
}

/// The HTTP status and headers of a raw response (abstracted for testing).
pub trait HttpStatus {
    /// The status code.
    fn status_code(&self) -> u16;

    /// The value of the header `name`, when the response has it.
    fn header(&self, name: &str) -> Option<&str>;
}

impl HttpStatus for aws_sdk_dynamodb::config::http::HttpResponse {
    fn status_code(&self) -> u16 {
        self.status().as_u16()
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers().get(name)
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
    fn reason_codes_use_the_documented_names() {
        assert_eq!(reason_code(None), "None");
        assert_eq!(reason_code(Some("ConditionalCheckFailed")), "ConditionalCheckFailed");
        assert_eq!(reason_code(Some("DuplicateItemException")), "DuplicateItem");
        assert_eq!(reason_code(Some("Exception")), "Exception");
    }

    #[test]
    fn failures_without_an_answer_say_whether_a_retry_may_help() {
        use aws_sdk_dynamodb::config::http::HttpResponse;
        use aws_sdk_dynamodb::operation::put_item::PutItemError;
        use aws_smithy_runtime_api::client::result::ConnectorError;

        type Failure = SdkError<PutItemError, HttpResponse>;
        let origin = Origin { endpoint: "https://dynamodb.test".into(), credentials: None };
        let mapped = |error: Failure| map_error(&origin, "PutItem", error, |_| Extra::None);
        for (failure, retried) in [
            (Failure::timeout_error("late"), true),
            (Failure::dispatch_failure(ConnectorError::timeout("late".into())), true),
            (Failure::dispatch_failure(ConnectorError::io("reset".into())), true),
            (Failure::dispatch_failure(ConnectorError::other("closed".into(), None)), true),
            (Failure::dispatch_failure(ConnectorError::user("a bad request".into())), false),
        ] {
            let what = format!("{failure:?}");
            let error = mapped(failure);
            assert!(matches!(error, Error::Transport { sent: true, .. }), "{what}: {error:?}");
            assert_eq!(error.is_retryable(), retried, "{what}");
        }
        // A request that the SDK could not make was not sent.
        let error = mapped(Failure::construction_failure("no table name"));
        assert!(matches!(error, Error::Validation(_)) && !error.may_have_been_applied(), "{error:?}");
    }

    /// A backend of `endpoint` (a local address), with static credentials.
    async fn connect_to(endpoint: String) -> super::super::AwsBackend {
        let config = crate::config::ClientConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            access_key_id: Some("key".into()),
            secret_access_key: Some("secret".into()),
            ..Default::default()
        };
        super::super::AwsBackend::connect(&config, std::sync::Arc::default()).await.unwrap()
    }

    /// The outcome of a put through the SDK to `endpoint`.
    async fn put_to(endpoint: String) -> Error {
        use crate::backend::Backend;
        use crate::types::PutItemInput;
        use crate::value::{AttributeValue, item};

        let input =
            PutItemInput { table_name: "t".into(), item: item([("pk", AttributeValue::s("a"))]), ..Default::default() };
        connect_to(endpoint).await.put_item(input).await.unwrap_err()
    }

    /// The URL of a local server that sends `answer` to its first request.
    fn answering(answer: String) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0; 8192];
            let _ = stream.read(&mut buffer);
            stream.write_all(answer.as_bytes()).unwrap();
        });
        (format!("http://127.0.0.1:{port}"), server)
    }

    /// A put answered by a local server with `status`, the extra `headers` and `body`.
    async fn put_answered(status: &str, headers: &str, body: &str) -> Error {
        let (endpoint, server) = answering(format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.0\r\nx-amzn-requestid: req-1\r\n\
             {headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        ));
        let error = put_to(endpoint).await;
        server.join().unwrap();
        error
    }

    #[tokio::test]
    async fn a_signature_refused_while_the_clocks_are_minutes_apart_is_clock_skew() {
        let body = r#"{"__type":"com.amazon.coral.service#InvalidSignatureException","message":"The request signature we calculated does not match the signature you provided."}"#;
        // DynamoDB's clock (its Date) is hours behind the local clock.
        let error = put_answered("400 Bad Request", "date: Wed, 01 Jan 2020 00:00:00 GMT\r\n", body).await;
        assert_eq!(error.kind(), Some(ErrorKind::ClockSkew), "{error:?}");
        assert!(error.is_retryable() && !error.may_have_been_applied());
        // The same refusal from a service whose clock agrees: a signature problem.
        let now = aws_sdk_dynamodb::primitives::DateTime::from(SystemTime::now())
            .fmt(aws_sdk_dynamodb::primitives::DateTimeFormat::HttpDate)
            .unwrap();
        let error = put_answered("400 Bad Request", &format!("date: {now}\r\n"), body).await;
        assert_eq!(error.kind(), Some(ErrorKind::AccessDenied), "{error:?}");
        assert!(!error.is_retryable());
        // An IAM denial is not a signature error, however far off the clocks are: the local
        // clock stays off after the SDK corrects its own, so it would read as skew on every call.
        let denied = r#"{"__type":"com.amazonaws.dynamodb.v20120810#AccessDeniedException","message":"User is not authorized to perform: dynamodb:PutItem"}"#;
        let error = put_answered("400 Bad Request", "date: Wed, 01 Jan 2020 00:00:00 GMT\r\n", denied).await;
        assert_eq!(error.kind(), Some(ErrorKind::AccessDenied), "{error:?}");
        assert!(!error.is_retryable());
    }

    #[test]
    fn skew_is_measured_from_the_date_header() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let date = |offset: i64| {
            let at = if offset >= 0 {
                now + Duration::from_secs(offset.unsigned_abs())
            } else {
                now - Duration::from_secs(offset.unsigned_abs())
            };
            aws_sdk_dynamodb::primitives::DateTime::from(at)
                .fmt(aws_sdk_dynamodb::primitives::DateTimeFormat::HttpDate)
                .unwrap()
        };
        assert!(skewed(Some(&date(-301)), now));
        assert!(skewed(Some(&date(301)), now));
        assert!(!skewed(Some(&date(-60)), now), "a minute is no skew");
        assert!(!skewed(Some(&date(200)), now));
        // SigV4 accepts 5 minutes: a refusal within them is not the clock's doing.
        assert!(!skewed(Some(&date(-290)), now));
        assert!(!skewed(Some(&date(290)), now));
        assert!(!skewed(None, now));
        assert!(!skewed(Some("not a date"), now));
    }

    #[tokio::test]
    async fn throttling_reasons_are_kept() {
        let body = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ThrottlingException","message":"Throughput exceeds the current capacity for one or more partitions.","throttlingReasons":[{"reason":"TableWriteKeyRangeThroughputExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/t"},{"reason":"IndexWriteProvisionedThroughputExceeded"}]}"#;
        let error = put_answered("400 Bad Request", "", body).await;
        let service = error.as_service().unwrap_or_else(|| panic!("{error:?}"));
        assert_eq!(service.kind, ErrorKind::Throttling);
        assert_eq!(
            service.throttling_reasons,
            [
                ThrottlingReason {
                    reason: "TableWriteKeyRangeThroughputExceeded".into(),
                    resource: Some("arn:aws:dynamodb:us-east-1:123456789012:table/t".into()),
                },
                ThrottlingReason { reason: "IndexWriteProvisionedThroughputExceeded".into(), resource: None },
            ]
        );
        assert_eq!(service.request_id.as_deref(), Some("req-1"));
        // ProvisionedThroughputExceededException carries them too (the SDK's model spells the
        // member `ThrottlingReasons` there).
        let body = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"slow down","ThrottlingReasons":[{"reason":"TableReadProvisionedThroughputExceeded"}]}"#;
        let error = put_answered("400 Bad Request", "", body).await;
        assert_eq!(error.as_service().unwrap().throttling_reasons[0].reason, "TableReadProvisionedThroughputExceeded");
    }

    #[tokio::test]
    async fn a_replicated_write_conflict_is_a_retryable_conflict() {
        let body = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ReplicatedWriteConflictException","message":"Write conflict with a concurrent write in another Region"}"#;
        let error = put_answered("400 Bad Request", "", body).await;
        assert_eq!(error.kind(), Some(ErrorKind::ReplicatedWriteConflict), "{error:?}");
        assert!(error.is_retryable() && !error.may_have_been_applied());
    }

    #[tokio::test]
    async fn an_answer_that_cannot_be_read_says_nothing_about_the_write() {
        // Cut short with a matching content-length, damaged, sent twice, and a proxy's page.
        for body in [r#"{"Attributes":{"pk":{"S":"ada@exa"#, "{]", "{}{}", "<html><body>Welcome</body></html>"] {
            let error = put_answered("200 OK", "", body).await;
            assert!(matches!(error, Error::Transport { retryable: true, sent: true, .. }), "{body}: {error:?}");
            assert!(error.may_have_been_applied());
            let message = error.to_string();
            assert!(message.starts_with("PutItem failed: could not read the response: "), "{message}");
            assert!(!message.contains("ada") && !message.contains("Welcome"), "{message}");
        }
    }

    #[tokio::test]
    async fn a_write_whose_answer_makes_no_sense_is_an_unknown_outcome() {
        let body = r#"{"Attributes":{"n":{"N":"not a number"}}}"#;
        let error = put_answered("200 OK", "", body).await;
        assert!(matches!(error, Error::Transport { retryable: false, sent: true, .. }), "{error:?}");

        let (endpoint, server) =
            answering(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()));
        let backend = std::sync::Arc::new(connect_to(endpoint).await);
        let client = crate::Client::with_backend(backend, crate::config::ClientConfig::default()).unwrap();
        let input = crate::types::PutItemInput { table_name: "t".into(), ..Default::default() };
        let error = client.put_item(input).await.result.unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, Error::OutcomeUnknown { .. }), "{error:?}");
    }

    #[tokio::test]
    async fn an_answer_that_does_not_match_its_checksum_is_a_lost_answer() {
        let body = r#"{"Attributes":{"pk":{"S":"ada"}}}"#;
        let checksum = |body: &str| format!("x-amz-crc32: {}\r\n", crc32fast::hash(body.as_bytes()));
        // Another letter: JSON as valid as the one DynamoDB sent.
        let error = put_answered("200 OK", &checksum(body), &body.replace("ada", "adb")).await;
        assert!(matches!(error, Error::Transport { retryable: true, sent: true, .. }), "{error:?}");
        assert!(error.to_string().contains("could not read the response: it does not match its CRC32"), "{error}");
        assert!(!error.to_string().contains("adb"), "{error}");
        // An error whose code cannot be trusted either.
        let refusal = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"The conditional request failed"}"#;
        let error = put_answered("400 Bad Request", &checksum(refusal), &refusal.replace("Failed", "Fooled")).await;
        assert!(matches!(error, Error::Transport { retryable: true, sent: true, .. }), "{error:?}");
        // The answer DynamoDB sent, and one without a checksum.
        for headers in [checksum(refusal), String::new()] {
            let error = put_answered("400 Bad Request", &headers, refusal).await;
            assert_eq!(error.kind(), Some(ErrorKind::ConditionalCheckFailed), "{error:?}");
        }
    }

    #[tokio::test]
    async fn an_empty_answer_is_no_success() {
        let error = put_answered("200 OK", "", "").await;
        assert!(matches!(error, Error::Transport { retryable: true, sent: true, .. }), "{error:?}");
        assert!(error.to_string().contains("could not read the response: it is empty"), "{error}");
    }

    #[tokio::test]
    async fn a_page_of_a_load_balancer_names_its_status() {
        let error = put_answered("502 Bad Gateway", "", "<html><h1>502 Bad Gateway</h1></html>").await;
        assert_eq!(error.kind(), Some(ErrorKind::Internal), "{error:?}");
        assert!(error.is_retryable() && error.may_have_been_applied());
        assert!(error.to_string().contains("HTTP 502 without an error of DynamoDB's"), "{error}");
        let error = put_answered("403 Forbidden", "", "<html>Blocked: ada@example.com</html>").await;
        assert!(!error.is_retryable() && !error.may_have_been_applied(), "{error:?}");
        assert!(error.to_string().contains("HTTP 403 without an error of DynamoDB's"), "{error}");
        assert!(!error.to_string().contains("ada"), "{error}");
    }

    #[tokio::test]
    async fn tags_are_answered_with_an_empty_body() {
        use crate::backend::Backend;
        // DynamoDB answers with no body, emulators with `{}`; the SDK reads neither, nor a page.
        for (body, answered) in [("", true), ("{}", true), ("<html>Welcome</html>", false), ("{", false)] {
            let answer =
                format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/t";
            let (endpoint, server) = answering(answer.clone());
            let tags = std::collections::BTreeMap::from([("team".into(), "a".into())]);
            let tagged = connect_to(endpoint).await.tag_resource(arn, tags).await;
            server.join().unwrap();
            let (endpoint, server) = answering(answer);
            let untagged = connect_to(endpoint).await.untag_resource(arn, vec!["team".into()]).await;
            server.join().unwrap();
            for result in [tagged, untagged] {
                assert_eq!(result.is_ok(), answered, "{body:?}: {result:?}");
                if let Err(error) = result {
                    assert!(matches!(error, Error::Transport { retryable: true, sent: true, .. }), "{error:?}");
                }
            }
        }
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
