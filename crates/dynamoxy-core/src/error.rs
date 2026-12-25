//! Error model for the core.
//!
//! Every fallible operation returns [`Result<T>`]. Messages say what to change, and
//! [`Error::is_retryable`] tells callers whether retrying the same operation may succeed.
//!
//! * [`Error::Config`] and [`Error::Validation`] are raised locally, before any I/O.
//! * [`Error::Service`] is an error returned by DynamoDB - or by the in-memory backend, which
//!   produces the same codes and messages as DynamoDB for the same situations. Its
//!   [`ErrorKind`] classifies the service error code in one place ([`ErrorKind::from_code`]).
//! * [`Error::Transport`] covers network failures and timeouts.
//! * [`Error::OutcomeUnknown`] is a write that may have been applied, without an answer that
//!   says whether it was (see [`crate::client`]).

use std::fmt;

use crate::value::Item;

/// Convenience alias used throughout the crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong in the core.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid configuration, detected before any I/O.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// A request failed validation before any I/O.
    #[error("{0}")]
    Validation(String),
    /// An error returned by DynamoDB (or by the in-memory backend, modelled on DynamoDB).
    #[error("{0}")]
    Service(Box<ServiceError>),
    /// A network, timeout or protocol failure.
    #[error("{operation} failed: {message}")]
    Transport {
        /// The operation that failed (`PutItem`, ...).
        operation: &'static str,
        /// What happened.
        message: String,
        /// Whether retrying the operation may succeed.
        retryable: bool,
        /// Whether the request may have reached DynamoDB. `false` when it failed before
        /// anything was sent (the connection could not be established: refused, DNS, TLS, no
        /// file descriptors, connect timeout), so a write was certainly not applied.
        sent: bool,
    },
    /// A write that may have been applied, without an answer that says whether it was: an
    /// attempt timed out, lost its connection, got a 5xx or an answer that cannot be read, and the
    /// write was not sent again (it could apply twice), or the answer to the next attempt may be
    /// the earlier attempt's doing (a failed condition, or old values).
    #[error("{operation} failed: {message}")]
    OutcomeUnknown {
        /// The operation (`PutItem`, ...).
        operation: &'static str,
        /// What happened.
        message: String,
        /// The item DynamoDB returned to the later attempt (with its failed condition, or as its
        /// old values), when there is one.
        item: Option<Item>,
    },
    /// Credentials are missing or could not be loaded: nothing was applied (an attempt may have been sent, and refused
    /// for the ones before).
    #[error("could not load AWS credentials: {message}")]
    Credentials {
        /// What happened, and what to do about it. Never what a source answered or printed.
        message: String,
        /// Whether the same call may succeed later: the source did not answer, or failed. Not when
        /// none is configured, or when it refused.
        retryable: bool,
    },
    /// The client is shut down.
    #[error("the dynamoxy client is shut down")]
    Shutdown,
}

/// Classification of DynamoDB error codes. Decides retries and the Python exception class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// `ValidationException`: the request is invalid.
    Validation,
    /// `ConditionalCheckFailedException`: a condition expression evaluated to false.
    ConditionalCheckFailed,
    /// `TransactionCanceledException`: a transaction was canceled (see the reasons).
    TransactionCanceled,
    /// `TransactionConflictException`: another transaction is updating the item.
    TransactionConflict,
    /// `TransactionInProgressException`: a transaction with the same token is still running.
    TransactionInProgress,
    /// `IdempotentParameterMismatchException`: a client request token was reused with other parameters.
    IdempotentParameterMismatch,
    /// `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded`.
    Throttling,
    /// `ReplicatedWriteConflictException`: a write to a global table with multi-Region strong
    /// consistency met a write of the same item in another Region. Nothing was applied; retryable.
    ReplicatedWriteConflict,
    /// `ResourceNotFoundException`: the table, index or backup does not exist (or is not active yet).
    ResourceNotFound,
    /// `ResourceInUseException`: the table exists already or is being created, updated or deleted.
    ResourceInUse,
    /// `LimitExceededException`: too many concurrent control-plane operations, an index created
    /// while another one is, too many tables or tags. Retryable only when the message says too
    /// many operations run at once ([`ServiceError::is_retryable`]).
    LimitExceeded,
    /// `ItemCollectionSizeLimitExceededException`: an item collection exceeds 10 GB (local indexes).
    ItemCollectionSizeLimitExceeded,
    /// `BackupNotFoundException`, `BackupInUseException`, `TableNotFoundException`, ...
    Backup,
    /// `PointInTimeRecoveryUnavailableException`, `ContinuousBackupsUnavailableException`.
    ContinuousBackups,
    /// `DuplicateItemException`: a PartiQL `INSERT` targets an existing item.
    DuplicateItem,
    /// `AccessDeniedException`, `UnrecognizedClientException`, signature and token errors.
    AccessDenied,
    /// A signature refused because the host's clock differs from DynamoDB's by more than five
    /// minutes: `InvalidSignatureException` with `Signature expired` or `Signature not yet
    /// current`, `RequestTimeTooSkewed`, or (AWS adapter) a signature error whose response's
    /// `Date` is more than five minutes from the local clock. Nothing was applied; the SDK corrects its
    /// clock from the response, so the client retries the attempt once, at once.
    ClockSkew,
    /// `InternalServerError`, `ServiceUnavailable` and other 5xx errors.
    Internal,
    /// Any other code.
    Other,
}

/// Codes of signature errors that clock skew causes: with a response `Date` more than five
/// minutes from the local clock, the AWS adapter classifies them as [`ErrorKind::ClockSkew`].
/// The SDK's list (`aws-runtime` `service_clock_skew.rs`) without `AccessDeniedException`: an
/// IAM denial is not a signature error, and the local clock stays off after the SDK corrects its
/// own, so a denial would read as skew on every later call.
pub const CLOCK_SKEW_CODES: [&str; 4] =
    ["InvalidSignatureException", "SignatureDoesNotMatch", "AuthFailure", "RequestTimeTooSkewed"];

/// Whether a signature error's message says the request's time is too far from DynamoDB's
/// (SigV4's `Signature expired: 20261216T010000Z is now earlier than 20261216T010500Z
/// (20261216T011000Z - 5 min.)`, or `Signature not yet current: ... is still later than ...`).
pub fn is_clock_skew_message(message: &str) -> bool {
    message.starts_with("Signature expired") || message.starts_with("Signature not yet current")
}

/// Whether a `LimitExceededException`'s message says too many control-plane operations run at
/// once (`Subscriber limit exceeded: Only 10 tables can be created, updated, or deleted
/// simultaneously`, the 500 concurrent operations of an account), which a later retry may find
/// done. Not the one online index a table can create or delete at a time (`Only 1 online index
/// can be created or deleted simultaneously per table`), which takes minutes and which
/// `ensure_tables()` waits for, nor quotas (tables, tags, throughput decreases a day).
pub fn is_concurrency_limit_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    (lower.contains("simultaneous") || lower.contains("concurrent")) && !lower.contains("index")
}

impl ErrorKind {
    /// Classifies a service error by its code and message: [`Self::from_code`], and
    /// [`Self::ClockSkew`] for an `InvalidSignatureException` whose message says the signature
    /// expired or is not yet current.
    pub fn classify(code: &str, message: &str) -> Self {
        match Self::from_code(code) {
            Self::AccessDenied if code == "InvalidSignatureException" && is_clock_skew_message(message) => {
                Self::ClockSkew
            }
            kind => kind,
        }
    }

    /// Classifies a service error code (the `__type` of a DynamoDB error response).
    pub fn from_code(code: &str) -> Self {
        match code {
            "ValidationException" | "SerializationException" => Self::Validation,
            "ConditionalCheckFailedException" => Self::ConditionalCheckFailed,
            "TransactionCanceledException" => Self::TransactionCanceled,
            "TransactionConflictException" => Self::TransactionConflict,
            "TransactionInProgressException" => Self::TransactionInProgress,
            "IdempotentParameterMismatchException" => Self::IdempotentParameterMismatch,
            "ProvisionedThroughputExceededException" | "ThrottlingException" | "RequestLimitExceeded" => {
                Self::Throttling
            }
            "ReplicatedWriteConflictException" => Self::ReplicatedWriteConflict,
            "RequestTimeTooSkewed" => Self::ClockSkew,
            "ResourceNotFoundException" => Self::ResourceNotFound,
            "ResourceInUseException" => Self::ResourceInUse,
            "LimitExceededException" => Self::LimitExceeded,
            "ItemCollectionSizeLimitExceededException" => Self::ItemCollectionSizeLimitExceeded,
            "BackupNotFoundException"
            | "BackupInUseException"
            | "TableNotFoundException"
            | "TableInUseException"
            | "TableAlreadyExistsException"
            | "InvalidRestoreTimeException" => Self::Backup,
            "PointInTimeRecoveryUnavailableException" | "ContinuousBackupsUnavailableException" => {
                Self::ContinuousBackups
            }
            // DynamoDB Local (LocalStack's DynamoDB) sends `DuplicateItem` (docs/parity, round 3).
            "DuplicateItemException" | "DuplicateItem" => Self::DuplicateItem,
            "AccessDeniedException"
            | "MissingAuthenticationTokenException"
            | "UnrecognizedClientException"
            | "InvalidSignatureException"
            | "IncompleteSignatureException"
            | "ExpiredTokenException"
            | "InvalidClientTokenId" => Self::AccessDenied,
            "InternalServerError" | "InternalFailure" | "ServiceUnavailable" | "ServiceUnavailableException" => {
                Self::Internal
            }
            _ => Self::Other,
        }
    }

    /// Whether errors of this kind are transient. `LimitExceeded` is decided by the message
    /// ([`ServiceError::is_retryable`]); `ClockSkew` is retried once ([`crate::client`]).
    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::Throttling
                | Self::Internal
                | Self::TransactionConflict
                | Self::TransactionInProgress
                | Self::ReplicatedWriteConflict
                | Self::ClockSkew
        )
    }

    /// Stable lower-case name (`"conditional_check_failed"`), used across the Python boundary.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Validation => "validation",
            Self::ConditionalCheckFailed => "conditional_check_failed",
            Self::TransactionCanceled => "transaction_canceled",
            Self::TransactionConflict => "transaction_conflict",
            Self::TransactionInProgress => "transaction_in_progress",
            Self::IdempotentParameterMismatch => "idempotent_parameter_mismatch",
            Self::Throttling => "throttling",
            Self::ReplicatedWriteConflict => "replicated_write_conflict",
            Self::ResourceNotFound => "resource_not_found",
            Self::ResourceInUse => "resource_in_use",
            Self::LimitExceeded => "limit_exceeded",
            Self::ItemCollectionSizeLimitExceeded => "item_collection_size_limit_exceeded",
            Self::Backup => "backup",
            Self::ContinuousBackups => "continuous_backups",
            Self::DuplicateItem => "duplicate_item",
            Self::AccessDenied => "access_denied",
            Self::ClockSkew => "clock_skew",
            Self::Internal => "internal",
            Self::Other => "other",
        }
    }
}

/// Why one operation of a canceled transaction failed (`CancellationReasons` in DynamoDB).
#[derive(Clone, Debug, PartialEq)]
pub struct CancellationReason {
    /// `None` (this operation did not fail), `ConditionalCheckFailed`, `TransactionConflict`,
    /// `ValidationError`, `ThrottlingError`, `ProvisionedThroughputExceeded`, ...
    pub code: String,
    /// Details, when DynamoDB provides them.
    pub message: Option<String>,
    /// The item as it was, when the operation asked for `ReturnValuesOnConditionCheckFailure=ALL_OLD`.
    pub item: Option<Item>,
}

impl CancellationReason {
    /// The reason of an operation that did not fail.
    pub fn none() -> Self {
        Self { code: "None".into(), message: None, item: None }
    }

    /// Whether this operation failed.
    pub fn failed(&self) -> bool {
        self.code != "None"
    }

    /// Whether DynamoDB throttled this operation.
    pub fn throttled(&self) -> bool {
        matches!(self.code.as_str(), "ThrottlingError" | "ProvisionedThroughputExceeded")
    }
}

/// Why DynamoDB throttled a request (`ThrottlingReasons` of its throttling errors): which limit
/// of which table or index was exceeded. Neither holds item contents or key values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThrottlingReason {
    /// `<Table|Index><Read|Write><Limit>`, the limit being `ProvisionedThroughputExceeded`,
    /// `AccountLimitExceeded`, `KeyRangeThroughputExceeded` (a hot partition key) or
    /// `MaxOnDemandThroughputExceeded`: `TableWriteKeyRangeThroughputExceeded`, ...
    pub reason: String,
    /// The ARN of the throttled table or index, when DynamoDB names it.
    pub resource: Option<String>,
}

/// An error returned by DynamoDB (or the in-memory backend).
#[derive(Clone, Debug, PartialEq)]
pub struct ServiceError {
    /// Classification of [`Self::code`].
    pub kind: ErrorKind,
    /// The service error code, e.g. `ConditionalCheckFailedException`.
    pub code: String,
    /// The service's message.
    pub message: String,
    /// The operation that failed (`PutItem`, `Query`, ...).
    pub operation: &'static str,
    /// AWS request id, when known.
    pub request_id: Option<String>,
    /// HTTP status code, when known.
    pub status: Option<u16>,
    /// For `ConditionalCheckFailed` with `ReturnValuesOnConditionCheckFailure=ALL_OLD`: the item.
    pub item: Option<Item>,
    /// For `TransactionCanceled`: one reason per operation of the transaction, in order.
    pub cancellation_reasons: Vec<CancellationReason>,
    /// For `Throttling`: why DynamoDB throttled the request, when it says.
    pub throttling_reasons: Vec<ThrottlingReason>,
    /// For `ClockSkew`: DynamoDB refused the request again after the SDK corrected its clock
    /// from an earlier refusal (the client's one clock skew retry, or a managed batch's resend).
    /// No retry helps until the host's clock is fixed, so the error is not retryable.
    pub skew_persists: bool,
    /// For `AccessDenied`: DynamoDB refused the credentials themselves (they expired, or were
    /// revoked) and the client loads them again for its next attempt, so one retry may succeed.
    pub credentials_renewable: bool,
}

/// Members of a request whose refused value a message may quote: numbers, names and settings of the
/// application's code. Values of any other member may come from its users.
const QUOTED_MEMBERS: [&str; 21] = [
    "attributeDefinitions",
    "backupArn",
    "backupName",
    "billingMode",
    "globalSecondaryIndexUpdates",
    "globalSecondaryIndexes",
    "indexName",
    "keySchema",
    "limit",
    "localSecondaryIndexes",
    "onDemandThroughput",
    "pointInTimeRecoverySpecification",
    "provisionedThroughput",
    "resourceArn",
    "segment",
    "select",
    "sourceTableName",
    "tableName",
    "targetTableName",
    "timeToLiveSpecification",
    "totalSegments",
];

/// Whether a message may name `value`, which was refused at `member` (`globalSecondaryIndexes.1.member.indexName`).
fn may_quote(value: &str, member: &str) -> bool {
    let whole_list = matches!(value, "" | "[]" | "{}");
    let short = value.len() <= 255 && !value.contains(['\'', '\n']);
    let first = member.split('.').next().unwrap_or(member);
    whole_list || (short && QUOTED_MEMBERS.contains(&first))
}

/// `message` without the values of `Value '...' at 'member' failed to satisfy constraint: ...`,
/// except those of [`QUOTED_MEMBERS`].
fn without_refused_members(message: &str) -> String {
    const VALUE: &str = "Value '";
    const AT: &str = "' at '";
    let mut kept = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(start) = rest.find(VALUE) {
        let quoted = &rest[start + VALUE.len()..];
        kept.push_str(&rest[..start]);
        let member_of = |text: &str| text.split('\'').next().unwrap_or_default().to_owned();
        if let Some((value, after)) = quoted.split_once(AT)
            && may_quote(value, &member_of(after))
            && !after[..after.find(VALUE).unwrap_or(after.len())].contains(AT)
        {
            kept.push_str(&rest[start..start + VALUE.len() + value.len() + AT.len()]);
            rest = after;
            continue;
        }
        // The value may hold anything, also what reads like the end of it: the last member is a real one.
        kept.push_str("(value left out)");
        if let Some((_, after)) = quoted.rsplit_once(AT) {
            kept.push_str(" at '");
            kept.push_str(after);
        }
        return kept;
    }
    kept.push_str(rest);
    kept
}

/// A service message without the values DynamoDB quotes in it.
///
/// DynamoDB names some refused operands with their values (`The BETWEEN operator requires upper
/// bound to be greater than or equal to lower bound; lower bound operand: AttributeValue:
/// {S:...}, ...`), the elements of a set (`Input collection [a, a] contains duplicates.`), a text that
/// is no number, a refused idempotency token (`Value '...' at 'clientRequestToken' failed ...`), and,
/// when a signature does not match, the request it expected, session token included. Such values
/// come from items, requests and credentials (key values, personal data, secrets), and messages
/// end up in logs, traces and exception texts. Everything from the first of them on is left out, as a
/// value may hold any character.
#[must_use]
pub fn without_values(message: String) -> String {
    const QUOTES: [&str; 5] = [
        "AttributeValue:",
        "Input collection [",
        "converted to a numeric value:",
        "The Canonical String for this request",
        "The String-to-Sign",
    ];
    if let Some(at) = QUOTES.iter().filter_map(|quote| message.find(quote)).min() {
        let (before, quoted) = message.split_at(at);
        let before = without_refused_members(before);
        if quoted.starts_with("Input collection [") {
            return format!("{before}Input collection (values left out) contains duplicates.");
        }
        let what = if quoted.starts_with("converted") { "converted to a numeric value " } else { "" };
        return format!("{before}{what}(values left out)");
    }
    if message.contains("Value '") { without_refused_members(&message) } else { message }
}

impl ServiceError {
    /// A service error with `code` (classified with [`ErrorKind::classify`]); values quoted in
    /// `message` are left out (see [`without_values`]).
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        let code = code.into();
        let message = without_values(message.into());
        Self {
            kind: ErrorKind::classify(&code, &message),
            code,
            message,
            operation: "",
            request_id: None,
            status: Some(400),
            item: None,
            cancellation_reasons: Vec::new(),
            throttling_reasons: Vec::new(),
            skew_persists: false,
            credentials_renewable: false,
        }
    }

    /// `ValidationException` with `message`.
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new("ValidationException", message)
    }

    /// Whether this is DynamoDB's refusal of an item over its 400 KB limit (counted with the
    /// item's entries in the table's local secondary indexes): a `ValidationException` whose
    /// message is one of [`ITEM_SIZE_MESSAGES`], also inside the `1 validation error detected: `
    /// envelope.
    pub fn is_item_too_large(&self) -> bool {
        self.kind == ErrorKind::Validation && is_item_size_message(&self.message)
    }

    /// `ConditionalCheckFailedException`, with the old item if it was requested.
    pub fn conditional_check_failed(item: Option<Item>) -> Self {
        Self { item, ..Self::new("ConditionalCheckFailedException", "The conditional request failed") }
    }

    /// `ResourceNotFoundException` with `message`.
    pub fn resource_not_found(message: impl Into<String>) -> Self {
        Self::new("ResourceNotFoundException", message)
    }

    /// `ResourceInUseException` with `message`.
    pub fn resource_in_use(message: impl Into<String>) -> Self {
        Self::new("ResourceInUseException", message)
    }

    /// `TransactionCanceledException` with one reason per operation.
    pub fn transaction_canceled(reasons: Vec<CancellationReason>) -> Self {
        let codes: Vec<&str> = reasons.iter().map(|reason| reason.code.as_str()).collect();
        let message = format!(
            "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
            codes.join(", ")
        );
        Self { cancellation_reasons: reasons, ..Self::new("TransactionCanceledException", message) }
    }

    /// Sets the operation name.
    #[must_use]
    pub fn with_operation(mut self, operation: &'static str) -> Self {
        self.operation = operation;
        self
    }

    /// Whether retrying the same request unchanged may succeed.
    ///
    /// A canceled transaction is retryable when every failed operation failed for a transient
    /// reason (conflicts and throttling), never when a condition failed.
    pub fn is_retryable(&self) -> bool {
        if self.kind == ErrorKind::TransactionCanceled {
            let mut failed = self.cancellation_reasons.iter().filter(|reason| reason.failed()).peekable();
            return failed.peek().is_some()
                && failed.all(|reason| {
                    matches!(
                        reason.code.as_str(),
                        "TransactionConflict" | "ThrottlingError" | "ProvisionedThroughputExceeded"
                    )
                });
        }
        if self.kind == ErrorKind::LimitExceeded {
            return is_concurrency_limit_message(&self.message);
        }
        if self.kind == ErrorKind::ClockSkew {
            return !self.skew_persists;
        }
        if self.kind == ErrorKind::AccessDenied {
            return self.credentials_renewable;
        }
        self.kind.is_retryable()
    }

    /// Whether a retry after this error waits as after throttling (`throttle_base_delay`,
    /// `throttle_max_delay`) and takes a throttling retry's tokens from the retry budget:
    /// throttling, a retryable canceled transaction one of whose operations was throttled, and
    /// too many control-plane operations at once (the SDKs count `LimitExceededException` as
    /// throttling).
    pub fn backs_off_as_throttling(&self) -> bool {
        match self.kind {
            ErrorKind::Throttling => true,
            ErrorKind::LimitExceeded => self.is_retryable(),
            ErrorKind::TransactionCanceled => {
                self.is_retryable() && self.cancellation_reasons.iter().any(CancellationReason::throttled)
            }
            _ => false,
        }
    }

    /// Whether DynamoDB throttled the request, or an operation of the transaction it canceled.
    pub fn throttled(&self) -> bool {
        self.kind == ErrorKind::Throttling || self.cancellation_reasons.iter().any(CancellationReason::throttled)
    }

    /// Whether DynamoDB refused the request only because of other writes of the same items:
    /// `TransactionConflictException`, a transaction canceled only by conflicts, and a replicated
    /// write conflict. It applied nothing, and it says nothing about the other items or the
    /// service, so a retry after it takes nothing from the retry budget. A transaction canceled by
    /// conflicts and throttling together is throttling ([`Self::backs_off_as_throttling`]).
    pub fn is_conflict(&self) -> bool {
        match self.kind {
            ErrorKind::TransactionConflict | ErrorKind::ReplicatedWriteConflict => true,
            ErrorKind::TransactionCanceled => self.is_retryable() && !self.backs_off_as_throttling(),
            _ => false,
        }
    }
}

/// What a clock skew error asks of the reader, after DynamoDB's message.
const CLOCK_SKEW_HINT: &str = " (the host's clock differs from DynamoDB's by more than 5 minutes: synchronize it, \
                               with NTP for example)";

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.operation.is_empty() {
            write!(f, "{}: {}", self.code, self.message)?;
        } else {
            write!(f, "{} failed: {}: {}", self.operation, self.code, self.message)?;
        }
        if self.kind == ErrorKind::ClockSkew {
            f.write_str(CLOCK_SKEW_HINT)?;
        }
        if !self.throttling_reasons.is_empty() {
            let reasons: Vec<&str> = self.throttling_reasons.iter().map(|reason| reason.reason.as_str()).collect();
            write!(f, " (throttling reasons: {})", reasons.join(", "))?;
        }
        Ok(())
    }
}

impl From<ServiceError> for Error {
    fn from(error: ServiceError) -> Self {
        Self::Service(Box::new(error))
    }
}

impl Error {
    /// Whether retrying the same operation unchanged may succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Service(error) => error.is_retryable(),
            Self::Transport { retryable, .. } | Self::Credentials { retryable, .. } => *retryable,
            _ => false,
        }
    }

    /// Whether the request may have been applied although it failed: a timeout, a lost
    /// connection, a 5xx (DynamoDB: "the operation may have succeeded or failed") or an answer that
    /// cannot be read. DynamoDB applies nothing of a request it throttles or rejects, and nothing
    /// of one that never left the process (a failure to connect).
    pub fn may_have_been_applied(&self) -> bool {
        match self {
            Self::Transport { sent, .. } => *sent,
            Self::Service(error) => error.kind == ErrorKind::Internal,
            _ => false,
        }
    }

    /// Marks a clock skew error as refused again after the SDK corrected its clock
    /// ([`ServiceError::skew_persists`]): it is no longer retryable. Other errors are unchanged.
    #[must_use]
    pub fn with_skew_persisting(mut self) -> Self {
        if let Self::Service(service) = &mut self
            && service.kind == ErrorKind::ClockSkew
        {
            service.skew_persists = true;
        }
        self
    }

    /// Whether DynamoDB refused the request's credentials and the next attempt gets new ones
    /// ([`ServiceError::credentials_renewable`]).
    pub fn renews_credentials(&self) -> bool {
        self.as_service().is_some_and(|service| service.credentials_renewable)
    }

    /// Marks refused credentials as refused again after they were loaded anew: the error is no
    /// longer retryable. Other errors are unchanged.
    #[must_use]
    pub fn with_credentials_refused_again(mut self) -> Self {
        if let Self::Service(service) = &mut self {
            service.credentials_renewable = false;
        }
        self
    }

    /// A `ValidationException`-style service error (what DynamoDB returns for invalid requests).
    pub fn validation_exception(message: impl Into<String>) -> Self {
        ServiceError::validation(message).into()
    }

    /// The service error, if this is one.
    pub fn as_service(&self) -> Option<&ServiceError> {
        match self {
            Self::Service(error) => Some(error),
            _ => None,
        }
    }

    /// The error kind of a service error.
    pub fn kind(&self) -> Option<ErrorKind> {
        self.as_service().map(|error| error.kind)
    }

    /// Whether a retry after this error waits and pays as after throttling
    /// ([`ServiceError::backs_off_as_throttling`]).
    pub fn backs_off_as_throttling(&self) -> bool {
        self.as_service().is_some_and(ServiceError::backs_off_as_throttling)
    }

    /// Whether DynamoDB throttled the attempt ([`ServiceError::throttled`]).
    pub fn throttled(&self) -> bool {
        self.as_service().is_some_and(ServiceError::throttled)
    }

    /// Whether DynamoDB refused the request only because of other writes of the same items
    /// ([`ServiceError::is_conflict`]).
    pub fn is_conflict(&self) -> bool {
        self.as_service().is_some_and(ServiceError::is_conflict)
    }

    /// Sets the operation of a service error or a failed answer that names none yet (other errors
    /// are returned unchanged).
    #[must_use]
    pub fn with_operation(mut self, operation: &'static str) -> Self {
        if let Self::Transport { operation: named, .. } = &mut self
            && named.is_empty()
        {
            *named = operation;
        }
        match self {
            Self::Service(mut error) => {
                if error.operation.is_empty() {
                    error.operation = operation;
                }
                Self::Service(error)
            }
            other => other,
        }
    }
}

/// DynamoDB's message for an item over its 400 KB limit: of `PutItem`, `BatchWriteItem` and the
/// cancellation reasons of `TransactWriteItems` (measured in eu-north-1, docs/parity).
pub const ITEM_SIZE_MESSAGE: &str = "Item size has exceeded the maximum allowed size";

/// DynamoDB's message for an `UpdateItem` that makes an item exceed its 400 KB limit.
pub const UPDATE_SIZE_MESSAGE: &str = "Item size to update has exceeded the maximum allowed size";

/// DynamoDB's messages for an item over its 400 KB limit ([`ITEM_SIZE_MESSAGE`],
/// [`UPDATE_SIZE_MESSAGE`]).
pub const ITEM_SIZE_MESSAGES: [&str; 2] = [ITEM_SIZE_MESSAGE, UPDATE_SIZE_MESSAGE];

/// Whether `message` is (or holds) one of [`ITEM_SIZE_MESSAGES`].
pub fn is_item_size_message(message: &str) -> bool {
    ITEM_SIZE_MESSAGES.iter().any(|known| message.contains(known))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn item_size_refusals_are_recognized() {
        assert!(ServiceError::validation("Item size has exceeded the maximum allowed size").is_item_too_large());
        assert!(
            ServiceError::validation("Item size to update has exceeded the maximum allowed size").is_item_too_large()
        );
        assert!(
            ServiceError::validation("1 validation error detected: Item size has exceeded the maximum allowed size")
                .is_item_too_large()
        );
        assert!(!ServiceError::validation("One or more parameter values were invalid").is_item_too_large());
        assert!(!ServiceError::new("InternalServerError", ITEM_SIZE_MESSAGES[0]).is_item_too_large(), "not a refusal");
    }

    #[test]
    fn service_messages_leave_out_quoted_values() {
        let error = ServiceError::validation(
            "Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be greater than or equal to \
             lower bound; lower bound operand: AttributeValue: {S:ada@example.com}, upper bound operand: \
             AttributeValue: {S:a}",
        );
        assert!(!error.message.contains("ada@example.com"));
        assert!(error.message.ends_with("lower bound operand: (values left out)"), "{}", error.message);
        assert_eq!(ServiceError::validation("no values here").message, "no values here");
    }

    #[test]
    fn messages_leave_out_the_values_they_quote() {
        const FAILED: &str = "failed to satisfy constraint: Member must have length less than or equal to 36";
        let cases = [
            (
                format!("1 validation error detected: Value 'secret' at 'clientRequestToken' {FAILED}"),
                format!("1 validation error detected: (value left out) at 'clientRequestToken' {FAILED}"),
            ),
            (
                // Settings of the application's code stay, which say what to fix.
                format!("Value '0' at 'limit' {FAILED}; Value 'secret' at 'nextToken' {FAILED}"),
                format!("Value '0' at 'limit' {FAILED}; (value left out) at 'nextToken' {FAILED}"),
            ),
            (
                // A value that reads like the end of one.
                format!("Value 'x' at 'limit' secret' at 'clientRequestToken' {FAILED}"),
                format!("(value left out) at 'clientRequestToken' {FAILED}"),
            ),
            (
                // Longer than any setting, or of several lines: not a name that the code gave.
                format!("Value '{}' at 'tableName' {FAILED}", "x".repeat(256)),
                format!("(value left out) at 'tableName' {FAILED}"),
            ),
            (format!("Value 'a\nb' at 'tableName' {FAILED}"), format!("(value left out) at 'tableName' {FAILED}")),
            (format!("Value '{{}}' at 'requestItems' {FAILED}"), format!("Value '{{}}' at 'requestItems' {FAILED}")),
            ("Value 'secret".to_owned(), "(value left out)".to_owned()),
            (
                "Input collection [secret, secret] contains duplicates.".to_owned(),
                "Input collection (values left out) contains duplicates.".to_owned(),
            ),
            (
                "The parameter cannot be converted to a numeric value: secret".to_owned(),
                "The parameter cannot be converted to a numeric value (values left out)".to_owned(),
            ),
            (
                "It does not match. The Canonical String for this request should have been 'secret'".to_owned(),
                "It does not match. (values left out)".to_owned(),
            ),
            ("The parameter is invalid".to_owned(), "The parameter is invalid".to_owned()),
        ];
        for (message, expected) in cases {
            assert_eq!(without_values(message), expected);
        }
    }

    #[test]
    fn codes_are_classified() {
        assert_eq!(ErrorKind::from_code("ProvisionedThroughputExceededException"), ErrorKind::Throttling);
        assert_eq!(ErrorKind::from_code("ConditionalCheckFailedException"), ErrorKind::ConditionalCheckFailed);
        assert_eq!(ErrorKind::from_code("MissingAuthenticationTokenException"), ErrorKind::AccessDenied);
        assert_eq!(ErrorKind::from_code("DuplicateItem"), ErrorKind::DuplicateItem, "DynamoDB Local's code");
        let limit = ErrorKind::from_code("ItemCollectionSizeLimitExceededException");
        assert_eq!(limit, ErrorKind::ItemCollectionSizeLimitExceeded);
        for code in ["PointInTimeRecoveryUnavailableException", "ContinuousBackupsUnavailableException"] {
            assert_eq!(ErrorKind::from_code(code), ErrorKind::ContinuousBackups);
        }
        assert_eq!(ErrorKind::from_code("SomethingNew"), ErrorKind::Other);
        assert!(ErrorKind::Throttling.is_retryable());
        assert!(!ErrorKind::Validation.is_retryable());
    }

    #[test]
    fn clock_skew_is_told_by_the_message_of_a_signature_error() {
        let expired = "Signature expired: 20261216T010000Z is now earlier than 20261216T010500Z (20261216T011000Z - 5 \
                       min.)";
        let early = "Signature not yet current: 20261216T013000Z is still later than 20261216T011500Z (20261216T011000Z \
                     + 5 min.)";
        assert_eq!(ServiceError::new("InvalidSignatureException", expired).kind, ErrorKind::ClockSkew);
        assert_eq!(ServiceError::new("InvalidSignatureException", early).kind, ErrorKind::ClockSkew);
        assert_eq!(ServiceError::new("RequestTimeTooSkewed", "skewed").kind, ErrorKind::ClockSkew);
        let mismatch =
            ServiceError::new("InvalidSignatureException", "The request signature we calculated does not match");
        assert_eq!(mismatch.kind, ErrorKind::AccessDenied);
        assert!(!mismatch.is_retryable());
        let skew = ServiceError::new("InvalidSignatureException", expired).with_operation("PutItem");
        assert!(skew.is_retryable() && !skew.backs_off_as_throttling());
        assert!(skew.to_string().contains("synchronize it"), "{skew}");
    }

    #[test]
    fn limit_exceeded_is_retried_only_for_operations_running_at_once() {
        let concurrent = ServiceError::new(
            "LimitExceededException",
            "Subscriber limit exceeded: Only 10 tables can be created, updated, or deleted simultaneously",
        );
        assert!(concurrent.is_retryable() && concurrent.backs_off_as_throttling());
        let too_many = ServiceError::new("LimitExceededException", "Too many concurrent control plane operations");
        assert!(too_many.is_retryable());
        for message in [
            "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table",
            "Too many tags: a resource can have at most 50",
            "Subscriber limit exceeded: Provisioned throughput decreases are limited within a given UTC day",
        ] {
            let error = ServiceError::new("LimitExceededException", message);
            assert!(!error.is_retryable() && !error.backs_off_as_throttling(), "{message}");
        }
    }

    #[test]
    fn replicated_write_conflicts_are_retryable() {
        let error = Error::from(ServiceError::new("ReplicatedWriteConflictException", "conflict"));
        assert_eq!(error.kind(), Some(ErrorKind::ReplicatedWriteConflict));
        assert!(error.is_retryable() && !error.may_have_been_applied() && !error.backs_off_as_throttling());
    }

    #[test]
    fn throttling_reasons_are_named_in_the_message() {
        let mut error = ServiceError::new("ThrottlingException", "slow down").with_operation("Query");
        assert!(error.backs_off_as_throttling());
        error.throttling_reasons = vec![
            ThrottlingReason { reason: "IndexReadKeyRangeThroughputExceeded".into(), resource: None },
            ThrottlingReason { reason: "TableReadProvisionedThroughputExceeded".into(), resource: None },
        ];
        assert_eq!(
            error.to_string(),
            "Query failed: ThrottlingException: slow down (throttling reasons: IndexReadKeyRangeThroughputExceeded, \
             TableReadProvisionedThroughputExceeded)"
        );
    }

    #[test]
    fn canceled_transactions_are_retryable_only_for_transient_reasons() {
        let reason = |code: &str| CancellationReason { code: code.into(), message: None, item: None };
        let transient =
            ServiceError::transaction_canceled(vec![CancellationReason::none(), reason("TransactionConflict")]);
        assert!(transient.is_retryable());
        let condition =
            ServiceError::transaction_canceled(vec![reason("ConditionalCheckFailed"), reason("ThrottlingError")]);
        assert!(!condition.is_retryable());
        assert!(transient.message.contains("[None, TransactionConflict]"));
        // A conflict retries after base_delay; an operation that was throttled after the
        // throttling backoff, at a throttling retry's cost.
        assert!(!transient.backs_off_as_throttling());
        assert!(transient.is_conflict());
        for code in ["ThrottlingError", "ProvisionedThroughputExceeded"] {
            let throttled = ServiceError::transaction_canceled(vec![reason("TransactionConflict"), reason(code)]);
            assert!(throttled.is_retryable() && throttled.backs_off_as_throttling(), "{code}");
            assert!(!throttled.is_conflict(), "{code}");
        }
        assert!(!condition.backs_off_as_throttling());
        let lost =
            ServiceError::transaction_canceled(vec![reason("ConditionalCheckFailed"), reason("TransactionConflict")]);
        assert!(!condition.is_conflict() && !lost.is_conflict());
        for (code, conflict) in [
            ("TransactionConflictException", true),
            ("ReplicatedWriteConflictException", true),
            ("ConditionalCheckFailedException", false),
            ("TransactionInProgressException", false),
            ("ThrottlingException", false),
            ("InternalServerError", false),
        ] {
            assert_eq!(ServiceError::new(code, "message").is_conflict(), conflict, "{code}");
        }
    }

    #[test]
    fn display_includes_the_operation() {
        let error = Error::from(ServiceError::validation("bad").with_operation("PutItem"));
        assert_eq!(error.to_string(), "PutItem failed: ValidationException: bad");
    }
}
