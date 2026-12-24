//! [`Client`]: validated configuration, a backend, retries, timeouts, events and metrics.
//!
//! Every operation returns a [`Call`]: the result plus [`OperationStats`] (attempts, throttles,
//! duration), so callers can trace failed calls too. Retries follow [`crate::config::RetryConfig`]
//! with exponential backoff and full jitter; every attempt has its own timeout, and
//! `total_timeout` bounds them all: no retry starts past it, and the last attempt's timeout is
//! cut to the time left (a managed batch shares one deadline across its requests and rounds).
//!
//! Managed batches ([`Client::batch_write`], [`Client::batch_get`]) split any number of requests
//! into DynamoDB-sized chunks, send them with bounded concurrency and resend unprocessed items
//! with backoff for up to `batch_max_rounds` rounds.
//!
//! An attempt that timed out, lost its connection, got a 5xx or an answer that cannot be read may
//! have been applied ([`Error::may_have_been_applied`]). Reads, transactions (whose client request
//! token makes them idempotent) and writes that apply once even when sent twice are sent again. An
//! update that would apply twice (`ADD n :one`, `SET l = list_append(l, :v)`, `DELETE l[0] :v`) is not: the call
//! fails with [`Error::OutcomeUnknown`]. So does a write whose next attempt gives an answer that
//! the earlier attempt may have caused: a failed condition (`create()` of an item the earlier
//! attempt created), a `DuplicateItem` of a PartiQL `INSERT`, or old values (the item the earlier
//! attempt wrote, or the absence of the item it deleted). With `retry_timeouts` off, a write that
//! timed out, lost its connection or got an answer that cannot be read is not sent again and fails
//! with [`Error::OutcomeUnknown`] too; calls that are always sent again (reads, batch writes, table
//! operations) keep their retryable [`Error::Transport`]. An attempt that failed to connect sent
//! nothing (`Error::Transport { sent: false, .. }`): it leaves no outcome unknown, and every write
//! is sent again after it.
//!
//! Table operations are sent again too, and settle a refusal their earlier attempt may have
//! caused, or the lack of an answer, by describing the table (`run_settled`): a `CreateTable`
//! that finds its own table, a `DeleteTable` that finds none, an `UpdateTable` or
//! `UpdateTimeToLive` whose change is there succeed; a retryable error stands only when the table
//! shows that nothing was applied. `CreateBackup` and the restores, which would create a second backup or fail on their
//! own table, are not sent again.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::backend::aws::AwsBackend;
use crate::backend::memory::MemoryBackend;
use crate::backend::memory::partiql::{self, Effect};
use crate::backend::{Attempt, Backend};
use crate::config::ClientConfig;
use crate::error::{Error, ErrorKind, Result, ServiceError};
use crate::events::{Event, EventBus, EventKind};
use crate::expr::{
    Condition, ExpressionKind, PathElement, Placeholders, UpdateExpression, is_idempotent, parse_condition,
    parse_update,
};
use crate::metrics::{Metrics, Operation};
use crate::retry::{RETRY_COST, RetryBudget, THROTTLING_RETRY_COST, backoff, backoff_at_least, throttle_backoff};
use crate::types::{
    BackupDescription, BackupDetails, BackupStatus, BatchExecuteStatementInput, BatchExecuteStatementOutput,
    BatchGetItemInput, BatchGetItemOutput, BatchWriteItemInput, BatchWriteItemOutput, BillingMode, Capacity,
    ConsumedCapacity, ContinuousBackupsDescription, CreateTableInput, DeleteItemInput, ExecuteStatementInput,
    ExecuteStatementOutput, ExecuteTransactionInput, ExecuteTransactionOutput, GetItemInput, GetItemOutput,
    GlobalSecondaryIndexUpdate, IndexDescription, IndexStatus, KeySchema, KeysAndAttributes, ListBackupsInput,
    ListBackupsOutput, ListTablesInput, ListTablesOutput, ListTagsOutput, OnDemandThroughput, Projection, PutItemInput,
    QueryInput, QueryOutput, RestoreTableFromBackupInput, RestoreTableToPointInTimeInput, ReturnConsumedCapacity,
    ReturnValues, ScanInput, TableDescription, TableStatus, TimeToLiveDescription, TimeToLiveStatus,
    TransactGetItemsInput, TransactGetItemsOutput, TransactWriteItem, TransactWriteItemsInput,
    TransactWriteItemsOutput, UpdateItemInput, UpdateTableInput, UpdateTimeToLiveInput, WriteItemOutput, WriteRequest,
};
use crate::value::{AttributeValue, BATCH_GET_PARTITION_LIMIT, Item, MAX_ITEM_SIZE, item_size};

tokio::task_local! {
    /// The deadline of the managed batch (`total_timeout` from its start, or the deadline of the
    /// call that runs it) whose request runs in this task: its requests, their retries and its
    /// rounds all end by it.
    static BATCH_DEADLINE: Option<(Instant, Limit)>;

    /// The deadline of the calls this task makes ([`with_deadline`]): their attempts, retries,
    /// waits for a connection slot and a managed batch's rounds all end by it, as by
    /// `total_timeout`, whichever comes first.
    static CALL_DEADLINE: Instant;

    /// Set for a call made while the client was open ([`admitted`]): `close()` refuses only the
    /// calls made after it, also when the runtime starts a call's task after the close.
    static ADMITTED: ();
}

/// Runs `call` (a call of a [`Client`] made while it was open) as admitted: a `close()` before
/// the runtime starts it does not refuse it, as it does not refuse calls in progress. The
/// requests of a managed batch it makes are admitted too.
pub async fn admitted<F: Future>(call: F) -> F::Output {
    ADMITTED.scope((), call).await
}

/// Whether the call this task runs was admitted ([`admitted`]).
fn is_admitted() -> bool {
    ADMITTED.try_with(|()| ()).is_ok()
}

/// Runs `call` (calls of a [`Client`]) with a deadline of its own: the calls end by `deadline`
/// as by `total_timeout` (their last attempt's timeout is cut to the time left, no retry or
/// round starts past it, and an error says so), whichever of the two comes first.
pub async fn with_deadline<F: Future>(deadline: Instant, call: F) -> F::Output {
    CALL_DEADLINE.scope(deadline, call).await
}

/// What set a call's deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
    /// The client's `total_timeout` (of the call, or of the managed batch it is a request of).
    TotalTimeout,
    /// The call's own deadline ([`with_deadline`]).
    Deadline,
}

impl Limit {
    /// The `reason` field of `request.gave_up` and `batch.incomplete`.
    fn reason(self) -> &'static str {
        match self {
            Self::TotalTimeout => "total_timeout",
            Self::Deadline => "deadline",
        }
    }

    /// The limit in messages: `total_timeout (2 seconds)` or `the call's deadline`.
    fn describe(self, config: &ClientConfig) -> String {
        match self {
            Self::TotalTimeout => format!("total_timeout ({} seconds)", config.retry.total_timeout.unwrap_or_default()),
            Self::Deadline => "the call's deadline".to_owned(),
        }
    }
}

/// Whether a request of a managed batch that failed with `error` ends the batch: an error that is
/// not retried, or a clock skew error, which the request's own call already retried once (the
/// host's clock is still off, and every other request would fail the same way).
fn ends_batch(error: &Error) -> bool {
    !error.is_retryable() || error.kind() == Some(ErrorKind::ClockSkew)
}

/// Whether `error` ends a call with `retry_timeouts` off: DynamoDB, or the source of the
/// credentials, did not answer.
fn is_unanswered(error: &Error) -> bool {
    matches!(error, Error::Transport { .. } | Error::Credentials { .. })
}

/// The tokens a retry after `error` takes from the retry budget. A conflict costs none: DynamoDB
/// answered, about items that others write too, which says nothing about the calls the budget is
/// shared with ([`crate::ServiceError::is_conflict`]). Nor does an attempt that got no credentials: it
/// sent nothing, and the load it waited for is shared, with a rest of its own. Nor the one retry with
/// credentials loaded anew, which every call in flight needs at the same time.
fn retry_cost_of(error: &Error) -> u32 {
    if error.is_conflict() || matches!(error, Error::Credentials { .. }) || error.renews_credentials() {
        0
    } else if error.backs_off_as_throttling() {
        THROTTLING_RETRY_COST
    } else {
        RETRY_COST
    }
}

/// The `reasons` field of a `request.throttled` event: DynamoDB's throttling reasons, with the
/// table or index each names (`TableWriteKeyRangeThroughputExceeded
/// arn:aws:dynamodb:...:table/users`), comma-separated; empty (no field) when DynamoDB gave none.
fn throttling_reasons_field(error: &Error) -> String {
    error.as_service().map_or_else(String::new, |service| {
        service
            .throttling_reasons
            .iter()
            .map(|reason| match &reason.resource {
                Some(resource) => format!("{} {resource}", reason.reason),
                None => reason.reason.clone(),
            })
            .collect::<Vec<_>>()
            .join(", ")
    })
}

/// The codes of a canceled transaction's operations that DynamoDB throttled, each once.
fn throttled_operations_field(error: &Error) -> String {
    let codes: BTreeSet<&str> = error
        .as_service()
        .into_iter()
        .flat_map(|service| &service.cancellation_reasons)
        .filter(|reason| reason.throttled())
        .map(|reason| reason.code.as_str())
        .collect();
    codes.into_iter().collect::<Vec<_>>().join(", ")
}

/// The message of `batch.incomplete`.
fn incomplete(count: usize, what: &str, rounds: u32, reason: &str) -> String {
    match reason {
        "total_timeout" => {
            format!("{count} {what} still unprocessed after {rounds} rounds: the next would start past total_timeout")
        }
        "deadline" => {
            format!(
                "{count} {what} still unprocessed after {rounds} rounds: the next would start past the call's deadline"
            )
        }
        "retry_budget" => format!(
            "{count} {what} still unprocessed after {rounds} rounds: the client's retry budget has no tokens left \
             to send a failed request again"
        ),
        "not_retried" => format!("{count} {what} of a request that failed are not sent again"),
        "retry_timeouts" => {
            format!("{count} {what} of a request that got no answer are not sent again (retry_timeouts)")
        }
        "stopped" => format!("{count} {what} were not sent: a request of the batch failed"),
        _ => format!("{count} {what} still unprocessed after {rounds} rounds"),
    }
}

/// What one call cost.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OperationStats {
    /// The operation.
    pub operation: Operation,
    /// Attempts sent (1 when the first attempt succeeded).
    pub attempts: u32,
    /// Attempts that were throttled.
    pub throttles: u32,
    /// Requests sent: 1 for a single call, however many attempts it took; managed batches send
    /// one per chunk and round of unprocessed items. Retries are `attempts - requests`.
    pub requests: u32,
    /// Wall-clock time, retries and backoff included.
    pub duration: Duration,
}

/// The result of an operation and what it cost.
#[derive(Debug)]
pub struct Call<T> {
    /// The result.
    pub result: Result<T>,
    /// Attempts, throttles and duration.
    pub stats: OperationStats,
}

/// Capacity reported by an output, for metrics.
trait ConsumedCapacityTotals {
    /// Read and write units. `writes` says how to count units reported without a read/write
    /// split: as writes or as reads (`None`: as the operation's kind, which PartiQL outputs do
    /// not know).
    fn capacity(&self, writes: Option<bool>) -> (f64, f64);
}

/// Read and write units of a list of reports. DynamoDB often fills only `capacity_units`: those
/// count as writes or reads as `writes` says; a reported split is taken as it is.
fn split<'a>(capacities: impl IntoIterator<Item = &'a ConsumedCapacity>, writes: bool) -> (f64, f64) {
    let (mut read, mut write) = (0.0, 0.0);
    for capacity in capacities {
        if capacity.read_capacity_units > 0.0 || capacity.write_capacity_units > 0.0 {
            read += capacity.read_capacity_units;
            write += capacity.write_capacity_units;
        } else if writes {
            write += capacity.capacity_units;
        } else {
            read += capacity.capacity_units;
        }
    }
    (read, write)
}

/// Implements [`ConsumedCapacityTotals`] for outputs of read (`read`) or write (`write`) operations.
macro_rules! capacity {
    ($($output:ty => $kind:ident),+ $(,)?) => {$(
        impl ConsumedCapacityTotals for $output {
            fn capacity(&self, writes: Option<bool>) -> (f64, f64) {
                split(self.consumed_capacity.iter(), writes.unwrap_or(capacity!(@writes $kind)))
            }
        }
    )+};
    (@writes read) => { false };
    (@writes write) => { true };
}

// PartiQL outputs are reads unless the statements write (`Safety::writes`).
capacity! {
    GetItemOutput => read,
    WriteItemOutput => write,
    QueryOutput => read,
    ExecuteStatementOutput => read,
    BatchGetItemOutput => read,
    BatchWriteItemOutput => write,
    TransactGetItemsOutput => read,
    TransactWriteItemsOutput => write,
    BatchExecuteStatementOutput => read,
    ExecuteTransactionOutput => read,
}

macro_rules! no_capacity {
    ($($output:ty),+ $(,)?) => {$(
        impl ConsumedCapacityTotals for $output {
            fn capacity(&self, _: Option<bool>) -> (f64, f64) {
                (0.0, 0.0)
            }
        }
    )+};
}

no_capacity!(
    TableDescription,
    ListTablesOutput,
    TimeToLiveDescription,
    (),
    ListTagsOutput,
    ContinuousBackupsDescription,
    BackupDetails,
    BackupDescription,
    ListBackupsOutput,
);

/// The result of [`Client::batch_write`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BatchWriteResult {
    /// Writes not made (normally empty): still unprocessed after `batch_max_rounds` rounds, those
    /// of a request that failed, and, after an error that ends the batch, those never sent.
    /// Batch writes are unconditional, so sending them again is safe.
    pub unprocessed: Vec<(String, WriteRequest)>,
    /// Consumed capacity, summed per table.
    pub consumed_capacity: Vec<ConsumedCapacity>,
    /// Why writes are left, when a request failed (see [`BatchGetResult::error`]).
    pub error: Option<Error>,
}

/// The result of [`Client::batch_get`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BatchGetResult {
    /// Items found, per table (in no particular order).
    pub items: BTreeMap<String, Vec<Item>>,
    /// Keys not read (normally empty): still unprocessed after `batch_max_rounds` rounds, those of
    /// a request that failed, and, after an error that ends the batch, those never sent.
    pub unprocessed: BTreeMap<String, KeysAndAttributes>,
    /// Consumed capacity, summed per table.
    pub consumed_capacity: Vec<ConsumedCapacity>,
    /// Why keys are left, when a request failed: an error that ends the batch (one not retried:
    /// validation, access denied, a missing table; or clock skew), which stopped it (requests in flight finished, no other was
    /// sent), else the last retryable error (throttling, 5xx, transport) of a request that failed
    /// after its attempts in the last round. `None` when DynamoDB returned the requests
    /// unprocessed.
    pub error: Option<Error>,
}

/// The core client. Cheap to clone; clones share the backend, events and metrics.
#[derive(Clone, Debug)]
pub struct Client {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    backend: Arc<dyn Backend>,
    memory: Option<MemoryBackend>,
    config: ClientConfig,
    events: Arc<EventBus>,
    metrics: Metrics,
    closed: AtomicBool,
    /// The retry budget (`retry.budget`), shared by every call of the client.
    budget: Option<RetryBudget>,
    /// Slots for requests in flight (`max_connections`); an attempt holds one while it runs.
    slots: Option<Arc<Semaphore>>,
}

/// What ended a wait for a slot of `max_connections` before one was free.
#[derive(Debug, Clone, Copy)]
enum NoSlot {
    /// The attempt's `timeout` passed.
    Timeout,
    /// The call's deadline (`total_timeout`, or its managed batch's) passed.
    Deadline,
}

/// How long an attempt may wait for a slot before `request.queued` reports the wait.
const QUEUED_AFTER: Duration = Duration::from_millis(100);

/// What one chunk of a managed batch did.
struct ChunkDone<T> {
    /// What remains unprocessed (and, for reads, the items found).
    left: T,
    /// Consumed capacity of the chunk's requests.
    consumed: Vec<ConsumedCapacity>,
    /// The error of the chunk's last request, when it failed: the requests it carried are part of
    /// `left`. After an error that ends the batch (not retried, or clock skew), the chunk stopped
    /// there.
    error: Option<Error>,
}

/// What one chunk of a managed batch did, with the chunk's stats.
type ChunkOutcome<T> = (ChunkDone<T>, OperationStats);

/// Keeps the error a managed batch reports: the first one that ends the batch ([`ends_batch`]),
/// else the last retryable one.
fn keep_error(kept: &mut Option<Error>, error: Option<Error>) {
    let Some(error) = error else { return };
    if kept.as_ref().is_none_or(|kept| !ends_batch(kept)) {
        *kept = Some(error);
    }
}

fn add_stats(stats: &mut OperationStats, chunk: &OperationStats) {
    stats.attempts += chunk.attempts;
    stats.throttles += chunk.throttles;
    stats.requests += chunk.requests;
}

/// The write requests of a `BatchWriteItem` request, as `(table, request)` pairs.
fn flatten_writes(request_items: BTreeMap<String, Vec<WriteRequest>>) -> Vec<(String, WriteRequest)> {
    request_items
        .into_iter()
        .flat_map(|(table, requests)| requests.into_iter().map(move |request| (table.clone(), request)))
        .collect()
}

/// Merges the unprocessed keys of a chunk of a managed `BatchGetItem` into `all`.
fn merge_keys(all: &mut BTreeMap<String, KeysAndAttributes>, keys: BTreeMap<String, KeysAndAttributes>) {
    for (table, keys) in keys {
        match all.entry(table) {
            Entry::Vacant(entry) => {
                entry.insert(keys);
            }
            Entry::Occupied(mut entry) => entry.get_mut().keys.extend(keys.keys),
        }
    }
}

/// How many keys a `BatchGetItem` request has.
fn count_keys(chunk: &BTreeMap<String, KeysAndAttributes>) -> usize {
    chunk.values().map(|keys| keys.keys.len()).sum()
}

/// Splits `BatchGetItem` keys into requests of at most `size` keys, in order, each table keeping
/// its read settings. Keys are moved, and only the settings are cloned for each chunk.
fn chunk_keys(
    request_items: BTreeMap<String, KeysAndAttributes>,
    size: usize,
) -> Vec<BTreeMap<String, KeysAndAttributes>> {
    let mut chunks: Vec<BTreeMap<String, KeysAndAttributes>> = Vec::new();
    let mut current: BTreeMap<String, KeysAndAttributes> = BTreeMap::new();
    let mut current_size = 0;
    for (table, request) in request_items {
        let KeysAndAttributes { keys, consistent_read, projection_expression, expression_attribute_names } = request;
        let mut keys = keys.into_iter().peekable();
        while keys.peek().is_some() {
            if current_size == size {
                chunks.push(std::mem::take(&mut current));
                current_size = 0;
            }
            let part: Vec<Item> = keys.by_ref().take(size - current_size).collect();
            current_size += part.len();
            current.insert(
                table.clone(),
                KeysAndAttributes {
                    keys: part,
                    consistent_read,
                    projection_expression: projection_expression.clone(),
                    expression_attribute_names: expression_attribute_names.clone(),
                },
            );
        }
    }
    if current_size > 0 {
        chunks.push(current);
    }
    chunks
}

/// Items found by a chunk of a managed `BatchGetItem`, and the keys still unprocessed.
type GotChunk = (BTreeMap<String, Vec<Item>>, BTreeMap<String, KeysAndAttributes>);

/// Generates a client request token (idempotent retries of transactions).
fn request_token() -> String {
    let hex = crate::backend::memory::random_hex(32);
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

fn merge_capacity(totals: &mut BTreeMap<String, ConsumedCapacity>, capacities: Vec<ConsumedCapacity>) {
    for capacity in capacities {
        let entry = totals.entry(capacity.table_name.clone()).or_insert_with(|| ConsumedCapacity {
            table_name: capacity.table_name.clone(),
            ..ConsumedCapacity::default()
        });
        entry.capacity_units += capacity.capacity_units;
        entry.read_capacity_units += capacity.read_capacity_units;
        entry.write_capacity_units += capacity.write_capacity_units;
        // What `INDEXES` adds: the table's own part and each index's.
        if let Some(table) = capacity.table {
            add_capacity(entry.table.get_or_insert_default(), &table);
        }
        for (name, index) in capacity.local_secondary_indexes {
            add_capacity(entry.local_secondary_indexes.entry(name).or_default(), &index);
        }
        for (name, index) in capacity.global_secondary_indexes {
            add_capacity(entry.global_secondary_indexes.entry(name).or_default(), &index);
        }
    }
}

fn add_capacity(total: &mut Capacity, capacity: &Capacity) {
    total.capacity_units += capacity.capacity_units;
    total.read_capacity_units += capacity.read_capacity_units;
    total.write_capacity_units += capacity.write_capacity_units;
}

/// Runs one backend method with the client's retry policy (and the [`Safety`] of a write).
macro_rules! call {
    ($self:ident, $operation:ident, $table:expr, $method:ident($($arg:ident),*)) => {
        call!($self, $operation, $table, $method($($arg),*); Safety::resendable())
    };
    ($self:ident, $operation:ident, $table:expr, $method:ident($($arg:ident),*); $safety:expr) => {{
        let backend = Arc::clone(&$self.inner.backend);
        $self
            .run(Operation::$operation, $table, $safety, move || {
                let backend = Arc::clone(&backend);
                $(let $arg = $arg.clone();)*
                async move { backend.$method($($arg),*).await }
            })
            .await
    }};
}

/// Why the answer to an attempt after one that may have been applied settles nothing.
enum Unsettled {
    /// A failed condition, which the earlier attempt may have caused; the item DynamoDB returned.
    Condition(Option<Item>),
    /// Old values, which may be the earlier attempt's own write.
    OldValues(Option<Item>),
    /// No old item, which the earlier attempt may have deleted.
    Deleted,
    /// No old values of an update that only removes, which the earlier attempt may have removed.
    Removed,
    /// No answer: the call gave up (the last attempt failed with a retryable error, which applies
    /// nothing but says nothing about the earlier attempt), or it got no response.
    NoAnswer(String),
}

/// Which old values of an item write the earlier attempt may have shaped.
#[derive(Clone, Copy, PartialEq)]
enum OldValues {
    /// None are returned, or new values only (the same after a second application).
    Trusted,
    /// Returned old values may be the earlier attempt's own write (`PutItem`, `UpdateItem`).
    Present,
    /// A missing old item may have been deleted by the earlier attempt (`DeleteItem`).
    Absent,
    /// Old values may be the earlier attempt's own write, and missing ones may have been removed
    /// by it (`UPDATED_OLD` of an update that only removes).
    PresentOrRemoved,
}

/// The old values an `UPDATED_OLD` request returns. An update with a `SET` or an `ADD` leaves a
/// value at the path it writes, so one that an earlier attempt applied has old values to return:
/// having none says that it was not applied. One that only removes (`REMOVE`, `DELETE`) says
/// nothing by having none.
fn updated_old(update: Option<&UpdateExpression>) -> OldValues {
    let only_removes = update.is_some_and(|update| update.set.is_empty() && update.add.is_empty());
    if only_removes { OldValues::PresentOrRemoved } else { OldValues::Present }
}

/// Says whether the answer to a later attempt settles nothing (see [`Unsettled`]).
type Settle<T> = fn(&Result<T>, OldValues) -> Option<Unsettled>;

/// What a call does after an attempt that may have been applied ([`Error::may_have_been_applied`]).
struct Safety<T> {
    /// Whether the request may be sent again: applying it twice in a row is applying it once.
    resend: bool,
    /// Whether the answer to a later attempt settles nothing.
    settle: Option<Settle<T>>,
    /// The old values the request returns.
    old_values: OldValues,
    /// Whether the request writes, for capacity reported without a read/write split (`None`:
    /// as the operation's kind; PartiQL statements say it).
    writes: Option<bool>,
    /// What sending the request again could do, when it is not sent again (`None`: apply a
    /// write twice).
    twice: Option<String>,
    /// A lookup that settles a call in progress: sent after `close()` too, which lets calls in
    /// progress finish.
    lookup: bool,
}

impl<T> Safety<T> {
    /// Reads, and writes that apply once even when sent twice and whose answers stay the same
    /// (batch writes, which have no conditions and return nothing of the items).
    fn resendable() -> Self {
        Self { resend: true, settle: None, old_values: OldValues::Trusted, writes: None, twice: None, lookup: false }
    }

    /// Transactions: their token makes a later attempt return the earlier one's result, so only
    /// the lack of an answer leaves the outcome unknown.
    fn transaction() -> Self {
        Self {
            resend: true,
            settle: Some(settle_write::<T>),
            old_values: OldValues::Trusted,
            writes: None,
            twice: None,
            lookup: false,
        }
    }

    /// A read that settles a call in progress ([`Safety::lookup`]).
    fn lookup() -> Self {
        Self { lookup: true, ..Self::resendable() }
    }

    /// Requests that create something new each time they are applied (`CreateBackup`, restores):
    /// never sent again after an attempt that may have been applied; `twice` says what sending it
    /// again could do, and how to find out what happened.
    fn once(twice: String) -> Self {
        Self { resend: false, twice: Some(twice), ..Self::transaction() }
    }
}

/// Whether a failure says nothing about an earlier attempt: no answer came (a timeout, a lost
/// connection, a 5xx, an answer that cannot be read), or DynamoDB refused this attempt only, for
/// what may have changed since the earlier one: throttling, conflicts, credentials (an expired
/// token), permissions, the clock, a table that is gone, a limit, a code dynamoxy does not know.
///
/// The refusals that do tell are those the earlier attempt would have met too, or that DynamoDB
/// gives only once it has looked for the earlier one: a request that is invalid as it is, a used
/// token with other parameters and a canceled transaction (its token would have returned the
/// earlier one's result), and a failed condition, which [`settle_item_write`] judges by itself.
fn answers_nothing(error: &Error) -> bool {
    match error {
        Error::Service(service) => {
            service.is_retryable()
                || !matches!(
                    service.kind,
                    ErrorKind::Validation
                        | ErrorKind::ConditionalCheckFailed
                        | ErrorKind::DuplicateItem
                        | ErrorKind::TransactionCanceled
                        | ErrorKind::IdempotentParameterMismatch
                )
        }
        Error::OutcomeUnknown { .. } | Error::Config(_) => false,
        Error::Validation(_) | Error::Transport { .. } | Error::Credentials { .. } | Error::Shutdown => true,
    }
}

/// Whether the answer to a write settles nothing ([`settle_item_write`] and [`settle_statement`]
/// look at the answers to item writes too).
fn settle_write<T>(result: &Result<T>, _: OldValues) -> Option<Unsettled> {
    match result {
        Err(error) if answers_nothing(error) => Some(Unsettled::NoAnswer(reason(error))),
        _ => None,
    }
}

/// Whether the answer to a single-item write settles nothing.
fn settle_item_write(result: &Result<WriteItemOutput>, old_values: OldValues) -> Option<Unsettled> {
    match result {
        Err(error) if error.kind() == Some(ErrorKind::ConditionalCheckFailed) => {
            Some(Unsettled::Condition(error.as_service().and_then(|service| service.item.clone())))
        }
        Ok(output)
            if matches!(old_values, OldValues::Present | OldValues::PresentOrRemoved)
                && output.attributes.is_some() =>
        {
            Some(Unsettled::OldValues(output.attributes.clone()))
        }
        Ok(_) if old_values == OldValues::PresentOrRemoved => Some(Unsettled::Removed),
        Ok(output) if old_values == OldValues::Absent && output.attributes.is_none() => Some(Unsettled::Deleted),
        _ => settle_write(result, old_values),
    }
}

/// Whether the answer to an update settles nothing: also a `ValidationException`, which may be
/// about the item (a path that another writer removed, an operand of another type) and not the
/// request, so the earlier attempt may have been applied.
fn settle_item_update(result: &Result<WriteItemOutput>, old_values: OldValues) -> Option<Unsettled> {
    match result {
        Err(error) if error.kind() == Some(ErrorKind::Validation) => Some(Unsettled::NoAnswer(reason(error))),
        _ => settle_item_write(result, old_values),
    }
}

/// Whether the answer to a PartiQL write settles nothing.
fn settle_statement(result: &Result<ExecuteStatementOutput>, old_values: OldValues) -> Option<Unsettled> {
    match result {
        Err(error) if matches!(error.kind(), Some(ErrorKind::ConditionalCheckFailed | ErrorKind::DuplicateItem)) => {
            Some(Unsettled::Condition(error.as_service().and_then(|service| service.item.clone())))
        }
        // As for an update (`settle_item_update`).
        Err(error) if error.kind() == Some(ErrorKind::Validation) => Some(Unsettled::NoAnswer(reason(error))),
        Ok(output)
            if matches!(old_values, OldValues::Present | OldValues::PresentOrRemoved) && !output.items.is_empty() =>
        {
            Some(Unsettled::OldValues(output.items.first().cloned()))
        }
        Ok(_) if old_values == OldValues::PresentOrRemoved => Some(Unsettled::Removed),
        Ok(output) if old_values == OldValues::Absent && output.items.is_empty() => Some(Unsettled::Deleted),
        _ => settle_write(result, old_values),
    }
}

/// The [`Safety`] of a single-item write.
fn item_write(resend: bool, old_values: OldValues) -> Safety<WriteItemOutput> {
    Safety { resend, settle: Some(settle_item_write), old_values, writes: None, twice: None, lookup: false }
}

/// The version that a call's `attempt` stores (0: `version`), when it ends in two hex digits: the attempt
/// is added to them, so that whoever knows the first one recognizes the others by the digits before.
fn renewed_version(version: &str, attempt: u8) -> Option<String> {
    let (same, last) = version.split_at_checked(version.len().checked_sub(2)?)?;
    let last = u8::from_str_radix(last, 16).ok()?;
    Some(format!("{same}{:02x}", last.wrapping_add(attempt)))
}

/// Whether an update changes nothing: it has no actions, and its condition requires the item (an
/// `UpdateItem` without actions creates a missing one). Its outcome is never unknown, like a read's.
fn writes_nothing(input: &UpdateItemInput) -> bool {
    fn requires_item(condition: &Condition, key: &Item) -> bool {
        match condition {
            Condition::AttributeExists(path) => {
                matches!(path.0.as_slice(), [PathElement::Name(name)] if key.contains_key(name))
            }
            Condition::And(left, right) => requires_item(left, key) || requires_item(right, key),
            _ => false,
        }
    }
    let (None, Some(text)) = (&input.update_expression, &input.condition_expression) else { return false };
    let mut placeholders = Placeholders::new(&input.expression_attribute_names, &input.expression_attribute_values);
    parse_condition(ExpressionKind::Condition, text, &mut placeholders)
        .is_ok_and(|condition| requires_item(&condition, &input.key))
}

/// What a failed attempt says, for messages.
fn reason(error: &Error) -> String {
    match error {
        Error::Transport { message, .. } => message.clone(),
        Error::Service(service) => format!("{}: {}", service.code, service.message),
        other => other.to_string(),
    }
}

/// DynamoDB's refusal of a control-plane request after an attempt that may have been applied:
/// an answer the earlier attempt may have caused (retryable failures and clock skew are none).
fn refusal<T>(result: &Result<T>) -> Option<&ServiceError> {
    match result {
        Err(error) if !error.is_retryable() && error.kind() != Some(ErrorKind::ClockSkew) => error.as_service(),
        _ => None,
    }
}

/// Whether a control-plane call ended without an answer about an attempt that may have been
/// applied: the last attempt may have been applied itself, or later ones failed with errors that
/// say nothing about it.
fn no_answer<T>(result: &Result<T>) -> bool {
    matches!(result, Err(error) if answers_nothing(error))
}

/// The outcome of a control-plane request that could not be settled by looking at the resource.
fn unsettled<T>(operation: Operation, earlier: &str, result: &Result<T>, lookup: &str, failed: &Error) -> Error {
    let ended = match result {
        Err(error) if refusal(result).is_some() => format!("a later attempt was refused ({})", reason(error)),
        Err(error) => format!("no later attempt answered whether it was ({})", reason(error)),
        Ok(_) => "the next attempt succeeded".to_owned(),
    };
    Error::OutcomeUnknown {
        operation: operation.as_str(),
        message: format!(
            "the outcome is unknown: an attempt may have been applied ({earlier}), {ended}, and {lookup} to find out \
             failed ({})",
            reason(failed)
        ),
        item: None,
    }
}

fn same_projection(requested: &Projection, described: &Projection) -> bool {
    fn attributes(projection: &Projection) -> BTreeSet<&str> {
        projection.non_key_attributes.iter().map(String::as_str).collect()
    }
    requested.projection_type == described.projection_type && attributes(requested) == attributes(described)
}

/// Whether `description` is the table that `input` creates: its key, key types and indexes.
fn creates(input: &CreateTableInput, description: &TableDescription) -> bool {
    let same_indexes = |requested: Vec<(&String, &KeySchema, &Projection)>, described: &[IndexDescription]| {
        requested.len() == described.len()
            && requested.iter().all(|(name, key, projection)| {
                described.iter().any(|index| {
                    index.index_name == **name
                        && index.key_schema == **key
                        && same_projection(projection, &index.projection)
                })
            })
    };
    input.key_schema == description.key_schema
        && input
            .attribute_definitions
            .iter()
            .all(|definition| description.attribute_type(&definition.name) == Some(definition.attribute_type))
        && same_indexes(
            input
                .global_secondary_indexes
                .iter()
                .map(|index| (&index.index_name, &index.key_schema, &index.projection))
                .collect(),
            &description.global_secondary_indexes,
        )
        && same_indexes(
            input
                .local_secondary_indexes
                .iter()
                .map(|index| (&index.index_name, &index.key_schema, &index.projection))
                .collect(),
            &description.local_secondary_indexes,
        )
}

/// Whether the on-demand limits a description shows are the requested ones. A request may set one
/// of the two, and removes one with -1, which a description may leave out.
fn shows_limits(requested: Option<OnDemandThroughput>, described: Option<OnDemandThroughput>) -> bool {
    let Some(requested) = requested else { return true };
    let shows =
        |requested: Option<i64>, described: Option<i64>| requested.is_none_or(|limit| described.unwrap_or(-1) == limit);
    shows(requested.max_read_request_units, described.and_then(|limits| limits.max_read_request_units))
        && shows(requested.max_write_request_units, described.and_then(|limits| limits.max_write_request_units))
}

/// Whether `description` shows every change of `input` (encryption, which descriptions do not
/// show as requested, never does).
fn updated(input: &UpdateTableInput, description: &TableDescription) -> bool {
    let index = |name: &str| description.global_secondary_indexes.iter().find(|index| index.index_name == name);
    input.billing_mode.is_none_or(|mode| description.billing_mode == mode)
        && input.provisioned_throughput.is_none_or(|throughput| description.provisioned_throughput == Some(throughput))
        && shows_limits(input.on_demand_throughput, description.on_demand_throughput)
        && input.global_secondary_index_updates.iter().all(|update| match update {
            GlobalSecondaryIndexUpdate::Create(global) => index(&global.index_name).is_some_and(|index| {
                index.key_schema == global.key_schema && same_projection(&global.projection, &index.projection)
            }),
            GlobalSecondaryIndexUpdate::Update { index_name, provisioned_throughput, on_demand_throughput } => {
                index(index_name).is_some_and(|index| {
                    provisioned_throughput.is_none_or(|throughput| index.provisioned_throughput == Some(throughput))
                        && shows_limits(*on_demand_throughput, index.on_demand_throughput)
                })
            }
            GlobalSecondaryIndexUpdate::Delete { index_name } => {
                index(index_name).is_none_or(|index| index.index_status == Some(IndexStatus::Deleting))
            }
        })
        && input.stream_specification.is_none_or(|stream| {
            let current = description.stream_specification.filter(|current| current.enabled);
            match current {
                Some(current) => stream.enabled && stream.view_type.is_none_or(|view| current.view_type == Some(view)),
                None => !stream.enabled,
            }
        })
        && input.sse_specification.is_none()
        && input.table_class.is_none_or(|class| description.table_class == Some(class))
        && input
            .deletion_protection_enabled
            .is_none_or(|protection| description.deletion_protection_enabled == protection)
}

/// Whether DynamoDB is still applying a change to the table or one of its global indexes.
fn changing(description: &TableDescription) -> bool {
    description.table_status != TableStatus::Active
        || description
            .global_secondary_indexes
            .iter()
            .any(|index| index.index_status.is_some_and(|status| status != IndexStatus::Active) || index.backfilling)
}

/// The [`Safety`] of a restore into `target`.
fn restore_safety(target: &str) -> Safety<TableDescription> {
    Safety::once(format!(
        "sending it again would fail on the table it may have created: describe table {target} to see whether the \
         restore started"
    ))
}

/// What a `DeleteTable` that an earlier attempt applied returns: the table's name and `DELETING`
/// (the table is gone, and so is its description).
fn deleted(table_name: &str) -> TableDescription {
    TableDescription {
        table_name: table_name.to_owned(),
        table_arn: None,
        table_id: None,
        table_status: TableStatus::Deleting,
        creation_date_time: None,
        key_schema: KeySchema { partition_key: String::new(), sort_key: None },
        attribute_definitions: Vec::new(),
        item_count: 0,
        table_size_bytes: 0,
        billing_mode: BillingMode::PayPerRequest,
        provisioned_throughput: None,
        on_demand_throughput: None,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        stream_specification: None,
        latest_stream_arn: None,
        latest_stream_label: None,
        sse_description: None,
        table_class: None,
        deletion_protection_enabled: false,
    }
}

impl Client {
    /// Creates a client on top of `backend` (validating `config` first).
    pub fn with_backend(backend: Arc<dyn Backend>, config: ClientConfig) -> Result<Self> {
        let events = Arc::new(EventBus::new(config.event_capacity));
        Self::build(backend, None, config, events)
    }

    fn build(
        backend: Arc<dyn Backend>,
        memory: Option<MemoryBackend>,
        config: ClientConfig,
        events: Arc<EventBus>,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(Inner {
                backend,
                memory,
                events,
                metrics: Metrics::default(),
                closed: AtomicBool::new(false),
                budget: config.retry.budget.map(RetryBudget::new),
                slots: config.max_connections.map(|slots| Arc::new(Semaphore::new(slots.min(Semaphore::MAX_PERMITS)))),
                config,
            }),
        })
    }

    /// A client backed by an in-memory DynamoDB (`memory`, or a new one).
    pub fn memory(config: ClientConfig, memory: Option<MemoryBackend>) -> Result<Self> {
        let memory = memory.unwrap_or_default();
        let events = Arc::new(EventBus::new(config.event_capacity));
        Self::build(Arc::new(memory.clone()), Some(memory), config, events)
    }

    /// Connects to DynamoDB (or `endpoint_url`) through the AWS SDK.
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        config.validate()?;
        // The backend's own: it renews credentials in no call that could report it.
        let events = Arc::new(EventBus::new(config.event_capacity));
        let backend = AwsBackend::connect(&config, Arc::clone(&events)).await?;
        Self::build(Arc::new(backend), None, config, events)
    }

    /// `"memory"` or `"aws"`.
    pub fn backend_name(&self) -> &'static str {
        self.inner.backend.name()
    }

    /// The event bus (drained by the Python layer).
    pub fn events(&self) -> &EventBus {
        &self.inner.events
    }

    /// The metrics.
    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    /// The in-memory backend, for test helpers (`None` for AWS).
    pub fn memory_backend(&self) -> Option<&MemoryBackend> {
        self.inner.memory.as_ref()
    }

    /// The configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    /// Refuses new calls from now on (calls in progress finish, retries included).
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    /// The client's retry budget (`None` when `retry.budget` is `None`).
    pub fn retry_budget(&self) -> Option<&RetryBudget> {
        self.inner.budget.as_ref()
    }

    /// Whether [`Self::close`] was called.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    fn emit(&self, kind: EventKind, build: impl FnOnce() -> Event) {
        self.inner.events.emit(kind, build);
    }

    /// The deadline of a call that started at `started`, and what set it: its `total_timeout`,
    /// the deadline of the managed batch it is a request of ([`BATCH_DEADLINE`]) or its own
    /// ([`CALL_DEADLINE`]), whichever comes first.
    fn deadline(&self, started: Instant) -> Option<(Instant, Limit)> {
        let own = self
            .inner
            .config
            .retry
            .total_timeout()
            .and_then(|limit| started.checked_add(limit))
            .map(|deadline| (deadline, Limit::TotalTimeout));
        let batch = BATCH_DEADLINE.try_with(|deadline| *deadline).ok().flatten();
        let call = CALL_DEADLINE.try_with(|deadline| (*deadline, Limit::Deadline)).ok();
        [own, batch, call].into_iter().flatten().min_by_key(|(deadline, _)| *deadline)
    }

    /// Waits for a slot of `max_connections` (none to wait for without a limit), for at most the
    /// attempt's `timeout` and until `deadline`; `Err` says which ended the wait first. A wait of
    /// [`QUEUED_AFTER`] or longer, and any that ends without a slot, emits `request.queued`.
    async fn slot(
        &self,
        deadline: Option<Instant>,
        operation: Operation,
        table: &str,
    ) -> std::result::Result<Option<OwnedSemaphorePermit>, NoSlot> {
        let Some(slots) = &self.inner.slots else { return Ok(None) };
        if let Ok(permit) = Arc::clone(slots).try_acquire_owned() {
            return Ok(Some(permit));
        }
        let started = Instant::now();
        // A saturated client (every slot held by attempts that hang) must not hold a call
        // forever: the wait ends after the attempt's own `timeout`, or at the deadline.
        let limit = started.checked_add(self.inner.config.timeout());
        let end = match (deadline, limit) {
            (Some(deadline), Some(limit)) if limit < deadline => Some((limit, NoSlot::Timeout)),
            (Some(deadline), _) => Some((deadline, NoSlot::Deadline)),
            (None, limit) => limit.map(|limit| (limit, NoSlot::Timeout)),
        };
        let acquire = Arc::clone(slots).acquire_owned();
        let slot = match end {
            Some((end, ended)) => tokio::time::timeout_at(end, acquire).await.map_err(|_| ended),
            None => Ok(acquire.await),
        };
        // The semaphore is never closed.
        let slot = slot.and_then(|permit| permit.map_err(|_| NoSlot::Timeout));
        // `timeout_at` returns a permit that was ready even when the task ran again past the
        // deadline: no attempt starts then.
        let slot = match slot {
            Ok(_) if deadline.is_some_and(|deadline| Instant::now() >= deadline) => Err(NoSlot::Deadline),
            slot => slot,
        };
        let waited = started.elapsed();
        if waited >= QUEUED_AFTER || slot.is_err() {
            self.emit(EventKind::RequestQueued, || {
                Event::new(
                    EventKind::RequestQueued,
                    format!(
                        "{} waited {:.0} ms for one of the client's max_connections slots{}",
                        operation.as_str(),
                        waited.as_secs_f64() * 1000.0,
                        if slot.is_err() { " and got none" } else { "" }
                    ),
                )
                .field("operation", operation.as_str())
                .field("table", table)
                .field("wait_ms", waited.as_millis())
            });
        }
        slot.map(Some)
    }

    /// Emits `request.gave_up` for a call that ends before its first attempt, and returns its error.
    fn never_sent(&self, operation: Operation, table: &str, message: String, reason: &'static str) -> Error {
        let error = Error::Transport {
            operation: operation.as_str(),
            message: format!("not sent: {message}"),
            retryable: true,
            sent: false,
        };
        // A managed batch tells of the requests its deadline kept back with `batch.incomplete`.
        if BATCH_DEADLINE.try_with(Option::is_some).unwrap_or(false) && reason != "max_connections" {
            return error;
        }
        self.emit(EventKind::RequestGaveUp, || {
            Event::new(EventKind::RequestGaveUp, error.to_string())
                .field("operation", operation.as_str())
                .field("table", table)
                .field("attempts", 0)
                .field("reason", reason)
        });
        error
    }

    /// Emits `request.gave_up` for a call that its deadline (`limit`) ended after `attempts`
    /// attempts.
    fn gave_up_at_deadline(&self, operation: Operation, table: &str, attempts: u32, error: &Error, limit: Limit) {
        self.emit(EventKind::RequestGaveUp, || {
            Event::new(
                EventKind::RequestGaveUp,
                format!(
                    "{} failed after {attempts} attempts, the next would start past {}: {error}",
                    operation.as_str(),
                    limit.describe(&self.inner.config)
                ),
            )
            .field("operation", operation.as_str())
            .field("table", table)
            .field("attempts", attempts)
            .field("reason", limit.reason())
        });
    }

    /// Runs `attempt` with retries, timeouts, events and metrics; `safety` says what to do after
    /// an attempt that may have been applied.
    async fn run<T, F, Fut>(&self, operation: Operation, table: Option<&str>, safety: Safety<T>, attempt: F) -> Call<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
        T: ConsumedCapacityTotals,
    {
        self.run_settled(operation, table, safety, attempt, |result, _| std::future::ready(result)).await
    }

    /// [`Self::run`], and after an attempt that may have been applied, `settle` gets the call's
    /// result and what that attempt failed with, and returns the result to report: control-plane
    /// operations look at the table to tell an answer their own earlier attempt caused (a table
    /// that already exists) from a real refusal.
    async fn run_settled<T, F, Fut, S, SFut>(
        &self,
        operation: Operation,
        table: Option<&str>,
        safety: Safety<T>,
        mut attempt: F,
        settle: S,
    ) -> Call<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
        S: FnOnce(Result<T>, String) -> SFut,
        SFut: Future<Output = Result<T>>,
        T: ConsumedCapacityTotals,
    {
        let started = Instant::now();
        let _in_flight = self.inner.metrics.start();
        let config = &self.inner.config;
        let table = table.unwrap_or("");
        let mut attempts = 0;
        let mut throttles = 0;
        // What the last attempt that may have been applied failed with, and whether it was the
        // last attempt of the call.
        let mut uncertain: Option<(String, u32)> = None;
        let (deadline, limit) = match self.deadline(started) {
            Some((deadline, limit)) => (Some(deadline), limit),
            None => (None, Limit::TotalTimeout),
        };
        // Tokens the last retry that took any took from the budget (0: none did).
        let mut retry_cost = 0;
        // The tokens of a retry not sent yet, given back if the call ends (or is dropped) first.
        let mut unsent: Option<crate::retry::Refund<'_>> = None;
        // The error of the attempt before the backoff that just ended.
        let mut previous: Option<Error> = None;
        // Whether an attempt was retried after a clock skew error (only one is).
        let mut skew_retried = false;
        // Whether an attempt was retried with credentials loaded anew (only one is).
        let mut credentials_renewed = false;
        let mut refused = None;
        let result = loop {
            // Calls in progress finish their retries after `close()`; new calls are refused.
            if attempts == 0 && !safety.lookup && self.is_closed() && !is_admitted() {
                break Err(Error::Shutdown);
            }
            // The time left before the deadline caps the attempt's timeout. None is left before
            // a managed batch's later requests, which are not sent, and after a backoff that
            // ended late (a loaded machine): the call ends with the last attempt's error.
            let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            let last = previous.take();
            if left == Some(Duration::ZERO) {
                if let Some(error) = last {
                    self.gave_up_at_deadline(operation, table, attempts, &error, limit);
                    break Err(error);
                }
                let message = format!("{} passed", limit.describe(config));
                break Err(self.never_sent(operation, table, message, limit.reason()));
            }
            // A slot for the attempt, before its timer starts; waiting for one counts in the
            // call's duration and ends at the deadline like a backoff.
            let slot = match self.slot(deadline, operation, table).await {
                Ok(slot) => {
                    if let Some(retry) = unsent.take() {
                        retry.keep();
                    }
                    slot
                }
                Err(NoSlot::Timeout) => {
                    let max_connections = config.max_connections.unwrap_or_default();
                    if let Some(error) = last {
                        self.emit(EventKind::RequestGaveUp, || {
                            Event::new(
                                EventKind::RequestGaveUp,
                                format!(
                                    "{} failed after {attempts} attempts, no slot of the client's max_connections \
                                     ({max_connections}) was free within timeout for the next: {error}",
                                    operation.as_str()
                                ),
                            )
                            .field("operation", operation.as_str())
                            .field("table", table)
                            .field("attempts", attempts)
                            .field("reason", "max_connections")
                        });
                        break Err(error);
                    }
                    break Err(self.never_sent(
                        operation,
                        table,
                        format!(
                            "none of the client's max_connections slots ({max_connections}) was free within \
                             timeout ({} seconds): every slot is held by a request in flight",
                            config.timeout
                        ),
                        "max_connections",
                    ));
                }
                Err(NoSlot::Deadline) => {
                    if let Some(error) = last {
                        self.gave_up_at_deadline(operation, table, attempts, &error, limit);
                        break Err(error);
                    }
                    break Err(self.never_sent(
                        operation,
                        table,
                        format!(
                            "{} passed while waiting for one of the client's max_connections slots",
                            limit.describe(config)
                        ),
                        limit.reason(),
                    ));
                }
            };
            let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            let timeout = left.map_or(config.timeout(), |left| left.min(config.timeout()));
            attempts += 1;
            let progress = Attempt::after(refused);
            let result = tokio::time::timeout(timeout, progress.run(attempt())).await;
            drop(slot);
            let result = match result {
                Ok(result) => result.map_err(|error| error.with_operation(operation.as_str())),
                Err(_) => {
                    let within = if timeout < config.timeout() {
                        let left = timeout.as_secs_f64();
                        format!("within the {left:.3} seconds left of {}", limit.describe(config))
                    } else {
                        format!("within {} seconds (timeout)", config.timeout)
                    };
                    let sent = progress.may_have_sent();
                    match progress.awaited_credentials() {
                        Some(source) => {
                            let before = if refused.is_some() {
                                "DynamoDB refused the ones before"
                            } else {
                                "nothing was sent to DynamoDB"
                            };
                            let message = format!("they did not arrive {within}: {source} ({before})");
                            Err(Error::Credentials { message, retryable: true })
                        }
                        None => {
                            let what = if sent { "no response" } else { "not sent: no connection" };
                            let message = format!("{what} {within}");
                            Err(Error::Transport { operation: operation.as_str(), message, retryable: true, sent })
                        }
                    }
                }
            };
            let error = match result {
                Ok(output) => break Ok(output),
                Err(error) => error,
            };
            if error.throttled() {
                throttles += 1;
                self.emit(EventKind::RequestThrottled, || {
                    let event =
                        Event::new(EventKind::RequestThrottled, format!("{} was throttled", operation.as_str()))
                            .field("operation", operation.as_str())
                            .field("table", table)
                            .field("code", error.as_service().map_or("", |service| service.code.as_str()))
                            .field("attempt", attempts);
                    let mut reasons = throttling_reasons_field(&error);
                    if reasons.is_empty() {
                        reasons = throttled_operations_field(&error);
                    }
                    if reasons.is_empty() { event } else { event.field("reasons", reasons) }
                });
            }
            // The SDK corrected its clock from the response: one retry, at once, fixes a clock
            // skew error. Another one means the clock is still off.
            let skewed = error.kind() == Some(ErrorKind::ClockSkew);
            if skewed && std::mem::replace(&mut skew_retried, true) {
                break Err(error.with_skew_persisting());
            }
            // The same for refused credentials, which the next attempt loads again.
            let renews = error.renews_credentials();
            if renews && std::mem::replace(&mut credentials_renewed, true) {
                break Err(error.with_credentials_refused_again());
            }
            if renews {
                refused = progress.credentials();
            }
            // Also on the last attempt: one that may have been applied leaves the outcome unknown
            // whether or not attempts are left.
            if error.may_have_been_applied() {
                if !safety.resend {
                    break Err(Error::OutcomeUnknown {
                        operation: operation.as_str(),
                        message: format!(
                            "the outcome is unknown: the attempt may have been applied ({}), and {}",
                            reason(&error),
                            safety.twice.as_deref().unwrap_or("sending the write again could apply it twice"),
                        ),
                        item: None,
                    });
                }
                uncertain = Some((reason(&error), attempts));
            }
            // After the lines above: an answer that makes no sense is not worth a retry, but the
            // write it answers may have been applied.
            if !error.is_retryable() {
                break Err(error);
            }
            // `retry_timeouts=False`: the caller decides. A write that may have been applied is
            // settled below like one out of attempts, so it does not leave as a retryable error.
            if is_unanswered(&error) && !config.retry.retry_timeouts {
                break Err(error);
            }
            if attempts >= config.retry.max_attempts {
                self.emit(EventKind::RequestGaveUp, || {
                    Event::new(
                        EventKind::RequestGaveUp,
                        format!("{} failed after {attempts} attempts: {error}", operation.as_str()),
                    )
                    .field("operation", operation.as_str())
                    .field("table", table)
                    .field("attempts", attempts)
                    .field("reason", "max_attempts")
                });
                break Err(error);
            }
            let delay = if skewed || renews {
                Duration::ZERO
            } else if error.backs_off_as_throttling() {
                throttle_backoff(&config.retry, attempts)
            } else {
                backoff(&config.retry, attempts)
            };
            // No retry that would start past the deadline: the call ends with this attempt's error.
            if let Some(deadline) = deadline
                && Instant::now().checked_add(delay).is_none_or(|start| start >= deadline)
            {
                self.gave_up_at_deadline(operation, table, attempts, &error, limit);
                break Err(error);
            }
            // Nor one the retry budget has no tokens left for: the dependency is failing for
            // other calls too (some retries need none: `retry_cost_of`).
            let cost = retry_cost_of(&error);
            if let Some(budget) = &self.inner.budget
                && !budget.take(cost)
            {
                self.emit(EventKind::RequestGaveUp, || {
                    Event::new(
                        EventKind::RequestGaveUp,
                        format!(
                            "{} failed after {attempts} attempts, the client's retry budget is spent: {error}",
                            operation.as_str()
                        ),
                    )
                    .field("operation", operation.as_str())
                    .field("table", table)
                    .field("attempts", attempts)
                    .field("reason", "retry_budget")
                });
                break Err(error);
            }
            if cost > 0 {
                retry_cost = cost;
            }
            self.emit(EventKind::RequestRetry, || {
                Event::new(EventKind::RequestRetry, format!("retrying {} after: {error}", operation.as_str()))
                    .field("operation", operation.as_str())
                    .field("table", table)
                    .field("attempt", attempts)
                    .field("delay_ms", delay.as_millis())
            });
            // A call cancelled in its backoff, or in the wait for a slot that follows, never sends
            // the retry: it gives the tokens back.
            unsent = Some(crate::retry::Refund::new(self.inner.budget.as_ref(), cost));
            tokio::time::sleep(delay).await;
            previous = Some(error);
        };
        // A success gives the budget one token, or the tokens of its last retry that took any.
        if let (Some(budget), Ok(_)) = (&self.inner.budget, &result) {
            budget.refill(retry_cost.max(1));
        }
        let result = match &uncertain {
            Some((earlier, _)) => settle(result, earlier.clone()).await,
            None => result,
        };
        let writes = safety.writes;
        let unsettled = match (&uncertain, safety.settle) {
            (Some(_), Some(settle)) => settle(&result, safety.old_values),
            _ => None,
        };
        let result = match (unsettled, uncertain) {
            (Some(unsettled), Some((earlier, attempt))) => {
                let (message, item) = match unsettled {
                    Unsettled::Condition(item) => (
                        format!(
                            "the outcome is unknown: an attempt may have been applied ({earlier}), and the next \
                             attempt's condition may have failed because of it"
                        ),
                        item,
                    ),
                    Unsettled::OldValues(item) => (
                        format!(
                            "the outcome is unknown: an attempt may have been applied ({earlier}), so the old \
                             values the next attempt returned may be its own"
                        ),
                        item,
                    ),
                    Unsettled::Deleted => (
                        format!(
                            "the outcome is unknown: an attempt may have deleted the item ({earlier}), so what it \
                             held is not known"
                        ),
                        None,
                    ),
                    Unsettled::Removed => (
                        format!(
                            "the outcome is unknown: an attempt may have been applied ({earlier}), so what the \
                             attributes it removed held is not known"
                        ),
                        None,
                    ),
                    Unsettled::NoAnswer(_) if attempt == attempts => {
                        (format!("the outcome is unknown: the last attempt may have been applied ({earlier})"), None)
                    }
                    Unsettled::NoAnswer(last) => (
                        format!(
                            "the outcome is unknown: an attempt may have been applied ({earlier}), and no later \
                             attempt answered whether it was ({last})"
                        ),
                        None,
                    ),
                };
                Err(Error::OutcomeUnknown { operation: operation.as_str(), message, item })
            }
            _ => result,
        };
        if let Err(Error::OutcomeUnknown { message, .. }) = &result {
            self.emit(EventKind::RequestOutcomeUnknown, || {
                Event::new(EventKind::RequestOutcomeUnknown, format!("{}: {message}", operation.as_str()))
                    .field("operation", operation.as_str())
                    .field("table", table)
                    .field("attempts", attempts)
            });
        }
        let duration = started.elapsed();
        let metrics = &self.inner.metrics;
        metrics.record(operation, duration, attempts, throttles, result.is_err());
        if let Ok(output) = &result {
            let (read, write) = output.capacity(writes);
            if read > 0.0 || write > 0.0 {
                metrics.record_capacity(operation, read, write);
            }
        }
        if config.slow_operation_threshold > 0.0 && duration.as_secs_f64() > config.slow_operation_threshold {
            self.emit(EventKind::RequestSlow, || {
                Event::new(
                    EventKind::RequestSlow,
                    format!("{} took {:.0} ms", operation.as_str(), duration.as_secs_f64() * 1000.0),
                )
                .field("operation", operation.as_str())
                .field("table", table)
                .field("duration_ms", duration.as_millis())
                .field("attempts", attempts)
            });
        }
        // One request, however many attempts it took (managed batches add up their requests).
        Call { result, stats: OperationStats { operation, attempts, throttles, requests: 1, duration } }
    }

    /// `GetItem`.
    pub async fn get_item(&self, input: GetItemInput) -> Call<GetItemOutput> {
        let table = input.table_name.clone();
        call!(self, GetItem, Some(&table), get_item(input))
    }

    /// `PutItem`.
    pub async fn put_item(&self, input: PutItemInput) -> Call<WriteItemOutput> {
        let table = input.table_name.clone();
        let old_values =
            if input.return_values == ReturnValues::AllOld { OldValues::Present } else { OldValues::Trusted };
        call!(self, PutItem, Some(&table), put_item(input); item_write(true, old_values))
    }

    /// `UpdateItem`. After an attempt that may have been applied, it is sent again only when it
    /// is idempotent ([`is_idempotent`]).
    pub async fn update_item(&self, input: UpdateItemInput) -> Call<WriteItemOutput> {
        self.update_item_versioned(input, None).await
    }

    /// `UpdateItem` that stores a `version`: a random token in hex digits. Each attempt stores
    /// another one, in every string value that holds it.
    ///
    /// An attempt that was applied may be followed by other writers' before the next one is, which
    /// would put its version back on an item that holds more by now: whoever read the item in
    /// between would pass a version check on it, and replace what the others wrote.
    pub async fn update_item_versioned(&self, input: UpdateItemInput, version: Option<&str>) -> Call<WriteItemOutput> {
        let table = input.table_name.clone();
        if writes_nothing(&input) {
            return call!(self, UpdateItem, Some(&table), update_item(input); Safety::resendable());
        }
        let update = input.update_expression.as_deref().map(|text| {
            let mut placeholders =
                Placeholders::new(&input.expression_attribute_names, &input.expression_attribute_values);
            parse_update(text, &mut placeholders)
        });
        let resend = update.as_ref().is_none_or(|update| update.as_ref().is_ok_and(is_idempotent));
        let old_values = match input.return_values {
            ReturnValues::AllOld => OldValues::Present,
            ReturnValues::UpdatedOld => updated_old(update.as_ref().and_then(|update| update.as_ref().ok())),
            _ => OldValues::Trusted,
        };
        let safety = Safety { settle: Some(settle_item_update), ..item_write(resend, old_values) };
        let backend = Arc::clone(&self.inner.backend);
        let mut attempt = 0;
        self.run(Operation::UpdateItem, Some(&table), safety, move || {
            let backend = Arc::clone(&backend);
            let mut input = input.clone();
            if let Some(version) = version.filter(|_| attempt > 0)
                && let Some(renewed) = renewed_version(version, attempt)
            {
                for value in input.expression_attribute_values.values_mut() {
                    if let AttributeValue::S(text) = value
                        && text.contains(version)
                    {
                        *text = text.replace(version, &renewed);
                    }
                }
            }
            attempt = attempt.wrapping_add(1);
            async move { backend.update_item(input).await }
        })
        .await
    }

    /// `DeleteItem`.
    pub async fn delete_item(&self, input: DeleteItemInput) -> Call<WriteItemOutput> {
        let table = input.table_name.clone();
        let old_values =
            if input.return_values == ReturnValues::AllOld { OldValues::Absent } else { OldValues::Trusted };
        call!(self, DeleteItem, Some(&table), delete_item(input); item_write(true, old_values))
    }

    /// `Query` (one page).
    pub async fn query(&self, input: QueryInput) -> Call<QueryOutput> {
        let table = input.table_name.clone();
        call!(self, Query, Some(&table), query(input))
    }

    /// `Scan` (one page).
    pub async fn scan(&self, input: ScanInput) -> Call<QueryOutput> {
        let table = input.table_name.clone();
        call!(self, Scan, Some(&table), scan(input))
    }

    /// `BatchGetItem` (one request; see [`Self::batch_get`] for any number of keys).
    pub async fn batch_get_item(&self, input: BatchGetItemInput) -> Call<BatchGetItemOutput> {
        self.send_batch_get(&input, None).await
    }

    /// `BatchGetItem`, keeping the input (a managed batch resends it when the request fails).
    ///
    /// `resend`: the tokens a resend of the request took, kept once it is sent (it has a slot),
    /// given back if the call ends before.
    async fn send_batch_get(
        &self,
        input: &BatchGetItemInput,
        mut resend: Option<crate::retry::Refund<'_>>,
    ) -> Call<BatchGetItemOutput> {
        let table = input.request_items.keys().next().cloned();
        let backend = Arc::clone(&self.inner.backend);
        self.run(Operation::BatchGetItem, table.as_deref(), Safety::resendable(), || {
            if let Some(resend) = resend.take() {
                resend.keep();
            }
            let backend = Arc::clone(&backend);
            let input = input.clone();
            async move { backend.batch_get_item(input).await }
        })
        .await
    }

    /// `BatchWriteItem` (one request; see [`Self::batch_write`] for any number of writes).
    pub async fn batch_write_item(&self, input: BatchWriteItemInput) -> Call<BatchWriteItemOutput> {
        self.send_batch_write(&input, None).await
    }

    /// `BatchWriteItem`, keeping the input (a managed batch resends it when the request fails).
    ///
    /// `resend`: the tokens a resend of the request took, kept once it is sent (it has a slot),
    /// given back if the call ends before.
    async fn send_batch_write(
        &self,
        input: &BatchWriteItemInput,
        mut resend: Option<crate::retry::Refund<'_>>,
    ) -> Call<BatchWriteItemOutput> {
        let table = input.request_items.keys().next().cloned();
        let backend = Arc::clone(&self.inner.backend);
        self.run(Operation::BatchWriteItem, table.as_deref(), Safety::resendable(), || {
            if let Some(resend) = resend.take() {
                resend.keep();
            }
            let backend = Arc::clone(&backend);
            let input = input.clone();
            async move { backend.batch_write_item(input).await }
        })
        .await
    }

    /// `TransactGetItems`.
    pub async fn transact_get_items(&self, input: TransactGetItemsInput) -> Call<TransactGetItemsOutput> {
        let table = input.transact_items.first().map(|get| get.table_name.clone());
        call!(self, TransactGetItems, table.as_deref(), transact_get_items(input))
    }

    /// `TransactWriteItems`. Without a client request token one is generated, so that retries
    /// are idempotent. The outcome of one that only checks conditions is never unknown, like a read's.
    pub async fn transact_write_items(&self, mut input: TransactWriteItemsInput) -> Call<TransactWriteItemsOutput> {
        if input.client_request_token.is_none() {
            input.client_request_token = Some(request_token());
        }
        let table = input.transact_items.first().map(|item| item.target().table_name.clone());
        let checks = input.transact_items.iter().all(|item| matches!(item, TransactWriteItem::ConditionCheck { .. }));
        let safety = if checks { Safety::resendable() } else { Safety::transaction() };
        call!(self, TransactWriteItems, table.as_deref(), transact_write_items(input); safety)
    }

    /// `ExecuteStatement` (PartiQL). Writes are classified like item writes, by the statement's effect.
    pub async fn execute_statement(&self, input: ExecuteStatementInput) -> Call<ExecuteStatementOutput> {
        let safety = match partiql::effect(&input.statement, &input.parameters) {
            Effect::Read => Safety::resendable(),
            Effect::Resendable { returns_old, delete, removes } => {
                let old_values = match (returns_old, delete, removes) {
                    (false, ..) => OldValues::Trusted,
                    (true, true, _) => OldValues::Absent,
                    (true, false, true) => OldValues::PresentOrRemoved,
                    (true, false, false) => OldValues::Present,
                };
                Safety {
                    resend: true,
                    settle: Some(settle_statement),
                    old_values,
                    writes: Some(true),
                    twice: None,
                    lookup: false,
                }
            }
            Effect::Once => Safety {
                resend: false,
                settle: Some(settle_statement),
                old_values: OldValues::Trusted,
                writes: Some(true),
                twice: None,
                lookup: false,
            },
        };
        call!(self, ExecuteStatement, None, execute_statement(input); safety)
    }

    /// `BatchExecuteStatement` (PartiQL). With writes, it is not sent again after an attempt that
    /// may have been applied: their errors are part of the response.
    pub async fn batch_execute_statement(
        &self,
        input: BatchExecuteStatementInput,
    ) -> Call<BatchExecuteStatementOutput> {
        let reads = input
            .statements
            .iter()
            .all(|statement| partiql::effect(&statement.statement, &statement.parameters) == Effect::Read);
        let safety = if reads {
            Safety::resendable()
        } else {
            Safety { resend: false, writes: Some(true), ..Safety::transaction() }
        };
        call!(self, BatchExecuteStatement, None, batch_execute_statement(input); safety)
    }

    /// `ExecuteTransaction` (PartiQL). Without a client request token one is generated.
    pub async fn execute_transaction(&self, mut input: ExecuteTransactionInput) -> Call<ExecuteTransactionOutput> {
        let writes = input
            .transact_statements
            .iter()
            .any(|statement| !statement.statement.trim_start().to_ascii_uppercase().starts_with("SELECT"));
        if input.client_request_token.is_none() && writes {
            input.client_request_token = Some(request_token());
        }
        // `EXISTS(SELECT ...)` checks a condition, as a transaction's `ConditionCheck` does.
        let checks = input.transact_statements.iter().all(|statement| {
            statement.statement.trim_start().get(..6).is_some_and(|word| word.eq_ignore_ascii_case("EXISTS"))
        });
        let safety = match (writes, checks) {
            (false, _) => Safety::resendable(),
            (true, true) => Safety { writes: Some(true), ..Safety::resendable() },
            (true, false) => Safety { writes: Some(true), ..Safety::transaction() },
        };
        call!(self, ExecuteTransaction, None, execute_transaction(input); safety)
    }

    fn table_event(&self, kind: EventKind, verb: &str, description: &TableDescription) {
        self.emit(kind, || {
            Event::new(kind, format!("table {} {verb}", description.table_name))
                .field("table", &description.table_name)
                .field("status", description.table_status.as_str())
        });
    }

    /// `CreateTable`. After an attempt that may have been applied, a table that already exists
    /// is described: when it is the one the request creates, the call succeeds with its
    /// description.
    pub async fn create_table(&self, input: CreateTableInput) -> Call<TableDescription> {
        let table = input.table_name.clone();
        let backend = Arc::clone(&self.inner.backend);
        let request = input.clone();
        let call = self
            .run_settled(
                Operation::CreateTable,
                Some(&table),
                Safety::resendable(),
                move || {
                    let backend = Arc::clone(&backend);
                    let input = input.clone();
                    async move { backend.create_table(input).await }
                },
                |result, earlier| self.settle_create_table(&request, result, earlier),
            )
            .await;
        if let Ok(description) = &call.result {
            self.table_event(EventKind::TableCreated, "created", description);
        }
        call
    }

    /// `DeleteTable`. After an attempt that may have been applied, a table that no longer exists
    /// was deleted by it: the call succeeds, with only the table's name and `DELETING` in the
    /// description.
    pub async fn delete_table(&self, table_name: &str) -> Call<TableDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let name = table_name.to_owned();
        let call = self
            .run_settled(
                Operation::DeleteTable,
                Some(table_name),
                Safety::resendable(),
                move || {
                    let backend = Arc::clone(&backend);
                    let name = name.clone();
                    async move { backend.delete_table(&name).await }
                },
                |result, earlier| self.settle_delete_table(table_name, result, earlier),
            )
            .await;
        if let Ok(description) = &call.result {
            self.table_event(EventKind::TableDeleted, "deleted", description);
        }
        call
    }

    /// `DescribeTable`.
    pub async fn describe_table(&self, table_name: &str) -> Call<TableDescription> {
        self.describe_table_as(table_name, Safety::resendable()).await
    }

    /// `DescribeTable` with `safety` (a lookup that settles a call, [`Safety::lookup`]).
    async fn describe_table_as(&self, table_name: &str, safety: Safety<TableDescription>) -> Call<TableDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let name = table_name.to_owned();
        self.run(Operation::DescribeTable, Some(table_name), safety, move || {
            let backend = Arc::clone(&backend);
            let name = name.clone();
            async move { backend.describe_table(&name).await }
        })
        .await
    }

    /// `UpdateTable`. After an attempt that may have been applied, a refusal (an index that
    /// already exists, a table still updating, ...) is settled by describing the table: when it
    /// shows every change of the request, the call succeeds with its description; when it shows
    /// none and nothing is in progress, the refusal stands; otherwise the outcome is unknown.
    pub async fn update_table(&self, input: UpdateTableInput) -> Call<TableDescription> {
        let table = input.table_name.clone();
        let backend = Arc::clone(&self.inner.backend);
        let request = input.clone();
        let call = self
            .run_settled(
                Operation::UpdateTable,
                Some(&table),
                Safety::resendable(),
                move || {
                    let backend = Arc::clone(&backend);
                    let input = input.clone();
                    async move { backend.update_table(input).await }
                },
                |result, earlier| self.settle_update_table(&request, result, earlier),
            )
            .await;
        if let Ok(description) = &call.result {
            self.table_event(EventKind::TableUpdated, "updated", description);
        }
        call
    }

    /// `ListTables` (one page).
    pub async fn list_tables(&self, input: ListTablesInput) -> Call<ListTablesOutput> {
        call!(self, ListTables, None, list_tables(input))
    }

    /// `UpdateTimeToLive`. After an attempt that may have been applied, a refusal ("TimeToLive is
    /// already enabled") is settled by describing Time to Live: when it is as the request sets it,
    /// the call succeeds.
    pub async fn update_time_to_live(&self, input: UpdateTimeToLiveInput) -> Call<TimeToLiveDescription> {
        let table = input.table_name.clone();
        let backend = Arc::clone(&self.inner.backend);
        let request = input.clone();
        self.run_settled(
            Operation::UpdateTimeToLive,
            Some(&table),
            Safety::resendable(),
            move || {
                let backend = Arc::clone(&backend);
                let input = input.clone();
                async move { backend.update_time_to_live(input).await }
            },
            |result, earlier| self.settle_time_to_live(&request, result, earlier),
        )
        .await
    }

    /// `DescribeTimeToLive`.
    pub async fn describe_time_to_live(&self, table_name: &str) -> Call<TimeToLiveDescription> {
        self.describe_time_to_live_as(table_name, Safety::resendable()).await
    }

    /// `DescribeTimeToLive` with `safety` ([`Safety::lookup`]).
    async fn describe_time_to_live_as(
        &self,
        table_name: &str,
        safety: Safety<TimeToLiveDescription>,
    ) -> Call<TimeToLiveDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let name = table_name.to_owned();
        self.run(Operation::DescribeTimeToLive, Some(table_name), safety, move || {
            let backend = Arc::clone(&backend);
            let name = name.clone();
            async move { backend.describe_time_to_live(&name).await }
        })
        .await
    }

    /// `TagResource`.
    pub async fn tag_resource(&self, resource_arn: &str, tags: BTreeMap<String, String>) -> Call<()> {
        let backend = Arc::clone(&self.inner.backend);
        let arn = resource_arn.to_owned();
        self.run(Operation::TagResource, None, Safety::resendable(), move || {
            let backend = Arc::clone(&backend);
            let (arn, tags) = (arn.clone(), tags.clone());
            async move { backend.tag_resource(&arn, tags).await }
        })
        .await
    }

    /// `UntagResource`.
    pub async fn untag_resource(&self, resource_arn: &str, tag_keys: Vec<String>) -> Call<()> {
        let backend = Arc::clone(&self.inner.backend);
        let arn = resource_arn.to_owned();
        self.run(Operation::UntagResource, None, Safety::resendable(), move || {
            let backend = Arc::clone(&backend);
            let (arn, keys) = (arn.clone(), tag_keys.clone());
            async move { backend.untag_resource(&arn, keys).await }
        })
        .await
    }

    /// `ListTagsOfResource`, following every page.
    pub async fn list_tags_of_resource(&self, resource_arn: &str) -> Call<ListTagsOutput> {
        let started = Instant::now();
        let mut tags = BTreeMap::new();
        let mut next_token = None;
        let mut stats = OperationStats {
            operation: Operation::ListTagsOfResource,
            attempts: 0,
            throttles: 0,
            requests: 0,
            duration: Duration::ZERO,
        };
        loop {
            let backend = Arc::clone(&self.inner.backend);
            let arn = resource_arn.to_owned();
            let token = next_token.clone();
            let call = self
                .run(Operation::ListTagsOfResource, None, Safety::resendable(), move || {
                    let backend = Arc::clone(&backend);
                    let (arn, token) = (arn.clone(), token.clone());
                    async move { backend.list_tags_of_resource(&arn, token).await }
                })
                .await;
            stats.attempts += call.stats.attempts;
            stats.throttles += call.stats.throttles;
            stats.requests += 1;
            match call.result {
                Ok(page) => {
                    tags.extend(page.tags);
                    next_token = page.next_token;
                    if next_token.is_none() {
                        stats.duration = started.elapsed();
                        return Call { result: Ok(ListTagsOutput { tags, next_token: None }), stats };
                    }
                }
                Err(error) => {
                    stats.duration = started.elapsed();
                    return Call { result: Err(error), stats };
                }
            }
        }
    }

    /// `DescribeContinuousBackups`.
    pub async fn describe_continuous_backups(&self, table_name: &str) -> Call<ContinuousBackupsDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let name = table_name.to_owned();
        self.run(Operation::DescribeContinuousBackups, Some(table_name), Safety::resendable(), move || {
            let backend = Arc::clone(&backend);
            let name = name.clone();
            async move { backend.describe_continuous_backups(&name).await }
        })
        .await
    }

    /// `UpdateContinuousBackups` (point-in-time recovery).
    pub async fn update_continuous_backups(
        &self,
        table_name: &str,
        enabled: bool,
        recovery_period_in_days: Option<i64>,
    ) -> Call<ContinuousBackupsDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let name = table_name.to_owned();
        self.run(Operation::UpdateContinuousBackups, Some(table_name), Safety::resendable(), move || {
            let backend = Arc::clone(&backend);
            let name = name.clone();
            async move { backend.update_continuous_backups(&name, enabled, recovery_period_in_days).await }
        })
        .await
    }

    /// `CreateBackup`. Each request creates a backup, so it is not sent again after an attempt
    /// that may have been applied: the call fails with [`Error::OutcomeUnknown`].
    pub async fn create_backup(&self, table_name: &str, backup_name: &str) -> Call<BackupDetails> {
        let backend = Arc::clone(&self.inner.backend);
        let (name, backup) = (table_name.to_owned(), backup_name.to_owned());
        let safety = Safety::once(format!(
            "sending it again could create a second backup: look for backup {backup_name} in the backups of table \
             {table_name} (ListBackups) before creating it again"
        ));
        self.run(Operation::CreateBackup, Some(table_name), safety, move || {
            let backend = Arc::clone(&backend);
            let (name, backup) = (name.clone(), backup.clone());
            async move { backend.create_backup(&name, &backup).await }
        })
        .await
    }

    /// `DescribeBackup`.
    pub async fn describe_backup(&self, backup_arn: &str) -> Call<BackupDescription> {
        self.describe_backup_as(backup_arn, Safety::resendable()).await
    }

    /// `DescribeBackup` with `safety` ([`Safety::lookup`]).
    async fn describe_backup_as(&self, backup_arn: &str, safety: Safety<BackupDescription>) -> Call<BackupDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let arn = backup_arn.to_owned();
        self.run(Operation::DescribeBackup, None, safety, move || {
            let backend = Arc::clone(&backend);
            let arn = arn.clone();
            async move { backend.describe_backup(&arn).await }
        })
        .await
    }

    /// `DeleteBackup`. After an attempt that may have been applied, a backup that no longer
    /// exists may have been deleted by it, and its description is gone with it: the call fails
    /// with [`Error::OutcomeUnknown`], not `BackupNotFoundException`.
    pub async fn delete_backup(&self, backup_arn: &str) -> Call<BackupDescription> {
        let backend = Arc::clone(&self.inner.backend);
        let arn = backup_arn.to_owned();
        self.run_settled(
            Operation::DeleteBackup,
            None,
            Safety::resendable(),
            move || {
                let backend = Arc::clone(&backend);
                let arn = arn.clone();
                async move { backend.delete_backup(&arn).await }
            },
            |result, earlier| self.settle_delete_backup(backup_arn, result, earlier),
        )
        .await
    }

    /// `ListBackups` (one page).
    pub async fn list_backups(&self, input: ListBackupsInput) -> Call<ListBackupsOutput> {
        let table = input.table_name.clone();
        call!(self, ListBackups, table.as_deref(), list_backups(input))
    }

    /// `RestoreTableFromBackup`. Not sent again after an attempt that may have been applied (the
    /// next attempt would fail on the table it created): the call fails with
    /// [`Error::OutcomeUnknown`].
    pub async fn restore_table_from_backup(&self, input: RestoreTableFromBackupInput) -> Call<TableDescription> {
        let table = input.target_table_name.clone();
        let safety = restore_safety(&table);
        let call = call!(self, RestoreTableFromBackup, Some(&table), restore_table_from_backup(input); safety);
        if let Ok(description) = &call.result {
            self.table_event(EventKind::TableCreated, "restored from a backup", description);
        }
        call
    }

    /// `RestoreTableToPointInTime`. Not sent again after an attempt that may have been applied,
    /// like [`Self::restore_table_from_backup`].
    pub async fn restore_table_to_point_in_time(
        &self,
        input: RestoreTableToPointInTimeInput,
    ) -> Call<TableDescription> {
        let table = input.target_table_name.clone();
        let safety = restore_safety(&table);
        let call = call!(self, RestoreTableToPointInTime, Some(&table), restore_table_to_point_in_time(input); safety);
        if let Ok(description) = &call.result {
            self.table_event(EventKind::TableCreated, "restored to a point in time", description);
        }
        call
    }

    /// Settles a `CreateTable` after an attempt that may have been applied: a table that exists
    /// (the next attempt's `ResourceInUseException`, or a table found when no attempt answered)
    /// is the call's when it is the one the request creates.
    async fn settle_create_table(
        &self,
        request: &CreateTableInput,
        result: Result<TableDescription>,
        earlier: String,
    ) -> Result<TableDescription> {
        if !no_answer(&result) {
            return result;
        }
        match self.describe_table_as(&request.table_name, Safety::lookup()).await.result {
            Ok(description) if creates(request, &description) && description.table_status != TableStatus::Deleting => {
                Ok(description)
            }
            // Another table, or one on its way out: the earlier attempt did not create it.
            Ok(_) => result,
            // No table is no proof either: DescribeTable is eventually consistent, and may not see a
            // table that was just created yet.
            Err(error) => Err(unsettled(Operation::CreateTable, &earlier, &result, "describing the table", &error)),
        }
    }

    /// Settles a `DeleteTable` after an attempt that may have been applied: a table that is gone,
    /// or being deleted when no attempt answered, was deleted by it.
    async fn settle_delete_table(
        &self,
        table_name: &str,
        result: Result<TableDescription>,
        earlier: String,
    ) -> Result<TableDescription> {
        if refusal(&result).is_some_and(|refused| refused.kind == ErrorKind::ResourceNotFound) {
            return Ok(deleted(table_name));
        }
        if !no_answer(&result) {
            return result;
        }
        match self.describe_table_as(table_name, Safety::lookup()).await.result {
            Ok(description) if description.table_status == TableStatus::Deleting => Ok(description),
            Ok(_) => result,
            Err(error) if error.kind() == Some(ErrorKind::ResourceNotFound) => Ok(deleted(table_name)),
            Err(error) => Err(unsettled(Operation::DeleteTable, &earlier, &result, "describing the table", &error)),
        }
    }

    /// Settles an `UpdateTable` after an attempt that may have been applied, when the next
    /// attempt was refused or none answered: a table that shows every change was updated by it;
    /// one that shows none and is not changing was not (the refusal or the retryable error
    /// stands); otherwise the outcome is unknown.
    async fn settle_update_table(
        &self,
        request: &UpdateTableInput,
        result: Result<TableDescription>,
        earlier: String,
    ) -> Result<TableDescription> {
        if refusal(&result).is_none() && !no_answer(&result) {
            return result;
        }
        match self.describe_table_as(&request.table_name, Safety::lookup()).await.result {
            Ok(description) if updated(request, &description) => Ok(description),
            Ok(description) if !changing(&description) => result,
            Ok(_) => Err(Error::OutcomeUnknown {
                operation: Operation::UpdateTable.as_str(),
                message: format!(
                    "the outcome is unknown: an attempt may have been applied ({earlier}), the call ended with {}, \
                     and the table is still changing: describe it once it is ACTIVE to see whether the change was \
                     applied",
                    result.as_ref().err().map(reason).unwrap_or_default()
                ),
                item: None,
            }),
            Err(error) => Err(unsettled(Operation::UpdateTable, &earlier, &result, "describing the table", &error)),
        }
    }

    /// Settles an `UpdateTimeToLive` after an attempt that may have been applied, when the next
    /// attempt was refused or none answered: Time to Live as the request sets it was set by it.
    async fn settle_time_to_live(
        &self,
        request: &UpdateTimeToLiveInput,
        result: Result<TimeToLiveDescription>,
        earlier: String,
    ) -> Result<TimeToLiveDescription> {
        if refusal(&result).is_none() && !no_answer(&result) {
            return result;
        }
        match self.describe_time_to_live_as(&request.table_name, Safety::lookup()).await.result {
            Ok(current) => {
                let applied = if request.enabled {
                    matches!(current.status, TimeToLiveStatus::Enabled | TimeToLiveStatus::Enabling)
                        && current.attribute_name.as_deref() == Some(request.attribute_name.as_str())
                } else {
                    matches!(current.status, TimeToLiveStatus::Disabled | TimeToLiveStatus::Disabling)
                };
                if !applied {
                    return result;
                }
                // What UpdateTimeToLive returns.
                Ok(TimeToLiveDescription {
                    status: if request.enabled { TimeToLiveStatus::Enabled } else { TimeToLiveStatus::Disabled },
                    attribute_name: Some(request.attribute_name.clone()),
                })
            }
            Err(error) => {
                Err(unsettled(Operation::UpdateTimeToLive, &earlier, &result, "describing Time to Live", &error))
            }
        }
    }

    /// Settles a `DeleteBackup` after an attempt that may have been applied: a backup that is gone
    /// may have been deleted by it, and its description went with it, so the outcome is unknown.
    async fn settle_delete_backup(
        &self,
        backup_arn: &str,
        result: Result<BackupDescription>,
        earlier: String,
    ) -> Result<BackupDescription> {
        let gone = || Error::OutcomeUnknown {
            operation: Operation::DeleteBackup.as_str(),
            message: format!(
                "the outcome is unknown: an attempt may have been applied ({earlier}), and backup {backup_arn} no \
                 longer exists: that attempt may have deleted it"
            ),
            item: None,
        };
        if refusal(&result).is_some_and(|refused| refused.code == "BackupNotFoundException") {
            return Err(gone());
        }
        if !no_answer(&result) {
            return result;
        }
        match self.describe_backup_as(backup_arn, Safety::lookup()).await.result {
            Ok(description) if description.details.backup_status == BackupStatus::Deleted => Err(gone()),
            // Still there: nothing was deleted, and sending the request again is safe.
            Ok(_) => result,
            Err(error) if error.as_service().is_some_and(|service| service.code == "BackupNotFoundException") => {
                Err(gone())
            }
            Err(error) => Err(unsettled(Operation::DeleteBackup, &earlier, &result, "describing the backup", &error)),
        }
    }

    /// Waits until a table is `ACTIVE` with every global secondary index `ACTIVE` (`exists`), or
    /// until it no longer exists (`!exists`). Returns the final description (`None` when deleted).
    ///
    /// Once DynamoDB answered, a describe that fails with a retryable error after its attempts (an
    /// outage of some seconds, throttling) does not end the wait, which may take an hour for a
    /// restore: the table is described again until `timeout`, whose error names the last failure.
    pub async fn wait_for_table(
        &self,
        table_name: &str,
        exists: bool,
        timeout: Duration,
    ) -> Result<Option<TableDescription>> {
        let deadline = Instant::now() + timeout.min(crate::config::MAX_DURATION);
        let timed_out = |failure: Option<&Error>| {
            let state = if exists { "become ACTIVE" } else { "be deleted" };
            let failure = failure.map(|error| format!(" (the last look at it failed: {error})")).unwrap_or_default();
            Error::Transport {
                operation: "DescribeTable",
                message: format!(
                    "table {table_name} did not {state} within {} seconds{failure}",
                    timeout.as_secs_f64()
                ),
                retryable: true,
                sent: true,
            }
        };
        let mut round = 0;
        let mut answered = false;
        let mut failure = None;
        loop {
            round += 1;
            // A describe that answers slowly (or retries) ends at the deadline too; a zero
            // timeout checks once, so its one describe runs to its end.
            let described = if timeout.is_zero() {
                self.describe_table(table_name).await
            } else {
                match tokio::time::timeout_at(deadline, self.describe_table(table_name)).await {
                    Ok(described) => described,
                    Err(_) => return Err(timed_out(failure.as_ref())),
                }
            };
            let result = described.result;
            let missing = result.as_ref().is_err_and(|error| error.kind() == Some(ErrorKind::ResourceNotFound));
            if result.is_ok() || missing {
                answered = true;
                failure = None;
            }
            match result {
                Ok(description) if exists => {
                    let indexes_ready = description
                        .global_secondary_indexes
                        .iter()
                        .all(|index| index.index_status.is_none_or(|status| status == IndexStatus::Active));
                    if description.table_status == TableStatus::Active && indexes_ready {
                        return Ok(Some(description));
                    }
                }
                Ok(_) => {}
                Err(_) if missing => {
                    if !exists {
                        return Ok(None);
                    }
                }
                Err(error) if answered && error.is_retryable() => failure = Some(error),
                Err(error) => return Err(error),
            }
            if Instant::now() >= deadline {
                return Err(timed_out(failure.as_ref()));
            }
            if self.inner.memory.is_some() && round < 3 {
                // The in-memory backend activates a table on the next poll (backend::memory::admin):
                // no sleep, unless a fault keeps it from answering.
                tokio::task::yield_now().await;
                continue;
            }
            let polling =
                crate::config::RetryConfig { base_delay: 0.05, max_delay: 2.0, ..self.inner.config.retry.clone() };
            let delay = backoff_at_least(&polling, round, Duration::from_millis(20));
            tokio::time::sleep(delay.min(deadline.saturating_duration_since(Instant::now()))).await;
        }
    }

    /// Writes any number of items with `BatchWriteItem`: chunks of 25, `batch_concurrency`
    /// requests in parallel, unprocessed items resent with backoff.
    ///
    /// Not atomic. Every write ends made or in [`BatchWriteResult::unprocessed`]: a request that
    /// fails with a retryable error after its attempts leaves its writes unprocessed for the next
    /// round, and one that fails with an error that is not retried, or with a clock skew error, stops it (requests in
    /// flight finish, no other is sent) with [`BatchWriteResult::error`] set. The call itself only
    /// fails when a chunk's task did not finish. Requests must not contain the same key twice
    /// (DynamoDB rejects such a chunk; two of one key in different chunks are sent in no set order,
    /// so either may be the one stored).
    pub async fn batch_write(
        &self,
        requests: Vec<(String, WriteRequest)>,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> Call<BatchWriteResult> {
        let started = Instant::now();
        let mut chunks: Vec<Vec<(String, WriteRequest)>> = Vec::with_capacity(requests.len().div_ceil(25));
        let mut requests = requests.into_iter().peekable();
        while requests.peek().is_some() {
            chunks.push(requests.by_ref().take(25).collect());
        }
        let mut result = BatchWriteResult::default();
        let mut capacity = BTreeMap::new();
        let mut stats = OperationStats {
            operation: Operation::BatchWriteItem,
            attempts: 0,
            throttles: 0,
            requests: 0,
            duration: Duration::ZERO,
        };
        let sent = self
            .run_chunks(
                "BatchWriteItem",
                self.deadline(started),
                chunks,
                move |client, chunk| async move { client.write_chunk(chunk, return_consumed_capacity).await },
                |(done, chunk_stats): ChunkOutcome<Vec<(String, WriteRequest)>>| {
                    add_stats(&mut stats, &chunk_stats);
                    result.unprocessed.extend(done.left);
                    merge_capacity(&mut capacity, done.consumed);
                    keep_error(&mut result.error, done.error);
                    result.error.as_ref().is_some_and(ends_batch)
                },
            )
            .await;
        stats.duration = started.elapsed();
        match sent {
            Ok(unsent) => {
                let unsent: Vec<_> = unsent.into_iter().flatten().collect();
                self.batch_stopped(Operation::BatchWriteItem, "writes", unsent.len(), result.error.as_ref());
                result.unprocessed.extend(unsent);
                result.consumed_capacity = capacity.into_values().collect();
                Call { result: Ok(result), stats }
            }
            Err(error) => Call { result: Err(error), stats },
        }
    }

    /// Whether the chunks of a managed batch are sent one after the other from the calling task:
    /// a single chunk, or the in-memory backend, which applies one request at a time anyway (no
    /// task is spawned, so in-memory batches finish without a thread hop).
    fn sequential_chunks(&self, chunks: usize) -> bool {
        chunks <= 1 || self.inner.config.batch_concurrency <= 1 || self.inner.memory.is_some()
    }

    /// Sends the chunks of a managed batch with `send`, `batch_concurrency` at a time (or one
    /// after the other, see [`Self::sequential_chunks`]), and passes each one's outcome to
    /// `merge`. Once `merge` says stop (an error that ends the batch), no other chunk is sent:
    /// the chunks in flight are awaited, so their outcome is known, and the chunks never sent are
    /// returned. Fails only when a chunk's task did not finish (it panicked or was cancelled),
    /// after the others did.
    async fn run_chunks<C, T, F, Fut>(
        &self,
        operation: &'static str,
        deadline: Option<(Instant, Limit)>,
        chunks: Vec<C>,
        send: F,
        mut merge: impl FnMut(ChunkOutcome<T>) -> bool,
    ) -> Result<Vec<C>>
    where
        C: Send + 'static,
        T: Send + 'static,
        F: Fn(Client, C) -> Fut,
        Fut: Future<Output = ChunkOutcome<T>> + Send + 'static,
    {
        let mut pending = chunks.into_iter();
        if self.sequential_chunks(pending.len()) {
            for chunk in pending.by_ref() {
                if merge(BATCH_DEADLINE.scope(deadline, send(self.clone(), chunk)).await) {
                    break;
                }
            }
            return Ok(pending.collect());
        }
        let mut tasks = JoinSet::new();
        let concurrency = self.inner.config.batch_concurrency;
        let mut stopped = false;
        let mut failure = None;
        loop {
            while !stopped
                && tasks.len() < concurrency
                && let Some(chunk) = pending.next()
            {
                let request = BATCH_DEADLINE.scope(deadline, send(self.clone(), chunk));
                if is_admitted() {
                    tasks.spawn(ADMITTED.scope((), request));
                } else {
                    tasks.spawn(request);
                }
            }
            let Some(joined) = tasks.join_next().await else { break };
            match joined {
                Ok(done) => stopped |= merge(done),
                Err(error) => {
                    stopped = true;
                    failure.get_or_insert(Error::Transport {
                        operation,
                        message: error.to_string(),
                        retryable: false,
                        sent: true,
                    });
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(pending.collect()),
        }
    }

    /// Emits `batch.incomplete` for what a chunk leaves after `rounds` rounds (`error`: of its last
    /// request, when it failed).
    fn batch_incomplete(
        &self,
        operation: Operation,
        what: &str,
        count: usize,
        rounds: u32,
        reason: &'static str,
        error: Option<&Error>,
    ) {
        self.emit(EventKind::BatchIncomplete, || {
            let mut message = incomplete(count, what, rounds, reason);
            if let Some(error) = error {
                message = format!("{message}: {error}");
            }
            Event::new(EventKind::BatchIncomplete, message)
                .field("operation", operation.as_str())
                .field("count", count)
                .field("reason", reason)
        });
    }

    /// Emits `batch.incomplete` for the `count` writes or keys that a managed batch never sent, as
    /// `error` ended it before.
    fn batch_stopped(&self, operation: Operation, what: &str, count: usize, error: Option<&Error>) {
        if count > 0 {
            self.batch_incomplete(operation, what, count, 0, "stopped", error);
        }
    }

    /// Takes the tokens of a retry after `error` from the retry budget: `Some` with the tokens
    /// taken (0 without a budget), `None` (taking none) when too few are left.
    fn take_retry_tokens(&self, error: &Error) -> Option<u32> {
        let Some(budget) = &self.inner.budget else { return Some(0) };
        let cost = retry_cost_of(error);
        budget.take(cost).then_some(cost)
    }

    /// After a managed batch's resend of a failed request succeeded: gives back the tokens the
    /// resend took (`taken`), as a call that succeeds after a retry does. The request's own call
    /// gave one back already.
    fn refund_resend(&self, taken: &mut u32) {
        if let Some(budget) = &self.inner.budget
            && *taken > 1
        {
            budget.refill(*taken - 1);
        }
        *taken = 0;
    }

    /// The deadline that a wait of `delay` from now would end past (of the call, or managed
    /// batch, this task runs), if any.
    fn past_deadline(&self, delay: Duration) -> Option<Limit> {
        BATCH_DEADLINE
            .try_with(|deadline| *deadline)
            .ok()
            .flatten()
            .filter(|(deadline, _)| Instant::now().checked_add(delay).is_none_or(|end| end >= *deadline))
            .map(|(_, limit)| limit)
    }

    /// Why a managed batch sends a chunk whose request failed with `error` no more (the `reason` of
    /// `batch.incomplete`).
    fn stop_reason(&self, error: &Error) -> &'static str {
        match error {
            error if ends_batch(error) => "not_retried",
            // The batch's time was over before the request was sent.
            Error::Transport { sent: false, .. } | Error::Credentials { .. } => {
                self.past_deadline(Duration::ZERO).map_or("retry_timeouts", Limit::reason)
            }
            _ => "retry_timeouts",
        }
    }

    /// Whether a managed batch sends a chunk again in its next round after its request failed
    /// with `error` after `attempts` attempts: a retryable error, but with `retry_timeouts` off
    /// none that [`is_unanswered`] (nothing is sent again after one; the chunk is
    /// reported with the error, and the other chunks go on). A clock skew error is sent again
    /// once (`skew_resent`), and only when the request's own call did not retry it already
    /// (`max_attempts=1`, or its attempts ran out before it): the SDK corrected its clock from
    /// the refusal, and a second refusal ends the batch ([`ends_batch`]), marked as no longer
    /// retryable ([`Error::with_skew_persisting`]).
    fn resends_chunk(&self, error: Error, skew_resent: &mut bool) -> (bool, Error) {
        if error.kind() == Some(ErrorKind::ClockSkew) {
            if error.is_retryable() && !std::mem::replace(skew_resent, true) {
                return (true, error);
            }
            return (false, error.with_skew_persisting());
        }
        let resend = !ends_batch(&error) && (self.inner.config.retry.retry_timeouts || !is_unanswered(&error));
        (resend, error)
    }

    async fn write_chunk(
        &self,
        mut chunk: Vec<(String, WriteRequest)>,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> ChunkOutcome<Vec<(String, WriteRequest)>> {
        let mut stats = OperationStats {
            operation: Operation::BatchWriteItem,
            attempts: 0,
            throttles: 0,
            requests: 0,
            duration: Duration::ZERO,
        };
        let mut consumed = Vec::new();
        let mut error = None;
        let rounds = self.inner.config.batch_max_rounds;
        let mut reason = "batch_max_rounds";
        // Tokens the last resend of a failed request that took any took from the budget.
        let mut resent = 0;
        // The tokens of a resend not sent yet, given back if the batch ends (or is dropped) first.
        let mut unsent: Option<crate::retry::Refund<'_>> = None;
        // Whether a clock skew error the request's call did not retry was sent again.
        let mut skew_resent = false;
        let mut done = 0;
        for round in 1..=rounds {
            done = round;
            let mut request_items: BTreeMap<String, Vec<WriteRequest>> = BTreeMap::new();
            for (table, request) in chunk.drain(..) {
                request_items.entry(table).or_default().push(request);
            }
            let input =
                BatchWriteItemInput { request_items, return_consumed_capacity, return_item_collection_metrics: false };
            let call = self.send_batch_write(&input, unsent.take()).await;
            add_stats(&mut stats, &call.stats);
            match call.result {
                Ok(output) => {
                    self.refund_resend(&mut resent);
                    consumed.extend(output.consumed_capacity);
                    chunk = flatten_writes(output.unprocessed_items);
                    error = None;
                }
                Err(failed) => {
                    // Nothing of a request DynamoDB rejected was applied; a request that timed
                    // out may have been, and writing its items again is harmless.
                    chunk = flatten_writes(input.request_items);
                    let (resend, failed) = self.resends_chunk(failed, &mut skew_resent);
                    error = Some(failed);
                    if !resend {
                        reason = error.as_ref().map_or(reason, |error| self.stop_reason(error));
                        break;
                    }
                }
            }
            if chunk.is_empty() {
                return (ChunkDone { left: chunk, consumed, error: None }, stats);
            }
            if round == rounds {
                // The batch's deadline may have ended the request, rather than the last round.
                reason = self.past_deadline(Duration::ZERO).map_or(reason, Limit::reason);
                break;
            }
            let delay = throttle_backoff(&self.inner.config.retry, round).max(Duration::from_millis(10));
            if let Some(limit) = self.past_deadline(delay) {
                reason = limit.reason();
                break;
            }
            // Sending a failed request again is a retry: it takes tokens from the budget.
            let mut taken_now = 0;
            if let Some(failed) = &error {
                match self.take_retry_tokens(failed) {
                    Some(taken) => {
                        if taken > 0 {
                            resent = taken;
                        }
                        taken_now = taken;
                    }
                    None => {
                        reason = "retry_budget";
                        break;
                    }
                }
            }
            let count = chunk.len();
            let failed = error.is_some();
            self.emit(EventKind::BatchUnprocessed, || {
                let message = if failed {
                    format!("a request of {count} writes failed, sending them again")
                } else {
                    format!("{count} unprocessed writes, sending them again")
                };
                Event::new(EventKind::BatchUnprocessed, message)
                    .field("operation", "BatchWriteItem")
                    .field("count", count)
                    .field("round", round)
            });
            // A batch cancelled in the backoff, or whose resend gets no slot, never sends it: it
            // gives the tokens back.
            unsent = Some(crate::retry::Refund::new(self.inner.budget.as_ref(), taken_now));
            tokio::time::sleep(delay).await;
        }
        self.batch_incomplete(Operation::BatchWriteItem, "writes", chunk.len(), done, reason, error.as_ref());
        (ChunkDone { left: chunk, consumed, error }, stats)
    }

    /// Reads any number of keys with `BatchGetItem`: chunks of 100 keys, `batch_concurrency`
    /// requests in parallel, unprocessed keys resent with backoff.
    ///
    /// DynamoDB leaves keys for its size limits too (16 MB in a response, 1 MB of a partition), and
    /// does not say why it left them. So only a round that read none of its keys counts as a round
    /// of `batch_max_rounds` and is followed by the backoff after throttling. After one that read
    /// some, the rest is requested at once if the response was large (it stopped at a limit), else
    /// after the delay of a first retry. Each such round leaves fewer keys, so they end.
    ///
    /// Every key ends read or in [`BatchGetResult::unprocessed`], with the rules of
    /// [`Self::batch_write`].
    pub async fn batch_get(
        &self,
        request_items: BTreeMap<String, KeysAndAttributes>,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> Call<BatchGetResult> {
        let started = Instant::now();
        let chunks = chunk_keys(request_items, 100);
        let mut result = BatchGetResult::default();
        let mut capacity = BTreeMap::new();
        let mut stats = OperationStats {
            operation: Operation::BatchGetItem,
            attempts: 0,
            throttles: 0,
            requests: 0,
            duration: Duration::ZERO,
        };
        let sent = self
            .run_chunks(
                "BatchGetItem",
                self.deadline(started),
                chunks,
                move |client, chunk| async move { client.get_chunk(chunk, return_consumed_capacity).await },
                |(done, chunk_stats): ChunkOutcome<GotChunk>| {
                    add_stats(&mut stats, &chunk_stats);
                    let (items, unprocessed) = done.left;
                    for (table, found) in items {
                        result.items.entry(table).or_default().extend(found);
                    }
                    merge_keys(&mut result.unprocessed, unprocessed);
                    merge_capacity(&mut capacity, done.consumed);
                    keep_error(&mut result.error, done.error);
                    result.error.as_ref().is_some_and(ends_batch)
                },
            )
            .await;
        stats.duration = started.elapsed();
        match sent {
            Ok(unsent) => {
                let count = unsent.iter().map(count_keys).sum();
                self.batch_stopped(Operation::BatchGetItem, "keys", count, result.error.as_ref());
                for chunk in unsent {
                    merge_keys(&mut result.unprocessed, chunk);
                }
                result.consumed_capacity = capacity.into_values().collect();
                Call { result: Ok(result), stats }
            }
            Err(error) => Call { result: Err(error), stats },
        }
    }

    async fn get_chunk(
        &self,
        mut chunk: BTreeMap<String, KeysAndAttributes>,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> ChunkOutcome<GotChunk> {
        let mut stats = OperationStats {
            operation: Operation::BatchGetItem,
            attempts: 0,
            throttles: 0,
            requests: 0,
            duration: Duration::ZERO,
        };
        let mut consumed = Vec::new();
        let mut items: BTreeMap<String, Vec<Item>> = BTreeMap::new();
        let mut error;
        let rounds = self.inner.config.batch_max_rounds;
        let mut round = 1;
        let mut reason = "batch_max_rounds";
        // Tokens the last resend of a failed request that took any took from the budget.
        let mut resent = 0;
        // The tokens of a resend not sent yet, given back if the batch ends (or is dropped) first.
        let mut unsent: Option<crate::retry::Refund<'_>> = None;
        // Whether a clock skew error the request's call did not retry was sent again.
        let mut skew_resent = false;
        loop {
            let requested = count_keys(&chunk);
            let input = BatchGetItemInput { request_items: std::mem::take(&mut chunk), return_consumed_capacity };
            let call = self.send_batch_get(&input, unsent.take()).await;
            add_stats(&mut stats, &call.stats);
            let mut returned = None;
            match call.result {
                Ok(output) => {
                    self.refund_resend(&mut resent);
                    consumed.extend(output.consumed_capacity);
                    chunk = output.unprocessed_keys.into_iter().filter(|(_, keys)| !keys.keys.is_empty()).collect();
                    if !chunk.is_empty() {
                        returned = Some(output.responses.values().flatten().map(item_size).sum::<usize>());
                    }
                    for (table, found) in output.responses {
                        items.entry(table).or_default().extend(found);
                    }
                    error = None;
                }
                Err(failed) => {
                    chunk = input.request_items.into_iter().filter(|(_, keys)| !keys.keys.is_empty()).collect();
                    let (resend, failed) = self.resends_chunk(failed, &mut skew_resent);
                    error = Some(failed);
                    if !resend {
                        reason = error.as_ref().map_or(reason, |error| self.stop_reason(error));
                        break;
                    }
                }
            }
            if chunk.is_empty() {
                return (ChunkDone { left: (items, chunk), consumed, error: None }, stats);
            }
            let count = count_keys(&chunk);
            let progress = error.is_none() && count < requested;
            // A response that holds more than the 1 MB limit of a partition less one item stopped
            // at that limit, or at the 16 MB of a response, not because of throttling.
            if progress && returned.is_some_and(|size| size + MAX_ITEM_SIZE > BATCH_GET_PARTITION_LIMIT) {
                continue;
            }
            if !progress && round == rounds {
                // The batch's deadline may have ended the request, rather than the last round.
                reason = self.past_deadline(Duration::ZERO).map_or(reason, Limit::reason);
                break;
            }
            // Few bytes and keys left may be a limit too (it counts what a projection leaves out),
            // or a table that is throttled beside one that is not: a short delay tells, as a table
            // that is throttled answers the next request with nothing.
            let delay = if progress {
                backoff_at_least(&self.inner.config.retry, 1, Duration::from_millis(10))
            } else {
                throttle_backoff(&self.inner.config.retry, round).max(Duration::from_millis(10))
            };
            if let Some(limit) = self.past_deadline(delay) {
                reason = limit.reason();
                break;
            }
            // Sending a failed request again is a retry: it takes tokens from the budget.
            let mut taken_now = 0;
            if let Some(failed) = &error {
                match self.take_retry_tokens(failed) {
                    Some(taken) => {
                        if taken > 0 {
                            resent = taken;
                        }
                        taken_now = taken;
                    }
                    None => {
                        reason = "retry_budget";
                        break;
                    }
                }
            }
            let failed = error.is_some();
            self.emit(EventKind::BatchUnprocessed, || {
                let message = if failed {
                    format!("a request of {count} keys failed, requesting them again")
                } else {
                    format!("{count} unprocessed keys, requesting them again")
                };
                Event::new(EventKind::BatchUnprocessed, message)
                    .field("operation", "BatchGetItem")
                    .field("count", count)
                    .field("round", round)
            });
            // A batch cancelled in the backoff, or whose resend gets no slot, never sends it: it
            // gives the tokens back.
            unsent = Some(crate::retry::Refund::new(self.inner.budget.as_ref(), taken_now));
            tokio::time::sleep(delay).await;
            if !progress {
                round += 1;
            }
        }
        let count = count_keys(&chunk);
        self.batch_incomplete(Operation::BatchGetItem, "keys", count, round, reason, error.as_ref());
        (ChunkDone { left: (items, chunk), consumed, error }, stats)
    }
}

#[cfg(test)]
mod tests;
