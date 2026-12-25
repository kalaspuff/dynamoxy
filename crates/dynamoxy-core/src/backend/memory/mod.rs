//! An in-memory DynamoDB.
//!
//! [`MemoryBackend`] implements every [`Backend`] operation with DynamoDB's semantics: key and
//! item validation, the expression language, conditional writes, `ReturnValues`, secondary
//! indexes (sparse, projected), `Query`/`Scan` paging (`Limit`, the 1 MB page cap,
//! `LastEvaluatedKey`), parallel scans, batches, transactions with cancellation reasons and
//! idempotency tokens, consumed capacity, TTL settings, tags, backups and a PartiQL subset.
//! Errors carry DynamoDB's error codes and, where practical, its messages.
//!
//! It powers the Rust and Python test suites and `dynamoxy.testing.memory_client()`.
//! Test helpers: [`MemoryBackend::inject_fault`] (throttling, unprocessed batch items, latency),
//! [`MemoryBackend::purge_expired`] (TTL deletion on demand), and [`MemoryBackend::snapshot`] and
//! [`MemoryBackend::restore`] (the same seeded state for each test), and [`MemoryBackend::items`] and
//! [`MemoryBackend::load`] (reading and writing raw items without requests).
//!
//! State lives behind one synchronous lock, held only inside each (synchronous) operation and
//! never across an `.await`: operations are atomic, which also makes transactions trivially
//! isolated.

mod admin;
mod batch;
mod items;
pub(crate) mod partiql;
mod partiql_checks;
#[cfg(test)]
mod partiql_tests;
mod query;
mod table;
#[cfg(test)]
mod tests;
mod transact;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering as AtomicOrdering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;

use self::table::Table;
use super::Backend;
use crate::error::{CancellationReason, Error, Result, ServiceError};
use crate::types::{
    BackupDescription, BackupDetails, BatchExecuteStatementInput, BatchExecuteStatementOutput, BatchGetItemInput,
    BatchGetItemOutput, BatchWriteItemInput, BatchWriteItemOutput, ContinuousBackupsDescription, CreateTableInput,
    DeleteItemInput, ExecuteStatementInput, ExecuteStatementOutput, ExecuteTransactionInput, ExecuteTransactionOutput,
    GetItemInput, GetItemOutput, ListBackupsInput, ListBackupsOutput, ListTablesInput, ListTablesOutput,
    ListTagsOutput, PutItemInput, QueryInput, QueryOutput, RestoreTableFromBackupInput, RestoreTableToPointInTimeInput,
    ScanInput, TableDescription, TableStatus, TimeToLiveDescription, TransactGetItemsInput, TransactGetItemsOutput,
    TransactWriteItemsInput, TransactWriteItemsOutput, UpdateItemInput, UpdateTableInput, UpdateTimeToLiveInput,
    WriteItemOutput,
};
use crate::value::{AttributeValue, Item};

/// Seconds since the Unix epoch, by the system clock.
pub(crate) fn system_now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

/// The backend's clock: the system clock, moved by an offset, or a time a test set. Every time
/// the backend reads (Time to Live, idempotency tokens, point-in-time recovery, creation times)
/// comes from it, so a test can move it instead of waiting.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Clock {
    /// A time a test set: the clock stands still at it.
    frozen: Option<f64>,
    /// Seconds a test moved the running clock by.
    offset: f64,
}

impl Clock {
    /// Seconds since the Unix epoch.
    pub(crate) fn now(&self) -> f64 {
        self.frozen.unwrap_or_else(|| system_now() + self.offset)
    }

    /// Whether a test set or moved the clock.
    fn controlled(&self) -> bool {
        self.frozen.is_some() || self.offset != 0.0
    }
}

/// `length` random lowercase hex digits (ids and ARNs).
pub fn random_hex(length: usize) -> String {
    (0..length).map(|_| char::from_digit(fastrand::u32(0..16), 16).unwrap_or('0')).collect()
}

/// A snapshot of a table taken by `CreateBackup`.
#[derive(Clone, Debug)]
pub(crate) struct Backup {
    details: BackupDetails,
    table: Table,
}

/// A transaction token seen recently.
#[derive(Clone, Debug)]
pub(crate) struct TokenRecord {
    fingerprint: u64,
    /// When the last request with the token that was evaluated was answered. DynamoDB's API reference
    /// says "10 minutes after the first request that uses it is completed", but the time starts
    /// anew when a cancelled request is evaluated again, whether it is cancelled again or applied; the
    /// repeat of an applied one does not (measured in eu-north-1 on 2026-12-23, round 8, window-*).
    at: f64,
    /// What the applied transaction wrote: the table and item size each operation's capacity was
    /// computed from, which a replay with the token is billed for as a transactional read
    /// (`TransactWriteItems`). `None`: every request with the token so far was cancelled.
    applied: Option<Vec<(String, usize)>>,
}

/// How far in the past a TTL may be for DynamoDB to delete the item: five years (of 365 days).
pub(crate) const TTL_MAX_AGE: f64 = 5.0 * 365.0 * 86_400.0;

/// How long a client request token is remembered (10 minutes).
pub(crate) const TOKEN_LIFETIME: f64 = 600.0;

/// Client request tokens of the last [`TOKEN_LIFETIME`] seconds. Expired tokens are forgotten in
/// arrival order, so each transaction does work proportional to what expired, not to every
/// token remembered.
#[derive(Debug, Default)]
pub(crate) struct Tokens {
    records: HashMap<String, TokenRecord>,
    arrivals: VecDeque<(f64, String)>,
}

impl Tokens {
    /// Forgets the tokens that expired at `now`.
    fn expire(&mut self, now: f64) {
        while let Some((at, _)) = self.arrivals.front()
            && now - *at >= TOKEN_LIFETIME
        {
            if let Some((at, token)) = self.arrivals.pop_front()
                && self.records.get(&token).is_some_and(|record| record.at == at)
            {
                self.records.remove(&token);
            }
        }
    }

    /// What a request with `token` meets at `now`: the sizes of the applied transaction it
    /// repeats, or `None` when it is to be evaluated. DynamoDB remembers the token of a
    /// cancelled transaction too: the identical request is evaluated anew (and applied, if its
    /// conditions hold by then), and any other request with the token is refused, as after a
    /// transaction that was applied (measured in eu-north-1 on 2026-12-23: round 7, tok-*, for
    /// `TransactWriteItems` cancelled by a condition; round 8, tok8-*, for one cancelled by a
    /// `TransactionConflict`, and for `ExecuteTransaction`). A request refused for its own content
    /// gets here neither to look for its token nor to record it (tok8-reason-*, tok8-whole-*).
    fn replayed(&mut self, token: &str, fingerprint: u64, now: f64) -> Result<Option<&[(String, usize)]>> {
        self.expire(now);
        // Arrivals are in clock order unless the clock went back: check the age too.
        let Some(record) = self.records.get(token).filter(|record| now - record.at < TOKEN_LIFETIME) else {
            return Ok(None);
        };
        if record.fingerprint != fingerprint {
            return Err(ServiceError::new(
                "IdempotentParameterMismatchException",
                "Specified idempotent token was used with different request parameters within the idempotency window",
            )
            .into());
        }
        Ok(record.applied.as_deref())
    }

    /// Records the answer to a request with `token` that was evaluated ([`Self::replayed`] gave
    /// `None`): `applied` with the sizes it wrote, or cancelled.
    fn record(&mut self, token: String, fingerprint: u64, now: f64, applied: Option<Vec<(String, usize)>>) {
        self.arrivals.push_back((now, token.clone()));
        self.records.insert(token, TokenRecord { fingerprint, at: now, applied });
    }

    /// Records that a `TransactionConflict` cancelled a request with `token`, unless DynamoDB would
    /// have answered it for the token: a transaction that was applied stays so, and the record of
    /// another request is not this one's to change.
    fn conflicted(&mut self, token: String, fingerprint: u64, now: f64) {
        if matches!(self.replayed(&token, fingerprint, now), Ok(None)) {
            self.record(token, fingerprint, now, None);
        }
    }

    fn clear(&mut self) {
        self.records.clear();
        self.arrivals.clear();
    }
}

/// The error of a single write (or read) that meets a transaction on its item.
const CONFLICT: &str = "TransactionConflictException";

/// The operations that a conflict cancels (`TransactionCanceledException`) instead.
const TRANSACTIONS: [&str; 3] = ["TransactGetItems", "TransactWriteItems", "ExecuteTransaction"];

/// What an injected fault does.
#[derive(Clone, Debug, PartialEq)]
pub enum FaultKind {
    /// Fail with this DynamoDB error code and message (e.g. `ProvisionedThroughputExceededException`).
    Error {
        /// Error code.
        code: String,
        /// Message.
        message: String,
    },
    /// Fail with a throttling error (`code`, e.g. `ThrottlingException`) whose `ThrottlingReasons`
    /// are `reasons` (`TableWriteKeyRangeThroughputExceeded`, ...), each naming the fault's
    /// table (its ARN) when it has one.
    Throttled {
        /// Error code.
        code: String,
        /// Message.
        message: String,
        /// Throttling reasons.
        reasons: Vec<String>,
    },
    /// `BatchGetItem` / `BatchWriteItem` return requests unprocessed, and do not write them: those of
    /// the fault's table when it has one (the others are processed), else every request.
    Unprocessed,
    /// Delay the operation.
    Latency(Duration),
    /// Run the operation, then lose its response: the caller sees a transport error (as when a
    /// connection drops), although the operation was applied.
    LoseResponse,
    /// Fail before the request is sent, as when the connection is refused: the caller sees a
    /// transport error that sent nothing, and the operation does not run.
    RefuseConnection,
}

/// What a triggered fault leaves to do once the operation runs.
#[derive(Clone, Debug, Default)]
struct Triggered {
    /// Batch operations return requests unprocessed (nothing of them is written): those of this
    /// table (`Some(Some(table))`), or every one (`Some(None)`).
    unprocessed: Option<Option<String>>,
    /// The operation runs, and its response is lost.
    lose_response: bool,
}

impl Triggered {
    /// The operation's result, or a lost response.
    fn deliver<T>(&self, operation: &'static str, result: Result<T>) -> Result<T> {
        if self.lose_response {
            return Err(Error::Transport {
                operation,
                message: "the connection closed before the response arrived (injected fault)".into(),
                retryable: true,
                sent: true,
            });
        }
        result
    }
}

/// A fault injected into the in-memory backend, for testing retries and error handling.
#[derive(Clone, Debug, PartialEq)]
pub struct Fault {
    /// Operation it applies to (`"PutItem"`, ...); `None` for every operation.
    pub operation: Option<String>,
    /// Table it applies to; `None` for every table.
    pub table: Option<String>,
    /// What happens.
    pub kind: FaultKind,
    /// How many matching calls are affected (at least 1); `None`: every one until the fault is
    /// cancelled or cleared.
    pub times: Option<u32>,
    /// How many matching calls it lets through before it affects one.
    pub after: u32,
}

impl Fault {
    /// A fault of this kind for the next matching call of any operation on any table.
    pub fn new(kind: FaultKind) -> Self {
        Self { operation: None, table: None, kind, times: Some(1), after: 0 }
    }

    /// Checks what the fault names: an operation of the [`Backend`] trait (as the metrics name
    /// them) that can have it, a count of at least 1.
    fn check(&self) -> Result<()> {
        if let Some(operation) = &self.operation
            && !crate::metrics::Operation::ALL.iter().any(|known| known.as_str() == operation)
        {
            return Err(Error::Validation(format!(
                "inject_fault: unknown operation {operation:?}: use a DynamoDB operation name such as \"PutItem\" \
                 (`dynamoxy operations` lists them)"
            )));
        }
        if let Some(operation) = &self.operation {
            if matches!(self.kind, FaultKind::Unprocessed) && !BATCHES.contains(&operation.as_str()) {
                return Err(Error::Validation(format!(
                    "inject_fault: only BatchGetItem and BatchWriteItem return requests unprocessed, not {operation}"
                )));
            }
            if self.table.is_some() && WITHOUT_A_TABLE.contains(&operation.as_str()) {
                return Err(Error::Validation(format!(
                    "inject_fault: a {operation} call names no table, so a fault for a table never affects one: \
                     leave out table"
                )));
            }
        }
        if self.times == Some(0) {
            return Err(Error::Validation(
                "inject_fault: times must be at least 1 (or None for every matching call until cleared)".into(),
            ));
        }
        Ok(())
    }
}

/// The operations that return requests unprocessed ([`FaultKind::Unprocessed`]).
const BATCHES: [&str; 2] = ["BatchGetItem", "BatchWriteItem"];

/// The operations whose requests name no table, but an ARN or nothing: no fault for a table matches.
const WITHOUT_A_TABLE: [&str; 6] =
    ["ListTables", "TagResource", "UntagResource", "ListTagsOfResource", "DescribeBackup", "DeleteBackup"];

/// How far an injected fault got, shared by the backend and the handles of the fault.
#[derive(Debug, Default)]
pub struct FaultProgress {
    triggered: AtomicU32,
    passed: AtomicU32,
    pending: AtomicBool,
}

/// A handle of an injected fault: how many calls it affected, and whether it is still pending.
#[derive(Clone, Debug)]
pub struct FaultHandle {
    fault: Fault,
    progress: Arc<FaultProgress>,
}

impl FaultHandle {
    /// Whether `other` is a handle of the same injected fault.
    pub fn same_fault(&self, other: &FaultHandle) -> bool {
        Arc::ptr_eq(&self.progress, &other.progress)
    }

    /// A number that identifies the injected fault among the pending ones (for hashing).
    pub fn id(&self) -> usize {
        Arc::as_ptr(&self.progress) as usize
    }

    /// The fault.
    pub fn fault(&self) -> &Fault {
        &self.fault
    }

    /// Calls the fault affected so far.
    pub fn triggered(&self) -> u32 {
        self.progress.triggered.load(AtomicOrdering::Relaxed)
    }

    /// Matching calls the fault let through (its `after`) so far.
    pub fn passed(&self) -> u32 {
        self.progress.passed.load(AtomicOrdering::Relaxed)
    }

    /// Whether the fault is waiting for calls: not used up, cancelled or cleared.
    pub fn pending(&self) -> bool {
        self.progress.pending.load(AtomicOrdering::Relaxed)
    }

    /// Calls it will still affect (`None`: every matching call until it is cancelled or cleared);
    /// 0 once it is no longer pending.
    pub fn remaining(&self) -> Option<u32> {
        if !self.pending() {
            return Some(0);
        }
        self.fault.times.map(|times| times.saturating_sub(self.triggered()))
    }
}

/// A fault waiting for calls.
#[derive(Debug)]
struct PendingFault {
    fault: Fault,
    progress: Arc<FaultProgress>,
}

/// Everything the backend stores.
#[derive(Debug)]
pub(crate) struct State {
    tables: BTreeMap<String, Table>,
    backups: BTreeMap<String, Backup>,
    tokens: Tokens,
    faults: Vec<PendingFault>,
    clock: Clock,
    region: String,
    account_id: String,
}

/// DynamoDB's refusal of a read or write of a table that does not exist or is being created.
fn table_not_found() -> Error {
    ServiceError::resource_not_found("Requested resource not found").into()
}

impl State {
    /// A copy of what the state holds (tables, backups, the clock), without what belongs to the
    /// calls made of it: pending faults, and the tokens of transactions, whose ten minutes would
    /// make a restored state depend on how long ago it was copied.
    fn copy(&self) -> State {
        State {
            tables: self.tables.clone(),
            backups: self.backups.clone(),
            tokens: Tokens::default(),
            faults: Vec::new(),
            clock: self.clock,
            region: self.region.clone(),
            account_id: self.account_id.clone(),
        }
    }

    /// Removes every pending fault (their handles report them no longer pending).
    fn clear_faults(&mut self) {
        for pending in self.faults.drain(..) {
            pending.progress.pending.store(false, AtomicOrdering::Relaxed);
        }
    }

    /// The table for a data-plane operation. One still being created is not found, as DynamoDB
    /// answers `PutItem`, `GetItem`, `Query` and `Scan` of it (measured in eu-north-1 on 2026-12-23,
    /// round 4, creating-*); the refusal counts towards its becoming active.
    fn table(&self, name: &str) -> Result<&Table> {
        self.active_table(name).ok_or_else(table_not_found)
    }

    /// [`Self::table`], `None` for a table that does not exist or is still being created. Each
    /// refusal counts, so a call that goes on after one asks once per table.
    fn active_table(&self, name: &str) -> Option<&Table> {
        let table = self.tables.get(name)?;
        let left = table.describes_until_active.get();
        table.describes_until_active.set(left.saturating_sub(1));
        (left == 0).then_some(table)
    }
}

/// The in-memory DynamoDB. Clones share the same data.
#[derive(Clone, Debug)]
pub struct MemoryBackend {
    state: Arc<Mutex<State>>,
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new("us-east-1", "000000000000")
    }
}

impl MemoryBackend {
    /// An empty backend; `region` and `account_id` appear in ARNs.
    pub fn new(region: &str, account_id: &str) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                tables: BTreeMap::new(),
                backups: BTreeMap::new(),
                tokens: Tokens::default(),
                faults: Vec::new(),
                clock: Clock::default(),
                region: region.to_owned(),
                account_id: account_id.to_owned(),
            })),
        }
    }

    /// Adds a fault: after letting `fault.after` matching calls through, it affects the next
    /// `fault.times` ones (every one with `None`). Refuses an operation the backend does not
    /// have and a count of 0, so that a fault never waits for a call that cannot come.
    pub fn inject_fault(&self, fault: Fault) -> Result<FaultHandle> {
        fault.check()?;
        let progress = Arc::new(FaultProgress { pending: AtomicBool::new(true), ..FaultProgress::default() });
        self.state.lock().faults.push(PendingFault { fault: fault.clone(), progress: Arc::clone(&progress) });
        Ok(FaultHandle { fault, progress })
    }

    /// The faults waiting for calls, in the order they were injected (the order they match in).
    pub fn pending_faults(&self) -> Vec<FaultHandle> {
        self.state
            .lock()
            .faults
            .iter()
            .map(|pending| FaultHandle { fault: pending.fault.clone(), progress: Arc::clone(&pending.progress) })
            .collect()
    }

    /// Removes the fault of `handle` if it is pending. Returns whether it was.
    pub fn cancel_fault(&self, handle: &FaultHandle) -> bool {
        let mut state = self.state.lock();
        let Some(position) = state.faults.iter().position(|pending| Arc::ptr_eq(&pending.progress, &handle.progress))
        else {
            return false;
        };
        state.faults.remove(position).progress.pending.store(false, AtomicOrdering::Relaxed);
        true
    }

    /// Sets the backend's clock to `at` (seconds since the Unix epoch), where it stands until it
    /// is set again or moved; `None` returns it to the system clock.
    pub fn set_time(&self, at: Option<f64>) {
        self.state.lock().clock = Clock { frozen: at, offset: 0.0 };
    }

    /// Moves the backend's clock `seconds` forward (backward when negative): a clock set with
    /// [`Self::set_time`] stays still at its new time, the system clock keeps running.
    pub fn advance_time(&self, seconds: f64) {
        let clock = &mut self.state.lock().clock;
        match &mut clock.frozen {
            Some(at) => *at += seconds,
            None => clock.offset += seconds,
        }
    }

    /// The backend's current time (seconds since the Unix epoch).
    pub fn time(&self) -> f64 {
        self.state.lock().clock.now()
    }

    /// Whether a test set or moved the backend's clock (else it is the system clock).
    pub fn time_controlled(&self) -> bool {
        self.state.lock().clock.controlled()
    }

    /// Removes every pending fault.
    pub fn clear_faults(&self) {
        self.state.lock().clear_faults();
    }

    /// Deletes items whose TTL attribute (a number of seconds since the Unix epoch) is at or
    /// before `at` (default: the backend's clock), in tables with TTL enabled. Returns how many were deleted.
    ///
    /// DynamoDB deletes expired items in the background, typically within a few days; tests call
    /// this to make that happen deterministically. Like DynamoDB, it leaves items whose TTL is
    /// more than five years before `at` (`0`, or a date decades ago): "the TTL can't be more than
    /// five years in the past" to be considered for expiry.
    pub fn purge_expired(&self, at: Option<f64>) -> usize {
        let mut state = self.state.lock();
        let current = state.clock.now();
        let at = at.unwrap_or(current);
        let oldest = at - TTL_MAX_AGE;
        let mut deleted = 0;
        for table in state.tables.values_mut() {
            let Some(attribute) = table.ttl_attribute.clone() else { continue };
            let expired: Vec<_> = table
                .items
                .iter()
                .filter(|(_, item)| match item.get(&attribute) {
                    Some(AttributeValue::N(number)) => {
                        number.as_str().parse::<f64>().is_ok_and(|expiry| oldest <= expiry && expiry <= at)
                    }
                    _ => false,
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in expired {
                table.write(&key, None, current);
                deleted += 1;
            }
        }
        deleted
    }

    /// Deletes every item of every table, and every backup, idempotency token and pending fault,
    /// and returns the clock to the system clock.
    /// The tables keep their keys, indexes, capacity, Time to Live and other settings, so tests can
    /// share them and start from empty tables.
    pub fn clear(&self) {
        let mut state = self.state.lock();
        // Back to the system clock: times a test's clock stamped in its future are forgotten, so
        // the next test does not wait for them (an hour after a TTL change, a recovery period).
        let now = system_now();
        for table in state.tables.values_mut() {
            table.clear_items();
            if table.ttl_changed_at.is_some_and(|changed| changed > now) {
                table.ttl_changed_at = None;
            }
            if let Some(pitr) = &mut table.pitr {
                pitr.forget();
                pitr.since = pitr.since.min(now);
            }
        }
        state.backups.clear();
        state.tokens.clear();
        state.clear_faults();
        state.clock = Clock::default();
    }

    /// Creates a table at once: `ACTIVE` with its indexes, and with Time to Live enabled on
    /// `ttl_attribute`. Test setup, without the `CREATING` state that `CreateTable` reports first
    /// (and without faults); the table is checked as `CreateTable` checks it.
    pub fn create_table_active(
        &self,
        input: CreateTableInput,
        ttl_attribute: Option<String>,
    ) -> Result<TableDescription> {
        if ttl_attribute.as_deref() == Some("") {
            return Err(ServiceError::validation("TimeToLiveSpecification AttributeName must not be empty").into());
        }
        let name = input.table_name.clone();
        let mut state = self.state.lock();
        named("CreateTable", admin::create_table(&mut state, input))?;
        let table = state.tables.get_mut(&name).expect("the table was just created");
        table.describes_until_active.set(0);
        table.ttl_attribute = ttl_attribute;
        Ok(table.describe(TableStatus::Active))
    }

    /// Changes the table `name` in place (tests: back-date a change, for one).
    #[cfg(test)]
    pub(crate) fn with_table(&self, name: &str, change: impl FnOnce(&mut table::Table)) {
        change(self.state.lock().tables.get_mut(name).expect("the table exists"));
    }

    /// Deletes every table, backup, idempotency token and pending fault, and returns the clock to
    /// the system clock.
    pub fn reset(&self) {
        let mut state = self.state.lock();
        state.tables.clear();
        state.backups.clear();
        state.tokens.clear();
        state.clear_faults();
        state.clock = Clock::default();
    }

    /// A new backend with a copy of this one's tables (their items, indexes, state, Time to Live,
    /// streams, tags, point-in-time recovery and its history), backups and clock, and its region
    /// and account. Neither sees what is written to the other afterwards. Pending faults and
    /// transaction tokens are not copied.
    #[must_use]
    pub fn snapshot(&self) -> MemoryBackend {
        let copy = self.state.lock().copy();
        MemoryBackend { state: Arc::new(Mutex::new(copy)) }
    }

    /// Replaces everything this backend holds with a copy of what `snapshot` holds
    /// ([`Self::snapshot`] says what that is), at once: an operation runs on the state before it or
    /// on the restored one. Its own pending faults and transaction tokens are forgotten. The
    /// snapshot is unchanged and can be restored again, into several backends too.
    pub fn restore(&self, snapshot: &MemoryBackend) {
        // One lock at a time: two backends restored from each other, or one from itself, would
        // wait for each other otherwise. The copy and the drop of the old state, the slow parts,
        // are made without this backend's lock.
        let copy = snapshot.state.lock().copy();
        let old = {
            let mut state = self.state.lock();
            state.clear_faults();
            std::mem::replace(&mut *state, copy)
        };
        drop(old);
    }

    /// Every item of the table `name`, in the order a `Scan` returns them, for a test to look at:
    /// no page, capacity, fault or table status is involved.
    pub fn items(&self, name: &str) -> Result<Vec<Item>> {
        let state = self.state.lock();
        let table = state.tables.get(name).ok_or_else(|| admin::not_found(name))?;
        Ok(table.items.values().cloned().collect())
    }

    /// Puts `items` into the table `name`: test setup, without requests (and so without faults,
    /// capacity or a limit of 25 items). Each is checked as `PutItem` checks it, and replaces a
    /// stored item with its key. All are written, or none when one of them is refused or two
    /// have the same key; the error names the position.
    pub fn load(&self, name: &str, items: Vec<Item>) -> Result<()> {
        let mut state = self.state.lock();
        let now = state.clock.now();
        let table = state.tables.get_mut(name).ok_or_else(|| admin::not_found(name))?;
        let mut positions = BTreeMap::new();
        for (position, item) in items.iter().enumerate() {
            let checked = table.validate_item(item).and_then(|key| {
                table.check_local_index_size(item, false)?;
                Ok(key)
            });
            let key = checked.map_err(|error| match error {
                Error::Service(mut error) => {
                    error.message = format!("items[{position}]: {}", error.message);
                    Error::Service(error)
                }
                other => other,
            })?;
            if let Some(first) = positions.insert(key, position) {
                return Err(ServiceError::validation(format!(
                    "items[{first}] and items[{position}] have the same key: load each item once"
                ))
                .into());
            }
        }
        let mut items: Vec<Option<Item>> = items.into_iter().map(Some).collect();
        for (key, position) in positions {
            table.write(&key, items[position].take(), now);
        }
        Ok(())
    }

    /// Applies a matching fault: fails or sleeps now, or returns what to do once the operation ran.
    /// A fault for a table matches a call that reads or writes that table, among others. The
    /// transactional operations give the table of each of their operations, in order.
    async fn fault(&self, operation: &'static str, tables: &[&str]) -> Result<Triggered> {
        let triggered = {
            let mut state = self.state.lock();
            // The first matching fault that has let its `after` calls through affects the call;
            // the matching faults before it count the call as one they let through.
            let position = state.faults.iter().position(|pending| {
                let fault = &pending.fault;
                let matches = fault.operation.as_deref().is_none_or(|name| name == operation)
                    && (!matches!(fault.kind, FaultKind::Unprocessed) || BATCHES.contains(&operation))
                    && fault.table.as_deref().is_none_or(|name| tables.contains(&name));
                if !matches {
                    return false;
                }
                if pending.progress.passed.load(AtomicOrdering::Relaxed) < fault.after {
                    pending.progress.passed.fetch_add(1, AtomicOrdering::Relaxed);
                    return false;
                }
                true
            });
            position.map(|position| {
                let pending = &state.faults[position];
                let triggered = pending.progress.triggered.fetch_add(1, AtomicOrdering::Relaxed) + 1;
                let fired = (pending.fault.kind.clone(), pending.fault.table.clone());
                if pending.fault.times.is_some_and(|times| triggered >= times) {
                    state.faults.remove(position).progress.pending.store(false, AtomicOrdering::Relaxed);
                }
                let arn = fired.1.as_ref().and_then(|name| state.tables.get(name)).map(|table| table.arn.clone());
                (fired, arn)
            })
        };
        let Some(((kind, table), arn)) = triggered else { return Ok(Triggered::default()) };
        match kind {
            FaultKind::Throttled { code, message, reasons } => {
                let mut error = ServiceError::new(code, message).with_operation(operation);
                error.throttling_reasons = reasons
                    .into_iter()
                    .map(|reason| crate::error::ThrottlingReason { reason, resource: arn.clone() })
                    .collect();
                Err(error.into())
            }
            FaultKind::Error { code, message } if code == CONFLICT && TRANSACTIONS.contains(&operation) => {
                // A conflict cancels a transaction: the reasons say which operation met it, here the
                // first one on the fault's table.
                let conflicting =
                    table.and_then(|name| tables.iter().position(|other| *other == name)).unwrap_or_default();
                let mut reasons = vec![CancellationReason::none(); tables.len()];
                if let Some(reason) = reasons.get_mut(conflicting) {
                    *reason =
                        CancellationReason { code: "TransactionConflict".into(), message: Some(message), item: None };
                }
                let mut error = ServiceError::transaction_canceled(reasons).with_operation(operation);
                error.status = Some(400);
                Err(error.into())
            }
            FaultKind::Error { code, message } => {
                let mut error = ServiceError::new(code, message).with_operation(operation);
                if error.kind.is_retryable() {
                    error.status = Some(if error.kind == crate::error::ErrorKind::Internal { 500 } else { 400 });
                }
                Err(error.into())
            }
            // Only the requests of the fault's table, when it has one.
            FaultKind::Unprocessed => Ok(Triggered { unprocessed: Some(table), ..Triggered::default() }),
            FaultKind::Latency(delay) => {
                tokio::time::sleep(delay).await;
                Ok(Triggered::default())
            }
            FaultKind::LoseResponse => Ok(Triggered { lose_response: true, ..Triggered::default() }),
            FaultKind::RefuseConnection => Err(Error::Transport {
                operation,
                message: "cannot connect to the in-memory store: connection refused (injected fault)".into(),
                retryable: true,
                sent: false,
            }),
        }
    }
}

impl MemoryBackend {
    /// An injected conflict uses the transaction's token as DynamoDB's does (measured in eu-north-1 on
    /// 2026-12-23, round 8, tok8-conflict-*): the identical request is evaluated, and another refused.
    fn keep_token_of_conflict(&self, error: &Error, token: Option<&String>, fingerprint: impl FnOnce() -> u64) {
        let conflict = error
            .as_service()
            .is_some_and(|error| error.cancellation_reasons.iter().any(|reason| reason.code == "TransactionConflict"));
        if let Some(token) = token.filter(|_| conflict) {
            let mut state = self.state.lock();
            let now = state.clock.now();
            state.tokens.conflicted(token.clone(), fingerprint(), now);
        }
    }
}

fn named<T>(operation: &'static str, result: Result<T>) -> Result<T> {
    result.map_err(|error: Error| error.with_operation(operation))
}

#[async_trait]
impl Backend for MemoryBackend {
    fn name(&self) -> &'static str {
        "memory"
    }

    async fn get_item(&self, input: GetItemInput) -> Result<GetItemOutput> {
        let fault = self.fault("GetItem", &[&input.table_name]).await?;
        fault.deliver("GetItem", named("GetItem", items::get_item(&self.state.lock(), &input)))
    }

    async fn put_item(&self, input: PutItemInput) -> Result<WriteItemOutput> {
        let fault = self.fault("PutItem", &[&input.table_name]).await?;
        fault.deliver("PutItem", named("PutItem", items::put_item(&mut self.state.lock(), input)))
    }

    async fn update_item(&self, input: UpdateItemInput) -> Result<WriteItemOutput> {
        let fault = self.fault("UpdateItem", &[&input.table_name]).await?;
        fault.deliver("UpdateItem", named("UpdateItem", items::update_item(&mut self.state.lock(), input)))
    }

    async fn delete_item(&self, input: DeleteItemInput) -> Result<WriteItemOutput> {
        let fault = self.fault("DeleteItem", &[&input.table_name]).await?;
        fault.deliver("DeleteItem", named("DeleteItem", items::delete_item(&mut self.state.lock(), input)))
    }

    async fn query(&self, input: QueryInput) -> Result<QueryOutput> {
        let fault = self.fault("Query", &[&input.table_name]).await?;
        fault.deliver("Query", named("Query", query::query(&self.state.lock(), &input)))
    }

    async fn scan(&self, input: ScanInput) -> Result<QueryOutput> {
        let fault = self.fault("Scan", &[&input.table_name]).await?;
        fault.deliver("Scan", named("Scan", query::scan(&self.state.lock(), &input)))
    }

    async fn batch_get_item(&self, input: BatchGetItemInput) -> Result<BatchGetItemOutput> {
        let tables: Vec<&str> = input.request_items.keys().map(String::as_str).collect();
        let fault = self.fault("BatchGetItem", &tables).await?;
        let unprocessed = fault.unprocessed.as_ref().map(Option::as_deref);
        fault.deliver(
            "BatchGetItem",
            named("BatchGetItem", batch::batch_get_item(&self.state.lock(), &input, unprocessed)),
        )
    }

    async fn batch_write_item(&self, input: BatchWriteItemInput) -> Result<BatchWriteItemOutput> {
        let tables: Vec<&str> = input.request_items.keys().map(String::as_str).collect();
        let fault = self.fault("BatchWriteItem", &tables).await?;
        let unprocessed = fault.unprocessed.clone();
        fault.deliver(
            "BatchWriteItem",
            named(
                "BatchWriteItem",
                batch::batch_write_item(&mut self.state.lock(), input, unprocessed.as_ref().map(Option::as_deref)),
            ),
        )
    }

    async fn transact_get_items(&self, input: TransactGetItemsInput) -> Result<TransactGetItemsOutput> {
        let tables: Vec<&str> = input.transact_items.iter().map(|get| get.table_name.as_str()).collect();
        let fault = self.fault("TransactGetItems", &tables).await?;
        fault.deliver(
            "TransactGetItems",
            named("TransactGetItems", transact::transact_get_items(&self.state.lock(), &input)),
        )
    }

    async fn transact_write_items(&self, input: TransactWriteItemsInput) -> Result<TransactWriteItemsOutput> {
        let tables: Vec<&str> = input.transact_items.iter().map(|item| item.target().table_name.as_str()).collect();
        let fault = self.fault("TransactWriteItems", &tables).await.inspect_err(|error| {
            self.keep_token_of_conflict(error, input.client_request_token.as_ref(), || transact::fingerprint(&input));
        })?;
        fault.deliver(
            "TransactWriteItems",
            named("TransactWriteItems", transact::transact_write_items(&mut self.state.lock(), input)),
        )
    }

    async fn execute_statement(&self, input: ExecuteStatementInput) -> Result<ExecuteStatementOutput> {
        let tables = partiql::statement_tables([(&input.statement, &input.parameters)]);
        let fault = self.fault("ExecuteStatement", &tables.iter().map(String::as_str).collect::<Vec<_>>()).await?;
        fault.deliver(
            "ExecuteStatement",
            named("ExecuteStatement", partiql::execute_statement(&mut self.state.lock(), &input)),
        )
    }

    async fn batch_execute_statement(&self, input: BatchExecuteStatementInput) -> Result<BatchExecuteStatementOutput> {
        let tables = partiql::statement_tables(
            input.statements.iter().map(|statement| (&statement.statement, &statement.parameters)),
        );
        let fault = self.fault("BatchExecuteStatement", &tables.iter().map(String::as_str).collect::<Vec<_>>()).await?;
        fault.deliver(
            "BatchExecuteStatement",
            named("BatchExecuteStatement", partiql::batch_execute_statement(&mut self.state.lock(), &input)),
        )
    }

    async fn execute_transaction(&self, input: ExecuteTransactionInput) -> Result<ExecuteTransactionOutput> {
        let tables: Vec<String> = input
            .transact_statements
            .iter()
            .map(|statement| {
                partiql::statement_tables([(&statement.statement, &statement.parameters)]).pop().unwrap_or_default()
            })
            .collect();
        let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
        let fault = self.fault("ExecuteTransaction", &tables).await.inspect_err(|error| {
            self.keep_token_of_conflict(error, input.client_request_token.as_ref(), || partiql::fingerprint(&input));
        })?;
        fault.deliver(
            "ExecuteTransaction",
            named("ExecuteTransaction", partiql::execute_transaction(&mut self.state.lock(), &input)),
        )
    }

    async fn create_table(&self, input: CreateTableInput) -> Result<TableDescription> {
        let fault = self.fault("CreateTable", &[&input.table_name]).await?;
        fault.deliver("CreateTable", named("CreateTable", admin::create_table(&mut self.state.lock(), input)))
    }

    async fn delete_table(&self, table_name: &str) -> Result<TableDescription> {
        let fault = self.fault("DeleteTable", &[table_name]).await?;
        fault.deliver("DeleteTable", named("DeleteTable", admin::delete_table(&mut self.state.lock(), table_name)))
    }

    async fn describe_table(&self, table_name: &str) -> Result<TableDescription> {
        let fault = self.fault("DescribeTable", &[table_name]).await?;
        fault
            .deliver("DescribeTable", named("DescribeTable", admin::describe_table(&mut self.state.lock(), table_name)))
    }

    async fn update_table(&self, input: UpdateTableInput) -> Result<TableDescription> {
        let fault = self.fault("UpdateTable", &[&input.table_name]).await?;
        fault.deliver("UpdateTable", named("UpdateTable", admin::update_table(&mut self.state.lock(), input)))
    }

    async fn list_tables(&self, input: ListTablesInput) -> Result<ListTablesOutput> {
        let fault = self.fault("ListTables", &[]).await?;
        fault.deliver("ListTables", named("ListTables", admin::list_tables(&self.state.lock(), &input)))
    }

    async fn update_time_to_live(&self, input: UpdateTimeToLiveInput) -> Result<TimeToLiveDescription> {
        let fault = self.fault("UpdateTimeToLive", &[&input.table_name]).await?;
        fault.deliver(
            "UpdateTimeToLive",
            named("UpdateTimeToLive", admin::update_time_to_live(&mut self.state.lock(), &input)),
        )
    }

    async fn describe_time_to_live(&self, table_name: &str) -> Result<TimeToLiveDescription> {
        let fault = self.fault("DescribeTimeToLive", &[table_name]).await?;
        fault.deliver(
            "DescribeTimeToLive",
            named("DescribeTimeToLive", admin::describe_time_to_live(&self.state.lock(), table_name)),
        )
    }

    async fn tag_resource(&self, resource_arn: &str, tags: BTreeMap<String, String>) -> Result<()> {
        let fault = self.fault("TagResource", &[]).await?;
        fault.deliver(
            "TagResource",
            named("TagResource", admin::tag_resource(&mut self.state.lock(), resource_arn, tags)),
        )
    }

    async fn untag_resource(&self, resource_arn: &str, tag_keys: Vec<String>) -> Result<()> {
        let fault = self.fault("UntagResource", &[]).await?;
        fault.deliver(
            "UntagResource",
            named("UntagResource", admin::untag_resource(&mut self.state.lock(), resource_arn, &tag_keys)),
        )
    }

    async fn list_tags_of_resource(&self, resource_arn: &str, _next_token: Option<String>) -> Result<ListTagsOutput> {
        let fault = self.fault("ListTagsOfResource", &[]).await?;
        fault.deliver(
            "ListTagsOfResource",
            named("ListTagsOfResource", admin::list_tags(&mut self.state.lock(), resource_arn)),
        )
    }

    async fn describe_continuous_backups(&self, table_name: &str) -> Result<ContinuousBackupsDescription> {
        let fault = self.fault("DescribeContinuousBackups", &[table_name]).await?;
        fault.deliver(
            "DescribeContinuousBackups",
            named("DescribeContinuousBackups", admin::describe_continuous_backups(&self.state.lock(), table_name)),
        )
    }

    async fn update_continuous_backups(
        &self,
        table_name: &str,
        enabled: bool,
        recovery_period_in_days: Option<i64>,
    ) -> Result<ContinuousBackupsDescription> {
        let fault = self.fault("UpdateContinuousBackups", &[table_name]).await?;
        fault.deliver(
            "UpdateContinuousBackups",
            named(
                "UpdateContinuousBackups",
                admin::update_continuous_backups(&mut self.state.lock(), table_name, enabled, recovery_period_in_days),
            ),
        )
    }

    async fn create_backup(&self, table_name: &str, backup_name: &str) -> Result<BackupDetails> {
        let fault = self.fault("CreateBackup", &[table_name]).await?;
        fault.deliver(
            "CreateBackup",
            named("CreateBackup", admin::create_backup(&mut self.state.lock(), table_name, backup_name)),
        )
    }

    async fn describe_backup(&self, backup_arn: &str) -> Result<BackupDescription> {
        let fault = self.fault("DescribeBackup", &[]).await?;
        fault.deliver("DescribeBackup", named("DescribeBackup", admin::describe_backup(&self.state.lock(), backup_arn)))
    }

    async fn delete_backup(&self, backup_arn: &str) -> Result<BackupDescription> {
        let fault = self.fault("DeleteBackup", &[]).await?;
        fault.deliver("DeleteBackup", named("DeleteBackup", admin::delete_backup(&mut self.state.lock(), backup_arn)))
    }

    async fn list_backups(&self, input: ListBackupsInput) -> Result<ListBackupsOutput> {
        let tables: Vec<&str> = input.table_name.iter().map(String::as_str).collect();
        let fault = self.fault("ListBackups", &tables).await?;
        fault.deliver("ListBackups", named("ListBackups", admin::list_backups(&self.state.lock(), &input)))
    }

    async fn restore_table_from_backup(&self, input: RestoreTableFromBackupInput) -> Result<TableDescription> {
        let fault = self.fault("RestoreTableFromBackup", &[&input.target_table_name]).await?;
        fault.deliver(
            "RestoreTableFromBackup",
            named("RestoreTableFromBackup", admin::restore_table_from_backup(&mut self.state.lock(), input)),
        )
    }

    async fn restore_table_to_point_in_time(&self, input: RestoreTableToPointInTimeInput) -> Result<TableDescription> {
        let fault = self.fault("RestoreTableToPointInTime", &[&input.target_table_name]).await?;
        fault.deliver(
            "RestoreTableToPointInTime",
            named("RestoreTableToPointInTime", admin::restore_table_to_point_in_time(&mut self.state.lock(), input)),
        )
    }
}
