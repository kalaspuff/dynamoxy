//! Ports: the operations the core needs from DynamoDB, in dynamoxy's own types (SDK types
//! never cross this boundary).
//!
//! * [`memory`]: an in-process DynamoDB with the same semantics, limits, error codes and
//!   messages, for fast deterministic tests (Rust and Python) and for users' tests.
//! * [`aws`]: the real service through the AWS SDK for Rust (also used for DynamoDB-compatible
//!   endpoints such as MiniStack or DynamoDB Local).
//!
//! Adding an operation: add it to [`Backend`], implement it in both adapters, test it against
//! both (`backend/memory/tests.rs`, `tests/emulator.rs`, and the Python integration suite).

pub mod aws;
pub mod memory;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::error::Result;
use crate::types::{
    BackupDescription, BackupDetails, BatchExecuteStatementInput, BatchExecuteStatementOutput, BatchGetItemInput,
    BatchGetItemOutput, BatchWriteItemInput, BatchWriteItemOutput, ContinuousBackupsDescription, CreateTableInput,
    DeleteItemInput, ExecuteStatementInput, ExecuteStatementOutput, ExecuteTransactionInput, ExecuteTransactionOutput,
    GetItemInput, GetItemOutput, ListBackupsInput, ListBackupsOutput, ListTablesInput, ListTablesOutput,
    ListTagsOutput, PutItemInput, QueryInput, QueryOutput, RestoreTableFromBackupInput, RestoreTableToPointInTimeInput,
    ScanInput, TableDescription, TimeToLiveDescription, TransactGetItemsInput, TransactGetItemsOutput,
    TransactWriteItemsInput, TransactWriteItemsOutput, UpdateItemInput, UpdateTableInput, UpdateTimeToLiveInput,
    WriteItemOutput,
};

tokio::task_local! {
    /// The attempt this task runs ([`Attempt::run`]).
    static ATTEMPT: Attempt;
}

/// Whether the request of an attempt was sent.
type Probe = Box<dyn Fn() -> bool + Send>;

/// What a backend told of an attempt.
#[derive(Default)]
struct Progress {
    sent: Option<Probe>,
    /// While the attempt waits for credentials: says which source has not answered.
    waiting: Option<Box<dyn Fn() -> String + Send>>,
    /// Which credentials of the client signed the request.
    credentials: Option<Signed>,
    /// Those that DynamoDB refused for an earlier attempt of the call: it does not sign with them again.
    refused: Option<Signed>,
}

/// Credentials of a client, as [`aws`] counts them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Signed {
    /// Counts the ones that differ.
    pub(crate) number: u64,
    /// Counts the loads that gave credentials: a source may give the same ones again.
    pub(crate) load: u64,
}

/// One attempt of a request, as far as its backend tells what became of it: when the
/// [`crate::Client`] ends an attempt at its time limit, a backend that said the request was not
/// sent yet (it was still connecting, or loading credentials) spares the write an unknown outcome.
#[derive(Clone, Default)]
pub(crate) struct Attempt(Arc<Mutex<Progress>>);

impl Attempt {
    /// The next attempt of a call, after DynamoDB refused `refused`.
    pub(crate) fn after(refused: Option<Signed>) -> Self {
        Self(Arc::new(Mutex::new(Progress { refused, ..Progress::default() })))
    }

    /// Runs `attempt`, whose backend calls [`Self::sending`].
    pub(crate) async fn run<F: Future>(&self, attempt: F) -> F::Output {
        ATTEMPT.scope(self.clone(), attempt).await
    }

    /// For backends: `sent` answers, from now on and also after the attempt was dropped, whether
    /// any of its request may have been sent.
    pub(crate) fn sending(sent: impl Fn() -> bool + Send + 'static) {
        // Without an attempt (a backend used on its own), nobody asks.
        let _ = ATTEMPT.try_with(|attempt| attempt.0.lock().sent = Some(Box::new(sent)));
    }

    /// For backends: the attempt waits for credentials, until [`Self::signs_with`]; `source` says
    /// for messages what they wait for, also after the attempt was dropped.
    pub(crate) fn waits_for_credentials(source: impl Fn() -> String + Send + 'static) {
        let _ = ATTEMPT.try_with(|attempt| attempt.0.lock().waiting = Some(Box::new(source)));
    }

    /// For backends: the attempt has its credentials.
    pub(crate) fn signs_with(credentials: Signed) {
        let _ = ATTEMPT.try_with(|attempt| {
            let mut progress = attempt.0.lock();
            progress.waiting = None;
            progress.credentials = Some(credentials);
        });
    }

    /// For backends: the credentials that this task's attempt was signed with.
    pub(crate) fn signed_with() -> Option<Signed> {
        ATTEMPT.try_with(|attempt| attempt.0.lock().credentials).ok().flatten()
    }

    /// For backends: the credentials that were refused for the call of this task.
    pub(crate) fn refused() -> Option<Signed> {
        ATTEMPT.try_with(|attempt| attempt.0.lock().refused).ok().flatten()
    }

    /// The credentials that the attempt was signed with.
    pub(crate) fn credentials(&self) -> Option<Signed> {
        self.0.lock().credentials
    }

    /// What the attempt waits for, when it is its credentials.
    pub(crate) fn awaited_credentials(&self) -> Option<String> {
        self.0.lock().waiting.as_ref().map(|source| source())
    }

    /// Whether the request may have been sent: yes, unless the backend knows better.
    pub(crate) fn may_have_sent(&self) -> bool {
        self.0.lock().sent.as_ref().is_none_or(|sent| sent())
    }
}

/// Every DynamoDB operation dynamoxy uses.
///
/// Implementations return [`crate::Error::Service`] for errors the service reports (with the
/// DynamoDB error code), and never retry: retries, timeouts, events and metrics are the
/// [`crate::Client`]'s job.
#[async_trait]
pub trait Backend: Send + Sync + std::fmt::Debug {
    /// Short name for diagnostics (`"memory"`, `"aws"`).
    fn name(&self) -> &'static str;

    /// `GetItem`.
    async fn get_item(&self, input: GetItemInput) -> Result<GetItemOutput>;
    /// `PutItem`.
    async fn put_item(&self, input: PutItemInput) -> Result<WriteItemOutput>;
    /// `UpdateItem`.
    async fn update_item(&self, input: UpdateItemInput) -> Result<WriteItemOutput>;
    /// `DeleteItem`.
    async fn delete_item(&self, input: DeleteItemInput) -> Result<WriteItemOutput>;
    /// `Query` (one page).
    async fn query(&self, input: QueryInput) -> Result<QueryOutput>;
    /// `Scan` (one page).
    async fn scan(&self, input: ScanInput) -> Result<QueryOutput>;
    /// `BatchGetItem` (one request: at most 100 keys).
    async fn batch_get_item(&self, input: BatchGetItemInput) -> Result<BatchGetItemOutput>;
    /// `BatchWriteItem` (one request: at most 25 writes).
    async fn batch_write_item(&self, input: BatchWriteItemInput) -> Result<BatchWriteItemOutput>;
    /// `TransactGetItems`.
    async fn transact_get_items(&self, input: TransactGetItemsInput) -> Result<TransactGetItemsOutput>;
    /// `TransactWriteItems`.
    async fn transact_write_items(&self, input: TransactWriteItemsInput) -> Result<TransactWriteItemsOutput>;
    /// `ExecuteStatement` (PartiQL).
    async fn execute_statement(&self, input: ExecuteStatementInput) -> Result<ExecuteStatementOutput>;
    /// `BatchExecuteStatement` (PartiQL).
    async fn batch_execute_statement(&self, input: BatchExecuteStatementInput) -> Result<BatchExecuteStatementOutput>;
    /// `ExecuteTransaction` (PartiQL).
    async fn execute_transaction(&self, input: ExecuteTransactionInput) -> Result<ExecuteTransactionOutput>;

    /// `CreateTable`.
    async fn create_table(&self, input: CreateTableInput) -> Result<TableDescription>;
    /// `DeleteTable`.
    async fn delete_table(&self, table_name: &str) -> Result<TableDescription>;
    /// `DescribeTable`.
    async fn describe_table(&self, table_name: &str) -> Result<TableDescription>;
    /// `UpdateTable`.
    async fn update_table(&self, input: UpdateTableInput) -> Result<TableDescription>;
    /// `ListTables` (one page).
    async fn list_tables(&self, input: ListTablesInput) -> Result<ListTablesOutput>;
    /// `UpdateTimeToLive`; returns the new state.
    async fn update_time_to_live(&self, input: UpdateTimeToLiveInput) -> Result<TimeToLiveDescription>;
    /// `DescribeTimeToLive`.
    async fn describe_time_to_live(&self, table_name: &str) -> Result<TimeToLiveDescription>;
    /// `TagResource`.
    async fn tag_resource(&self, resource_arn: &str, tags: BTreeMap<String, String>) -> Result<()>;
    /// `UntagResource`.
    async fn untag_resource(&self, resource_arn: &str, tag_keys: Vec<String>) -> Result<()>;
    /// `ListTagsOfResource` (one page).
    async fn list_tags_of_resource(&self, resource_arn: &str, next_token: Option<String>) -> Result<ListTagsOutput>;
    /// `DescribeContinuousBackups`.
    async fn describe_continuous_backups(&self, table_name: &str) -> Result<ContinuousBackupsDescription>;
    /// `UpdateContinuousBackups` (point-in-time recovery).
    async fn update_continuous_backups(
        &self,
        table_name: &str,
        enabled: bool,
        recovery_period_in_days: Option<i64>,
    ) -> Result<ContinuousBackupsDescription>;
    /// `CreateBackup`.
    async fn create_backup(&self, table_name: &str, backup_name: &str) -> Result<BackupDetails>;
    /// `DescribeBackup`.
    async fn describe_backup(&self, backup_arn: &str) -> Result<BackupDescription>;
    /// `DeleteBackup`.
    async fn delete_backup(&self, backup_arn: &str) -> Result<BackupDescription>;
    /// `ListBackups` (one page).
    async fn list_backups(&self, input: ListBackupsInput) -> Result<ListBackupsOutput>;
    /// `RestoreTableFromBackup`.
    async fn restore_table_from_backup(&self, input: RestoreTableFromBackupInput) -> Result<TableDescription>;
    /// `RestoreTableToPointInTime`.
    async fn restore_table_to_point_in_time(&self, input: RestoreTableToPointInTimeInput) -> Result<TableDescription>;
}
