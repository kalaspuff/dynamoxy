//! `CoreClient`: the native half of `dynamoxy.Client`, and `MemoryStore`, the in-memory DynamoDB.
//!
//! Every operation returns an awaitable resolving to `(output, stats)`: `output` is a dict shaped
//! like the DynamoDB response (snake_case keys, plain Python values) and `stats` is
//! `(attempts, throttles, requests, duration_seconds)`. Errors carry `.attempts`, `.throttles`,
//! `.requests` and `.duration`.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use dynamoxy_core::backend::memory::{Fault, FaultHandle, FaultKind, MemoryBackend};
use dynamoxy_core::events::{Event, EventKind};
use dynamoxy_core::metrics::LATENCY_BUCKETS_MS;
use dynamoxy_core::types::*;
use dynamoxy_core::{Call, Client, ClientConfig, Item};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString};
use pythonize::depythonize;

use crate::convert::{
    ItemsInSteps, PyItem, PyStrMap, PyValueList, PyValues, as_dict, backup_description, backup_details, backup_summary,
    capacities, collection_metrics, collection_metrics_map, continuous_backups, items_to_py, keys_and_attributes,
    members, optional_capacity, optional_item, py_to_item, py_to_named_item, stats, table_description, ttl_to_py,
    write_request_to_py,
};
use crate::errors::{ConfigurationError, ShutdownError, ValidationError, call_error_in, error_in, to_py_err};
use crate::runtime::{Deferred, future_into_py, future_into_py_in, future_into_py_inline};

/// Parses a DynamoDB string constant (`"ALL_OLD"`, ...), naming the allowed values on error.
macro_rules! constant {
    ($value:expr, $type:ty, $name:literal) => {{
        let value: &str = $value;
        <$type>::parse(value).ok_or_else(|| {
            let allowed: Vec<&str> = <$type>::ALL.iter().map(|constant| constant.as_str()).collect();
            ValidationError::new_err(format!("{} must be one of {}, got {:?}", $name, allowed.join(", "), value))
        })
    }};
}

fn optional_constant<T>(value: Option<&str>, parse: impl FnOnce(&str) -> PyResult<T>) -> PyResult<Option<T>> {
    value.map(parse).transpose()
}

/// A duration in seconds, non-negative; longer than [`dynamoxy_core::config::MAX_DURATION`] (about 31 years) is capped.
fn duration(seconds: f64, name: &str) -> PyResult<Duration> {
    if seconds.is_nan() || seconds < 0.0 {
        return Err(ValidationError::new_err(format!(
            "{name} must be a non-negative number of seconds, got {seconds}"
        )));
    }
    Ok(dynamoxy_core::config::duration(seconds))
}

fn names(names: Option<PyStrMap>) -> BTreeMap<String, String> {
    names.map(|names| names.0).unwrap_or_default()
}

fn values(values: Option<PyValues>) -> BTreeMap<String, dynamoxy_core::AttributeValue> {
    values.map(|values| values.0).unwrap_or_default()
}

/// The outcome of a finished call: `(output, stats)` or the exception (with `.attempts`,
/// `.duration`), converted to Python on the event loop's thread.
fn finish<T: Send + 'static>(
    call: Call<T>,
    convert: impl for<'py> FnOnce(Python<'py>, T) -> PyResult<Py<PyAny>> + Send + 'static,
) -> Deferred {
    let call_stats = call.stats;
    Deferred::new(move |py| match call.result {
        Ok(output) => (convert(py, output)?, stats(&call_stats)).into_py_any(py),
        Err(error) => Err(call_error_in(py, error, &call_stats)),
    })
}

/// [`finish`] for outputs that hold lists of items: `lists` takes them out of the output, and
/// they are converted in steps (see [`Deferred::in_steps`]) before `convert` builds the rest
/// with the converted lists, in the same order.
fn finish_in_steps<T: Send + 'static>(
    call: Call<T>,
    lists: impl FnOnce(&mut T) -> Vec<Vec<Item>>,
    convert: impl for<'py> FnOnce(Python<'py>, Vec<Bound<'py, PyList>>, T) -> PyResult<Py<PyAny>> + Send + 'static,
) -> Deferred {
    let call_stats = call.stats;
    let mut output = match call.result {
        Ok(output) => output,
        Err(error) => return Deferred::new(move |py| Err(call_error_in(py, error, &call_stats))),
    };
    let mut items = ItemsInSteps::new(lists(&mut output));
    let mut rest = Some((output, convert));
    Deferred::in_steps(move |py: Python<'_>, deadline: Instant| {
        let lists = match items.step(py, deadline) {
            Ok(Some(lists)) => lists,
            Ok(None) => return None,
            Err(error) => return Some(Err(error)),
        };
        let (output, convert) = rest.take()?;
        Some(convert(py, lists, output).and_then(|value| (value, stats(&call_stats)).into_py_any(py)))
    })
}

/// The error that left requests of a managed batch unprocessed, as an exception object, or `None`.
fn batch_error(py: Python<'_>, error: Option<dynamoxy_core::Error>) -> Bound<'_, PyAny> {
    match error {
        Some(error) => error_in(py, error).into_value(py).into_bound(py).into_any(),
        None => py.None().into_bound(py),
    }
}

/// A dict of output fields (the keys are interned: `intern!(py, "items")`).
fn dict<'py>(py: Python<'py>, entries: &[(&Bound<'py, PyString>, Bound<'py, PyAny>)]) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    for (key, value) in entries {
        dict.set_item(*key, value)?;
    }
    Ok(dict.into_any().unbind())
}

fn write_output(py: Python<'_>, output: WriteItemOutput) -> PyResult<Py<PyAny>> {
    dict(
        py,
        &[
            (intern!(py, "attributes"), optional_item(py, output.attributes.as_ref())?),
            (intern!(py, "consumed_capacity"), optional_capacity(py, output.consumed_capacity.as_ref())?),
            (intern!(py, "item_collection_metrics"), collection_metrics(py, output.item_collection_metrics.as_ref())?),
        ],
    )
}

/// A `Query` or `Scan` page, its items converted in steps.
fn finish_query(call: Call<QueryOutput>) -> Deferred {
    finish_in_steps(call, |output| vec![std::mem::take(&mut output.items)], query_output)
}

fn query_output(py: Python<'_>, mut lists: Vec<Bound<'_, PyList>>, output: QueryOutput) -> PyResult<Py<PyAny>> {
    let items = lists.pop().unwrap_or_else(|| PyList::empty(py));
    dict(
        py,
        &[
            (intern!(py, "items"), items.into_any()),
            (intern!(py, "count"), output.count.into_pyobject(py)?.into_any()),
            (intern!(py, "scanned_count"), output.scanned_count.into_pyobject(py)?.into_any()),
            (intern!(py, "last_evaluated_key"), optional_item(py, output.last_evaluated_key.as_ref())?),
            (intern!(py, "consumed_capacity"), optional_capacity(py, output.consumed_capacity.as_ref())?),
        ],
    )
}

fn table_output(py: Python<'_>, output: TableDescription) -> PyResult<Py<PyAny>> {
    Ok(table_description(py, &output)?.into_any().unbind())
}

fn key_schema(value: (String, Option<String>)) -> KeySchema {
    KeySchema { partition_key: value.0, sort_key: value.1 }
}

fn projection(value: (String, Vec<String>)) -> PyResult<Projection> {
    Ok(Projection {
        projection_type: constant!(&value.0, ProjectionType, "projection type")?,
        non_key_attributes: value.1,
    })
}

fn throughput(value: Option<(i64, i64)>) -> Option<ProvisionedThroughput> {
    value.map(|(read, write)| ProvisionedThroughput { read_capacity_units: read, write_capacity_units: write })
}

fn on_demand(value: Option<(Option<i64>, Option<i64>)>) -> Option<OnDemandThroughput> {
    value.map(|(read, write)| OnDemandThroughput { max_read_request_units: read, max_write_request_units: write })
}

fn stream(value: Option<(bool, Option<String>)>) -> PyResult<Option<StreamSpecification>> {
    value
        .map(|(enabled, view)| {
            Ok(StreamSpecification {
                enabled,
                view_type: optional_constant(view.as_deref(), |view| {
                    constant!(view, StreamViewType, "stream view type")
                })?,
            })
        })
        .transpose()
}

fn sse(value: Option<(bool, Option<String>, Option<String>)>) -> Option<SseSpecification> {
    value.map(|(enabled, sse_type, kms_master_key_id)| SseSpecification { enabled, sse_type, kms_master_key_id })
}

/// A global secondary index given as a dict (`index_name`, `key_schema`, `projection`, ...).
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct GlobalIndexArg {
    index_name: String,
    key_schema: (String, Option<String>),
    projection: (String, Vec<String>),
    #[pyo3(default)]
    provisioned_throughput: Option<(i64, i64)>,
    #[pyo3(default)]
    on_demand_throughput: Option<(Option<i64>, Option<i64>)>,
}

impl GlobalIndexArg {
    fn into_core(self) -> PyResult<GlobalSecondaryIndex> {
        Ok(GlobalSecondaryIndex {
            index_name: self.index_name,
            key_schema: key_schema(self.key_schema),
            projection: projection(self.projection)?,
            provisioned_throughput: throughput(self.provisioned_throughput),
            on_demand_throughput: on_demand(self.on_demand_throughput),
        })
    }
}

/// A local secondary index given as a dict.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct LocalIndexArg {
    index_name: String,
    key_schema: (String, Option<String>),
    projection: (String, Vec<String>),
}

/// `value` converted to an argument struct of a native call.
///
/// `#[derive(FromPyObject)]` wraps the error of a field in a `TypeError` ("failed to extract
/// field TransactWriteArg.item"), and so does PyO3's extraction of a function's arguments: a value
/// the core refuses inside an operation of a transaction, a batch or a PartiQL statement would
/// raise `TypeError` where the same value in a `put_item` raises `ValidationError`. The
/// `ValidationError` among the causes is raised instead; other errors stay as PyO3 reports them.
fn extract_arg<'py, T>(value: &Bound<'py, PyAny>, name: &str) -> PyResult<T>
where
    T: pyo3::conversion::FromPyObjectOwned<'py>,
{
    value.extract::<T>().map_err(Into::into).map_err(|error: PyErr| {
        let py = value.py();
        let mut current = Some(error.clone_ref(py));
        while let Some(cause) = current {
            if cause.is_instance_of::<ValidationError>(py) {
                return cause;
            }
            current = cause.cause(py);
        }
        let wrapped = PyTypeError::new_err(format!("argument '{name}': {}", error.value(py)));
        wrapped.set_cause(py, Some(error));
        wrapped
    })
}

/// One statement of `batch_execute_statement` / `execute_transaction`.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct StatementArg {
    statement: String,
    #[pyo3(default)]
    parameters: Option<PyValueList>,
    #[pyo3(default)]
    consistent_read: Option<bool>,
    #[pyo3(default)]
    return_values_on_condition_check_failure: Option<String>,
}

impl StatementArg {
    fn into_core(self) -> PyResult<ParameterizedStatement> {
        Ok(ParameterizedStatement {
            statement: self.statement,
            parameters: self.parameters.map(|parameters| parameters.0).unwrap_or_default(),
            consistent_read: self.consistent_read.unwrap_or(false),
            return_values_on_condition_check_failure: optional_constant(
                self.return_values_on_condition_check_failure.as_deref(),
                |value| {
                    constant!(value, ReturnValuesOnConditionCheckFailure, "return_values_on_condition_check_failure")
                },
            )?
            .unwrap_or_default(),
        })
    }
}

/// One read of `transact_get_items`.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct TransactGetArg {
    table_name: String,
    key: PyItem,
    #[pyo3(default)]
    projection_expression: Option<String>,
    #[pyo3(default)]
    expression_attribute_names: Option<PyStrMap>,
}

/// One operation of `transact_write_items` (`kind` is put, update, delete or condition_check).
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct TransactWriteArg {
    kind: String,
    table_name: String,
    #[pyo3(default)]
    item: Option<PyItem>,
    #[pyo3(default)]
    key: Option<PyItem>,
    #[pyo3(default)]
    update_expression: Option<String>,
    #[pyo3(default)]
    condition_expression: Option<String>,
    #[pyo3(default)]
    expression_attribute_names: Option<PyStrMap>,
    #[pyo3(default)]
    expression_attribute_values: Option<PyValues>,
    #[pyo3(default)]
    return_values_on_condition_check_failure: Option<String>,
}

impl TransactWriteArg {
    fn into_core(self, position: usize) -> PyResult<TransactWriteItem> {
        let target = TransactTarget {
            table_name: self.table_name,
            condition_expression: self.condition_expression,
            expression_attribute_names: names(self.expression_attribute_names),
            expression_attribute_values: values(self.expression_attribute_values),
            return_values_on_condition_check_failure: optional_constant(
                self.return_values_on_condition_check_failure.as_deref(),
                |value| {
                    constant!(value, ReturnValuesOnConditionCheckFailure, "return_values_on_condition_check_failure")
                },
            )?
            .unwrap_or_default(),
        };
        let missing = |field: &str| {
            ValidationError::new_err(format!("transaction operation {position} ({}) needs `{field}`", self.kind))
        };
        Ok(match self.kind.as_str() {
            "put" => TransactWriteItem::Put { target, item: self.item.ok_or_else(|| missing("item"))?.0 },
            "delete" => TransactWriteItem::Delete { target, key: self.key.ok_or_else(|| missing("key"))?.0 },
            "condition_check" => {
                TransactWriteItem::ConditionCheck { target, key: self.key.ok_or_else(|| missing("key"))?.0 }
            }
            "update" => TransactWriteItem::Update {
                key: self.key.ok_or_else(|| missing("key"))?.0,
                update_expression: self.update_expression.clone().ok_or_else(|| missing("update_expression"))?,
                target,
            },
            other => {
                return Err(ValidationError::new_err(format!(
                    "transaction operation {position}: kind must be put, update, delete or condition_check, got {other:?}"
                )));
            }
        })
    }
}

/// Keys of one table for `batch_get_item` / `batch_get`.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct KeysArg {
    keys: Vec<PyItem>,
    #[pyo3(default)]
    consistent_read: Option<bool>,
    #[pyo3(default)]
    projection_expression: Option<String>,
    #[pyo3(default)]
    expression_attribute_names: Option<PyStrMap>,
}

impl KeysArg {
    fn into_core(self) -> KeysAndAttributes {
        KeysAndAttributes {
            keys: self.keys.into_iter().map(|key| key.0).collect(),
            consistent_read: self.consistent_read.unwrap_or(false),
            projection_expression: self.projection_expression,
            expression_attribute_names: names(self.expression_attribute_names),
        }
    }
}

fn write_request(kind: &str, item: &Bound<'_, PyAny>) -> PyResult<WriteRequest> {
    match kind {
        "put" => Ok(WriteRequest::Put(py_to_item(item, "item")?)),
        "delete" => Ok(WriteRequest::Delete(py_to_item(item, "key")?)),
        other => {
            Err(ValidationError::new_err(format!("batch write requests are \"put\" or \"delete\", got {other:?}")))
        }
    }
}

/// The items of each table of a `BatchGetItem` answer, taken out (to convert in steps).
fn take_responses(responses: &mut BTreeMap<String, Vec<Item>>) -> Vec<Vec<Item>> {
    responses.values_mut().map(std::mem::take).collect()
}

/// Tables with their converted items (in the order of [`take_responses`]).
fn responses_dict<'py>(
    py: Python<'py>,
    tables: &BTreeMap<String, Vec<Item>>,
    lists: Vec<Bound<'py, PyList>>,
) -> PyResult<Bound<'py, PyDict>> {
    let responses = PyDict::new(py);
    for (table, items) in tables.keys().zip(lists) {
        responses.set_item(table, items)?;
    }
    Ok(responses)
}

fn batch_get_output(py: Python<'_>, lists: Vec<Bound<'_, PyList>>, output: BatchGetItemOutput) -> PyResult<Py<PyAny>> {
    let responses = responses_dict(py, &output.responses, lists)?;
    let unprocessed = PyDict::new(py);
    for (table, keys) in &output.unprocessed_keys {
        unprocessed.set_item(table, keys_and_attributes(py, keys)?)?;
    }
    dict(
        py,
        &[
            (intern!(py, "responses"), responses.into_any()),
            (intern!(py, "unprocessed_keys"), unprocessed.into_any()),
            (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
        ],
    )
}

fn events_to_py(py: Python<'_>, events: Vec<Event>) -> PyResult<Bound<'_, PyList>> {
    let list = PyList::empty(py);
    for event in events {
        let fields = PyDict::new(py);
        for (name, value) in &event.fields {
            fields.set_item(name, value)?;
        }
        list.append((event.kind.as_str(), event.message, fields))?;
    }
    Ok(list)
}

/// The in-memory DynamoDB behind `memory` clients. Clients created with the same store share
/// their tables; the store also controls test faults and Time to Live deletion.
#[pyclass(name = "MemoryStore", module = "dynamoxy._core", frozen)]
pub struct PyMemoryStore {
    backend: MemoryBackend,
}

#[pymethods]
impl PyMemoryStore {
    /// An empty store. `region` and `account_id` appear in ARNs.
    #[new]
    #[pyo3(signature = (*, region = "us-east-1", account_id = "000000000000"))]
    fn new(region: &str, account_id: &str) -> Self {
        Self { backend: MemoryBackend::new(region, account_id) }
    }

    /// After letting `after` matching calls through, makes the next `times` ones (every one
    /// with `None`) fail, return unprocessed batch items, wait, or run and lose their response,
    /// or fail before sending (a refused connection). An error can carry `throttling_reasons`,
    /// which name the fault's table (its ARN) when it has one. Returns the fault's handle;
    /// mistakes in the arguments raise `ValueError` and store nothing.
    #[pyo3(signature = (*, operation = None, table = None, error_code = None, message = None, unprocessed = false, latency = None, lose_response = false, refuse_connection = false, times = Some(1), after = 0, throttling_reasons = None))]
    #[allow(clippy::too_many_arguments)]
    fn inject_fault(
        &self,
        operation: Option<String>,
        table: Option<String>,
        error_code: Option<String>,
        message: Option<String>,
        unprocessed: bool,
        latency: Option<f64>,
        lose_response: bool,
        refuse_connection: bool,
        times: Option<i64>,
        after: i64,
        throttling_reasons: Option<Vec<String>>,
    ) -> PyResult<PyFault> {
        if throttling_reasons.is_some() && error_code.is_none() {
            return Err(PyValueError::new_err("inject_fault takes throttling_reasons only with error=..."));
        }
        let times = match times {
            None => None,
            Some(times) => Some(u32::try_from(times).ok().filter(|times| *times >= 1).ok_or_else(|| {
                PyValueError::new_err(format!(
                    "inject_fault: times must be at least 1 (or None for every matching call until cleared), not {times}"
                ))
            })?),
        };
        let after = u32::try_from(after).map_err(|_| {
            PyValueError::new_err(format!(
                "inject_fault: after must be 0 or more matching calls to let through, not {after}"
            ))
        })?;
        let kind = match (error_code, unprocessed, latency, lose_response, refuse_connection) {
            (Some(code), false, None, false, false) => {
                let message = message.unwrap_or_else(|| format!("injected {code}"));
                match throttling_reasons {
                    Some(reasons) => FaultKind::Throttled { code, message, reasons },
                    None => FaultKind::Error { message, code },
                }
            }
            (None, true, None, false, false) => FaultKind::Unprocessed,
            (None, false, Some(seconds), false, false) => {
                FaultKind::Latency(duration(seconds, "latency").map_err(|_| {
                    PyValueError::new_err(format!(
                        "inject_fault: latency must be a non-negative number of seconds, not {seconds}"
                    ))
                })?)
            }
            (None, false, None, true, false) => FaultKind::LoseResponse,
            (None, false, None, false, true) => FaultKind::RefuseConnection,
            _ => {
                return Err(PyValueError::new_err(
                    "inject_fault needs exactly one of error=..., unprocessed=True, latency=..., lose_response=True \
                     or refuse_connection=True",
                ));
            }
        };
        let handle = self
            .backend
            .inject_fault(Fault { operation, table, kind, times, after })
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(PyFault { backend: self.backend.clone(), handle })
    }

    /// The faults waiting for calls, in the order they match in.
    fn pending_faults(&self) -> Vec<PyFault> {
        self.backend
            .pending_faults()
            .into_iter()
            .map(|handle| PyFault { backend: self.backend.clone(), handle })
            .collect()
    }

    /// Removes every pending fault.
    fn clear_faults(&self) {
        self.backend.clear_faults();
    }

    /// Sets the store's clock to `at` (seconds since the epoch), where it stands until it is set
    /// again or moved; `None` returns it to the system clock. Time to Live purges, idempotency
    /// tokens, point-in-time recovery and creation times read it.
    #[pyo3(signature = (at))]
    fn set_time(&self, at: Option<f64>) -> PyResult<()> {
        if at.is_some_and(|at| !at.is_finite() || at < 0.0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "set_time takes seconds since the epoch (a finite number, 0 or more), or None",
            ));
        }
        self.backend.set_time(at);
        Ok(())
    }

    /// Moves the store's clock `seconds` forward (backward when negative).
    fn advance_time(&self, seconds: f64) -> PyResult<()> {
        if !seconds.is_finite() {
            return Err(pyo3::exceptions::PyValueError::new_err("advance_time takes a finite number of seconds"));
        }
        self.backend.advance_time(seconds);
        Ok(())
    }

    /// The store's current time (seconds since the epoch).
    fn time(&self) -> f64 {
        self.backend.time()
    }

    /// Whether the store's clock was set or moved (else it is the system clock).
    #[getter]
    fn time_controlled(&self) -> bool {
        self.backend.time_controlled()
    }

    /// Deletes items whose TTL attribute is at or before `at` (seconds since the epoch; default
    /// now) in tables with TTL enabled. Returns how many were deleted.
    #[pyo3(signature = (at = None))]
    fn purge_expired(&self, py: Python<'_>, at: Option<f64>) -> usize {
        py.detach(|| self.backend.purge_expired(at))
    }

    /// Deletes every table, backup, idempotency token and pending fault, and returns the clock to
    /// the system clock.
    fn reset(&self) {
        self.backend.reset();
    }

    /// Deletes every item of every table, and every backup, idempotency token and pending fault,
    /// and returns the clock to the system clock; the tables keep their keys, indexes and settings.
    fn clear(&self) {
        self.backend.clear();
    }

    /// Every item of the table (its physical name) as it is stored, guard items included, in the
    /// order a scan returns them.
    fn items<'py>(&self, py: Python<'py>, table: &str) -> PyResult<Bound<'py, PyList>> {
        let items = py.detach(|| self.backend.items(table)).map_err(|error| error_in(py, error))?;
        items_to_py(py, &items)
    }

    /// Puts raw items into the table (its physical name) at once, checked as `PutItem` checks
    /// them: all of them, or none when one is refused. An item replaces the stored one with its key.
    fn load(&self, py: Python<'_>, table: &str, items: &Bound<'_, PyAny>) -> PyResult<()> {
        if items.is_instance_of::<PyDict>() || items.is_instance_of::<PyString>() {
            return Err(PyTypeError::new_err("load takes a list of items (dicts), not one item"));
        }
        let items = items
            .try_iter()?
            .enumerate()
            .map(|(position, item)| py_to_named_item(&item?, &format!("items[{position}]")))
            .collect::<PyResult<Vec<Item>>>()?;
        py.detach(|| self.backend.load(table, items)).map_err(|error| error_in(py, error))
    }

    /// An independent copy of the store: its tables with everything they hold and their
    /// settings, its backups and its clock, without pending faults and idempotency tokens.
    fn snapshot(&self, py: Python<'_>) -> Self {
        Self { backend: py.detach(|| self.backend.snapshot()) }
    }

    /// Replaces everything the store holds with a copy of what `snapshot` holds, at once; pending
    /// faults and idempotency tokens are dropped. Clients of the store go on with the restored data.
    fn restore(&self, py: Python<'_>, snapshot: &Self) {
        py.detach(|| self.backend.restore(&snapshot.backend));
    }

    /// `copy.copy(store)`: `snapshot()`.
    fn __copy__(&self, py: Python<'_>) -> Self {
        self.snapshot(py)
    }

    /// `copy.deepcopy(store)`: `snapshot()`.
    fn __deepcopy__(&self, py: Python<'_>, _memo: &Bound<'_, PyAny>) -> Self {
        self.snapshot(py)
    }

    /// Creates a table at once, without awaiting: `ACTIVE` with its indexes, and with Time to
    /// Live enabled on `ttl_attribute`. It takes `CreateTable`'s arguments, like
    /// `CoreClient.create_table`, and returns the table's description.
    #[pyo3(signature = (table_name, *, attribute_definitions, key_schema, local_secondary_indexes = Vec::new(), global_secondary_indexes = Vec::new(), billing_mode = "PAY_PER_REQUEST", provisioned_throughput = None, on_demand_throughput = None, stream_specification = None, sse_specification = None, tags = PyStrMap::default(), table_class = None, deletion_protection_enabled = false, ttl_attribute = None))]
    #[allow(clippy::too_many_arguments)]
    fn create_table(
        &self,
        py: Python<'_>,
        table_name: String,
        attribute_definitions: Vec<(String, String)>,
        key_schema: (String, Option<String>),
        local_secondary_indexes: Vec<LocalIndexArg>,
        global_secondary_indexes: Vec<GlobalIndexArg>,
        billing_mode: &str,
        provisioned_throughput: Option<(i64, i64)>,
        on_demand_throughput: Option<(Option<i64>, Option<i64>)>,
        stream_specification: Option<(bool, Option<String>)>,
        sse_specification: Option<(bool, Option<String>, Option<String>)>,
        tags: PyStrMap,
        table_class: Option<&str>,
        deletion_protection_enabled: bool,
        ttl_attribute: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let input = create_table_input(
            table_name,
            attribute_definitions,
            key_schema,
            local_secondary_indexes,
            global_secondary_indexes,
            billing_mode,
            provisioned_throughput,
            on_demand_throughput,
            stream_specification,
            sse_specification,
            tags,
            table_class,
            deletion_protection_enabled,
        )?;
        let description =
            self.backend.create_table_active(input, ttl_attribute).map_err(|error| error_in(py, error))?;
        table_output(py, description)
    }
}

/// An injected fault of a `MemoryStore`: what it does, how many calls it affected, and whether it
/// is still waiting for calls.
#[pyclass(name = "Fault", module = "dynamoxy._core", frozen)]
pub struct PyFault {
    backend: MemoryBackend,
    handle: FaultHandle,
}

#[pymethods]
impl PyFault {
    /// The operation it applies to (`None`: every operation).
    #[getter]
    fn operation(&self) -> Option<String> {
        self.handle.fault().operation.clone()
    }

    /// The physical table it applies to (`None`: every table).
    #[getter]
    fn table(&self) -> Option<String> {
        self.handle.fault().table.clone()
    }

    /// What it does: `"error"`, `"unprocessed"`, `"latency"`, `"lose_response"` or
    /// `"refuse_connection"`.
    #[getter]
    fn kind(&self) -> &'static str {
        match self.handle.fault().kind {
            FaultKind::Error { .. } | FaultKind::Throttled { .. } => "error",
            FaultKind::Unprocessed => "unprocessed",
            FaultKind::Latency(_) => "latency",
            FaultKind::LoseResponse => "lose_response",
            FaultKind::RefuseConnection => "refuse_connection",
        }
    }

    /// The DynamoDB error code of an error fault.
    #[getter]
    fn error_code(&self) -> Option<String> {
        match &self.handle.fault().kind {
            FaultKind::Error { code, .. } | FaultKind::Throttled { code, .. } => Some(code.clone()),
            _ => None,
        }
    }

    /// How many matching calls it affects (`None`: every one until it is cancelled or cleared).
    #[getter]
    fn times(&self) -> Option<u32> {
        self.handle.fault().times
    }

    /// How many matching calls it lets through before it affects one.
    #[getter]
    fn after(&self) -> u32 {
        self.handle.fault().after
    }

    /// Calls it affected so far.
    #[getter]
    fn triggered(&self) -> u32 {
        self.handle.triggered()
    }

    /// Matching calls it let through so far (at most `after`).
    #[getter]
    fn passed(&self) -> u32 {
        self.handle.passed()
    }

    /// Calls it will still affect (`None`: every matching call until it is cancelled or
    /// cleared); 0 once it is no longer pending.
    #[getter]
    fn remaining(&self) -> Option<u32> {
        self.handle.remaining()
    }

    /// Whether it still waits for calls: not used up, cancelled or cleared.
    #[getter]
    fn pending(&self) -> bool {
        self.handle.pending()
    }

    /// Removes the fault if it is pending. Returns whether it was.
    fn cancel(&self) -> bool {
        self.backend.cancel_fault(&self.handle)
    }

    /// Handles are equal when they are handles of the same injected fault (`inject_fault`'s
    /// and `pending_faults`'), whatever its progress.
    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        other.cast::<PyFault>().is_ok_and(|other| self.handle.same_fault(&other.get().handle))
    }

    fn __hash__(&self) -> u64 {
        self.handle.id() as u64
    }

    fn __repr__(&self) -> String {
        let fault = self.handle.fault();
        let mut parts = vec![format!("kind={:?}", self.kind())];
        if let Some(code) = self.error_code() {
            parts.push(format!("error_code={code:?}"));
        }
        if let Some(operation) = &fault.operation {
            parts.push(format!("operation={operation:?}"));
        }
        if let Some(table) = &fault.table {
            parts.push(format!("table={table:?}"));
        }
        parts.push(match fault.times {
            Some(times) => format!("times={times}"),
            None => "times=None".into(),
        });
        if fault.after > 0 {
            parts.push(format!("after={}", fault.after));
        }
        parts.push(format!("triggered={}", self.handle.triggered()));
        parts.push(format!("pending={}", if self.handle.pending() { "True" } else { "False" }));
        format!("Fault({})", parts.join(", "))
    }
}

/// The `CreateTableInput` of `CreateTable`'s arguments (of `CoreClient.create_table` and
/// `MemoryStore.create_table`).
#[allow(clippy::too_many_arguments)]
fn create_table_input(
    table_name: String,
    attribute_definitions: Vec<(String, String)>,
    key_schema: (String, Option<String>),
    local_secondary_indexes: Vec<LocalIndexArg>,
    global_secondary_indexes: Vec<GlobalIndexArg>,
    billing_mode: &str,
    provisioned_throughput: Option<(i64, i64)>,
    on_demand_throughput: Option<(Option<i64>, Option<i64>)>,
    stream_specification: Option<(bool, Option<String>)>,
    sse_specification: Option<(bool, Option<String>, Option<String>)>,
    tags: PyStrMap,
    table_class: Option<&str>,
    deletion_protection_enabled: bool,
) -> PyResult<CreateTableInput> {
    Ok(CreateTableInput {
        table_name,
        attribute_definitions: attribute_definitions
            .into_iter()
            .map(|(name, kind)| {
                Ok(AttributeDefinition { name, attribute_type: constant!(&kind, ScalarType, "attribute type")? })
            })
            .collect::<PyResult<_>>()?,
        key_schema: self::key_schema(key_schema),
        local_secondary_indexes: local_secondary_indexes
            .into_iter()
            .map(|index| {
                Ok(LocalSecondaryIndex {
                    index_name: index.index_name,
                    key_schema: self::key_schema(index.key_schema),
                    projection: projection(index.projection)?,
                })
            })
            .collect::<PyResult<_>>()?,
        global_secondary_indexes: global_secondary_indexes
            .into_iter()
            .map(GlobalIndexArg::into_core)
            .collect::<PyResult<_>>()?,
        billing_mode: constant!(billing_mode, BillingMode, "billing_mode")?,
        provisioned_throughput: throughput(provisioned_throughput),
        on_demand_throughput: on_demand(on_demand_throughput),
        stream_specification: stream(stream_specification)?,
        sse_specification: sse(sse_specification),
        tags: tags.0,
        table_class: optional_constant(table_class, |value| constant!(value, TableClass, "table_class"))?,
        deletion_protection_enabled,
    })
}

#[pyclass(name = "CoreClient", module = "dynamoxy._core", frozen)]
pub struct PyCoreClient {
    client: Client,
    /// The process that created the client (a fork() child must create its own).
    pid: u32,
    /// Poll calls once on the calling thread before handing them to the runtime (in-memory
    /// backend: most calls finish without a thread hop).
    inline: bool,
    /// The deadline of the calls made through this handle (`with_deadline()`).
    deadline: Option<tokio::time::Instant>,
}

impl PyCoreClient {
    fn client(&self) -> PyResult<Client> {
        if std::process::id() != self.pid {
            return Err(ShutdownError::new_err(
                "this dynamoxy client was created before fork(); create a new Client in the child process",
            ));
        }
        Ok(self.client.clone())
    }

    /// An awaitable for `fut`, admitted (`dynamoxy_core::admitted`) when `admit` is set.
    fn spawn<'py, F>(&self, py: Python<'py>, admit: bool, fut: F) -> PyResult<Bound<'py, PyAny>>
    where
        F: Future<Output = Deferred> + Send + 'static,
    {
        if admit {
            let fut = dynamoxy_core::admitted(fut);
            if self.inline { future_into_py_inline(py, self.pid, fut) } else { future_into_py_in(py, self.pid, fut) }
        } else if self.inline {
            future_into_py_inline(py, self.pid, fut)
        } else {
            future_into_py_in(py, self.pid, fut)
        }
    }

    /// An awaitable for a call's outcome (after `client()` checked that this is the client's
    /// process).
    fn run<'py, F>(&self, py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
    where
        F: Future<Output = Deferred> + Send + 'static,
    {
        // A call made while the client is open runs, also when the runtime starts it after a
        // close() (calls in progress finish); one made after it is refused.
        let admit = !self.client.is_closed();
        match self.deadline {
            Some(deadline) => self.spawn(py, admit, dynamoxy_core::with_deadline(deadline, fut)),
            None => self.spawn(py, admit, fut),
        }
    }
}

fn parse_config(config: &Bound<'_, PyAny>) -> PyResult<ClientConfig> {
    depythonize(config).map_err(|err| ConfigurationError::new_err(format!("invalid client configuration: {err}")))
}

#[pymethods]
impl PyCoreClient {
    /// Creates a client backed by the in-memory DynamoDB (`store`, or a new one).
    #[staticmethod]
    #[pyo3(signature = (config, store = None))]
    fn memory(config: &Bound<'_, PyAny>, store: Option<&PyMemoryStore>) -> PyResult<Self> {
        let config = parse_config(config)?;
        let client = Client::memory(config, store.map(|store| store.backend.clone())).map_err(to_py_err)?;
        Ok(Self { client, pid: std::process::id(), inline: true, deadline: None })
    }

    /// Connects to DynamoDB through the AWS SDK (awaitable, returns a `CoreClient`).
    #[staticmethod]
    fn connect<'py>(py: Python<'py>, config: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let config = parse_config(config)?;
        config.validate().map_err(to_py_err)?;
        future_into_py(py, async move {
            match Client::connect(config).await {
                Ok(client) => {
                    Deferred::value(PyCoreClient { client, pid: std::process::id(), inline: false, deadline: None })
                }
                Err(error) => Deferred::new(move |py| Err(error_in(py, error))),
            }
        })
    }

    /// The same client, whose calls end within `seconds` from now (as by `total_timeout`,
    /// whichever comes first): the deadline of a `dynamoxy.deadline()` block.
    fn with_deadline(&self, seconds: f64) -> PyResult<Self> {
        let left = duration(seconds, "deadline")?;
        let now = tokio::time::Instant::now();
        Ok(Self {
            client: self.client()?,
            pid: self.pid,
            inline: self.inline,
            deadline: Some(now.checked_add(left).unwrap_or(now + dynamoxy_core::config::MAX_DURATION)),
        })
    }

    /// `"memory"` or `"aws"`.
    #[getter]
    fn backend(&self) -> &'static str {
        self.client.backend_name()
    }

    /// The in-memory store (`None` for AWS clients).
    #[getter]
    fn store(&self) -> Option<PyMemoryStore> {
        self.client.memory_backend().map(|backend| PyMemoryStore { backend: backend.clone() })
    }

    /// Refuses new calls from now on (calls in progress finish, retries included).
    fn close(&self) {
        self.client.close();
    }

    /// Whether `close()` was called.
    #[getter]
    fn closed(&self) -> bool {
        self.client.is_closed()
    }

    /// `GetItem`.
    #[pyo3(signature = (table_name, key, *, consistent_read = false, projection_expression = None, expression_attribute_names = None, return_consumed_capacity = "NONE"))]
    #[allow(clippy::too_many_arguments)]
    fn get_item<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        key: PyItem,
        consistent_read: bool,
        projection_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = GetItemInput {
            table_name,
            key: key.0,
            consistent_read,
            projection_expression,
            expression_attribute_names: names(expression_attribute_names),
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move {
            finish(client.get_item(input).await, |py, output| {
                dict(
                    py,
                    &[
                        (intern!(py, "item"), optional_item(py, output.item.as_ref())?),
                        (intern!(py, "consumed_capacity"), optional_capacity(py, output.consumed_capacity.as_ref())?),
                    ],
                )
            })
        })
    }

    /// `PutItem`.
    #[pyo3(signature = (table_name, item, *, condition_expression = None, expression_attribute_names = None, expression_attribute_values = None, return_values = "NONE", return_values_on_condition_check_failure = "NONE", return_consumed_capacity = "NONE", return_item_collection_metrics = false))]
    #[allow(clippy::too_many_arguments)]
    fn put_item<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        item: PyItem,
        condition_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        expression_attribute_values: Option<PyValues>,
        return_values: &str,
        return_values_on_condition_check_failure: &str,
        return_consumed_capacity: &str,
        return_item_collection_metrics: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = PutItemInput {
            table_name,
            item: item.0,
            condition_expression,
            expression_attribute_names: names(expression_attribute_names),
            expression_attribute_values: values(expression_attribute_values),
            return_values: constant!(return_values, ReturnValues, "return_values")?,
            return_values_on_condition_check_failure: constant!(
                return_values_on_condition_check_failure,
                ReturnValuesOnConditionCheckFailure,
                "return_values_on_condition_check_failure"
            )?,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_item_collection_metrics,
        };
        self.run(py, async move { finish(client.put_item(input).await, write_output) })
    }

    /// `UpdateItem`.
    #[pyo3(signature = (table_name, key, *, update_expression = None, condition_expression = None, expression_attribute_names = None, expression_attribute_values = None, return_values = "NONE", return_values_on_condition_check_failure = "NONE", return_consumed_capacity = "NONE", return_item_collection_metrics = false, version = None))]
    #[allow(clippy::too_many_arguments)]
    fn update_item<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        key: PyItem,
        update_expression: Option<String>,
        condition_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        expression_attribute_values: Option<PyValues>,
        return_values: &str,
        return_values_on_condition_check_failure: &str,
        return_consumed_capacity: &str,
        return_item_collection_metrics: bool,
        version: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = UpdateItemInput {
            table_name,
            key: key.0,
            update_expression,
            condition_expression,
            expression_attribute_names: names(expression_attribute_names),
            expression_attribute_values: values(expression_attribute_values),
            return_values: constant!(return_values, ReturnValues, "return_values")?,
            return_values_on_condition_check_failure: constant!(
                return_values_on_condition_check_failure,
                ReturnValuesOnConditionCheckFailure,
                "return_values_on_condition_check_failure"
            )?,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_item_collection_metrics,
        };
        self.run(py, async move { finish(client.update_item_versioned(input, version.as_deref()).await, write_output) })
    }

    /// `DeleteItem`.
    #[pyo3(signature = (table_name, key, *, condition_expression = None, expression_attribute_names = None, expression_attribute_values = None, return_values = "NONE", return_values_on_condition_check_failure = "NONE", return_consumed_capacity = "NONE", return_item_collection_metrics = false))]
    #[allow(clippy::too_many_arguments)]
    fn delete_item<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        key: PyItem,
        condition_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        expression_attribute_values: Option<PyValues>,
        return_values: &str,
        return_values_on_condition_check_failure: &str,
        return_consumed_capacity: &str,
        return_item_collection_metrics: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = DeleteItemInput {
            table_name,
            key: key.0,
            condition_expression,
            expression_attribute_names: names(expression_attribute_names),
            expression_attribute_values: values(expression_attribute_values),
            return_values: constant!(return_values, ReturnValues, "return_values")?,
            return_values_on_condition_check_failure: constant!(
                return_values_on_condition_check_failure,
                ReturnValuesOnConditionCheckFailure,
                "return_values_on_condition_check_failure"
            )?,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_item_collection_metrics,
        };
        self.run(py, async move { finish(client.delete_item(input).await, write_output) })
    }

    /// `Query` (one page).
    #[pyo3(signature = (table_name, *, key_condition_expression, index_name = None, filter_expression = None, projection_expression = None, expression_attribute_names = None, expression_attribute_values = None, select = None, limit = None, consistent_read = false, scan_index_forward = true, exclusive_start_key = None, return_consumed_capacity = "NONE"))]
    #[allow(clippy::too_many_arguments)]
    fn query<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        key_condition_expression: String,
        index_name: Option<String>,
        filter_expression: Option<String>,
        projection_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        expression_attribute_values: Option<PyValues>,
        select: Option<&str>,
        limit: Option<u32>,
        consistent_read: bool,
        scan_index_forward: bool,
        exclusive_start_key: Option<PyItem>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = QueryInput {
            table_name,
            index_name,
            key_condition_expression: Some(key_condition_expression),
            filter_expression,
            projection_expression,
            expression_attribute_names: names(expression_attribute_names),
            expression_attribute_values: values(expression_attribute_values),
            select: optional_constant(select, |value| constant!(value, Select, "select"))?,
            limit,
            consistent_read,
            scan_index_forward,
            exclusive_start_key: exclusive_start_key.map(|key| key.0),
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move { finish_query(client.query(input).await) })
    }

    /// `Scan` (one page).
    #[pyo3(signature = (table_name, *, index_name = None, filter_expression = None, projection_expression = None, expression_attribute_names = None, expression_attribute_values = None, select = None, limit = None, consistent_read = false, exclusive_start_key = None, segment = None, total_segments = None, return_consumed_capacity = "NONE"))]
    #[allow(clippy::too_many_arguments)]
    fn scan<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        index_name: Option<String>,
        filter_expression: Option<String>,
        projection_expression: Option<String>,
        expression_attribute_names: Option<PyStrMap>,
        expression_attribute_values: Option<PyValues>,
        select: Option<&str>,
        limit: Option<u32>,
        consistent_read: bool,
        exclusive_start_key: Option<PyItem>,
        segment: Option<u32>,
        total_segments: Option<u32>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = ScanInput {
            table_name,
            index_name,
            filter_expression,
            projection_expression,
            expression_attribute_names: names(expression_attribute_names),
            expression_attribute_values: values(expression_attribute_values),
            select: optional_constant(select, |value| constant!(value, Select, "select"))?,
            limit,
            consistent_read,
            exclusive_start_key: exclusive_start_key.map(|key| key.0),
            segment,
            total_segments,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move { finish_query(client.scan(input).await) })
    }

    /// `BatchGetItem`: one request (at most 100 keys). See `batch_get` for any number of keys.
    #[pyo3(signature = (request_items, *, return_consumed_capacity = "NONE"))]
    fn batch_get_item<'py>(
        &self,
        py: Python<'py>,
        request_items: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let request_items: BTreeMap<String, KeysArg> = extract_arg(
            as_dict(request_items)?
                .ok_or_else(|| PyTypeError::new_err("request_items must be a mapping of table name to keys"))?
                .as_any(),
            "request_items",
        )?;
        let input = BatchGetItemInput {
            request_items: request_items.into_iter().map(|(table, keys)| (table, keys.into_core())).collect(),
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move {
            finish_in_steps(
                client.batch_get_item(input).await,
                |output| take_responses(&mut output.responses),
                batch_get_output,
            )
        })
    }

    /// `BatchWriteItem`: one request (at most 25 writes) of `("put", item)` / `("delete", key)`
    /// per table. See `batch_write` for any number of writes.
    #[pyo3(signature = (request_items, *, return_consumed_capacity = "NONE", return_item_collection_metrics = false))]
    fn batch_write_item<'py>(
        &self,
        py: Python<'py>,
        request_items: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
        return_item_collection_metrics: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let request_items = as_dict(request_items)?
            .ok_or_else(|| PyTypeError::new_err("request_items must be a mapping of table name to write requests"))?;
        let mut items = BTreeMap::new();
        for (table, requests) in members(&request_items) {
            let table: String = table.extract()?;
            let mut converted = Vec::new();
            for request in requests.try_iter()? {
                let (kind, item): (String, Bound<'py, PyAny>) = request?.extract()?;
                converted.push(write_request(&kind, &item)?);
            }
            items.insert(table, converted);
        }
        let input = BatchWriteItemInput {
            request_items: items,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_item_collection_metrics,
        };
        self.run(py, async move {
            finish(client.batch_write_item(input).await, |py, output| {
                let unprocessed = PyDict::new(py);
                for (table, requests) in &output.unprocessed_items {
                    let list = PyList::empty(py);
                    for request in requests {
                        list.append(write_request_to_py(py, request)?)?;
                    }
                    unprocessed.set_item(table, list)?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "unprocessed_items"), unprocessed.into_any()),
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                        (
                            intern!(py, "item_collection_metrics"),
                            collection_metrics_map(py, &output.item_collection_metrics)?.into_any(),
                        ),
                    ],
                )
            })
        })
    }

    /// Reads any number of keys (managed `BatchGetItem`: chunks, concurrency, unprocessed keys).
    #[pyo3(signature = (request_items, *, return_consumed_capacity = "NONE"))]
    fn batch_get<'py>(
        &self,
        py: Python<'py>,
        request_items: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let request_items: BTreeMap<String, KeysArg> = extract_arg(request_items, "request_items")?;
        let request_items = request_items.into_iter().map(|(table, keys)| (table, keys.into_core())).collect();
        let capacity = constant!(return_consumed_capacity, ReturnConsumedCapacity, "return_consumed_capacity")?;
        self.run(py, async move {
            let output = client.batch_get(request_items, capacity).await;
            finish_in_steps(
                output,
                |output| take_responses(&mut output.items),
                |py, lists, output| {
                    let items = responses_dict(py, &output.items, lists)?;
                    let unprocessed = PyDict::new(py);
                    for (table, keys) in &output.unprocessed {
                        unprocessed.set_item(table, keys_and_attributes(py, keys)?)?;
                    }
                    dict(
                        py,
                        &[
                            (intern!(py, "items"), items.into_any()),
                            (intern!(py, "unprocessed_keys"), unprocessed.into_any()),
                            (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                            (intern!(py, "error"), batch_error(py, output.error)),
                        ],
                    )
                },
            )
        })
    }

    /// Writes any number of `(table, "put" | "delete", item_or_key)` requests (managed
    /// `BatchWriteItem`: chunks of 25, concurrency, unprocessed items resent).
    #[pyo3(signature = (requests, *, return_consumed_capacity = "NONE"))]
    fn batch_write<'py>(
        &self,
        py: Python<'py>,
        requests: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let mut converted = Vec::new();
        for request in requests.try_iter()? {
            let (table, kind, item): (String, String, Bound<'py, PyAny>) = request?.extract()?;
            converted.push((table, write_request(&kind, &item)?));
        }
        let capacity = constant!(return_consumed_capacity, ReturnConsumedCapacity, "return_consumed_capacity")?;
        self.run(py, async move {
            finish(client.batch_write(converted, capacity).await, |py, output| {
                let unprocessed = PyList::empty(py);
                for (table, request) in &output.unprocessed {
                    let pair = write_request_to_py(py, request)?;
                    unprocessed.append((table.as_str(), pair.get_item(0)?, pair.get_item(1)?))?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "unprocessed"), unprocessed.into_any()),
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                        (intern!(py, "error"), batch_error(py, output.error)),
                    ],
                )
            })
        })
    }

    /// `TransactGetItems`.
    #[pyo3(signature = (transact_items, *, return_consumed_capacity = "NONE"))]
    fn transact_get_items<'py>(
        &self,
        py: Python<'py>,
        transact_items: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let transact_items: Vec<TransactGetArg> = extract_arg(transact_items, "transact_items")?;
        let input = TransactGetItemsInput {
            transact_items: transact_items
                .into_iter()
                .map(|get| TransactGet {
                    table_name: get.table_name,
                    key: get.key.0,
                    projection_expression: get.projection_expression,
                    expression_attribute_names: names(get.expression_attribute_names),
                })
                .collect(),
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move {
            finish(client.transact_get_items(input).await, |py, output| {
                let responses = PyList::empty(py);
                for item in &output.responses {
                    responses.append(optional_item(py, item.as_ref())?)?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "responses"), responses.into_any()),
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                    ],
                )
            })
        })
    }

    /// `TransactWriteItems`. Without `client_request_token` one is generated (idempotent retries).
    #[pyo3(signature = (transact_items, *, client_request_token = None, return_consumed_capacity = "NONE", return_item_collection_metrics = false))]
    fn transact_write_items<'py>(
        &self,
        py: Python<'py>,
        transact_items: &Bound<'py, PyAny>,
        client_request_token: Option<String>,
        return_consumed_capacity: &str,
        return_item_collection_metrics: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let transact_items: Vec<TransactWriteArg> = extract_arg(transact_items, "transact_items")?;
        let input = TransactWriteItemsInput {
            transact_items: transact_items
                .into_iter()
                .enumerate()
                .map(|(position, item)| item.into_core(position))
                .collect::<PyResult<_>>()?,
            client_request_token,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_item_collection_metrics,
        };
        self.run(py, async move {
            finish(client.transact_write_items(input).await, |py, output| {
                dict(
                    py,
                    &[
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                        (
                            intern!(py, "item_collection_metrics"),
                            collection_metrics_map(py, &output.item_collection_metrics)?.into_any(),
                        ),
                    ],
                )
            })
        })
    }

    /// `ExecuteStatement` (PartiQL).
    #[pyo3(signature = (statement, *, parameters = None, consistent_read = false, next_token = None, limit = None, return_consumed_capacity = "NONE", return_values_on_condition_check_failure = "NONE"))]
    #[allow(clippy::too_many_arguments)]
    fn execute_statement<'py>(
        &self,
        py: Python<'py>,
        statement: String,
        parameters: Option<PyValueList>,
        consistent_read: bool,
        next_token: Option<String>,
        limit: Option<u32>,
        return_consumed_capacity: &str,
        return_values_on_condition_check_failure: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = ExecuteStatementInput {
            statement,
            parameters: parameters.map(|parameters| parameters.0).unwrap_or_default(),
            consistent_read,
            next_token,
            limit,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
            return_values_on_condition_check_failure: constant!(
                return_values_on_condition_check_failure,
                ReturnValuesOnConditionCheckFailure,
                "return_values_on_condition_check_failure"
            )?,
        };
        self.run(py, async move {
            let output = client.execute_statement(input).await;
            finish_in_steps(
                output,
                |output| vec![std::mem::take(&mut output.items)],
                |py, mut lists, output| {
                    let items = lists.pop().unwrap_or_else(|| PyList::empty(py));
                    dict(
                        py,
                        &[
                            (intern!(py, "items"), items.into_any()),
                            (intern!(py, "next_token"), output.next_token.into_pyobject(py)?.into_any()),
                            (intern!(py, "last_evaluated_key"), optional_item(py, output.last_evaluated_key.as_ref())?),
                            (
                                intern!(py, "consumed_capacity"),
                                optional_capacity(py, output.consumed_capacity.as_ref())?,
                            ),
                        ],
                    )
                },
            )
        })
    }

    /// `BatchExecuteStatement` (PartiQL).
    #[pyo3(signature = (statements, *, return_consumed_capacity = "NONE"))]
    fn batch_execute_statement<'py>(
        &self,
        py: Python<'py>,
        statements: &Bound<'py, PyAny>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let statements: Vec<StatementArg> = extract_arg(statements, "statements")?;
        let input = BatchExecuteStatementInput {
            statements: statements.into_iter().map(StatementArg::into_core).collect::<PyResult<_>>()?,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move {
            finish(client.batch_execute_statement(input).await, |py, output| {
                let responses = PyList::empty(py);
                for response in &output.responses {
                    let error = match &response.error {
                        Some(error) => {
                            let item =
                                error.item.as_ref().map(|item| crate::convert::item_to_py(py, item)).transpose()?;
                            (error.code.as_str(), error.message.as_deref(), item).into_pyobject(py)?.into_any()
                        }
                        None => py.None().into_bound(py),
                    };
                    let entry = PyDict::new(py);
                    entry.set_item("error", error)?;
                    entry.set_item("table_name", &response.table_name)?;
                    entry.set_item("item", optional_item(py, response.item.as_ref())?)?;
                    responses.append(entry)?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "responses"), responses.into_any()),
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                    ],
                )
            })
        })
    }

    /// `ExecuteTransaction` (PartiQL).
    #[pyo3(signature = (statements, *, client_request_token = None, return_consumed_capacity = "NONE"))]
    fn execute_transaction<'py>(
        &self,
        py: Python<'py>,
        statements: &Bound<'py, PyAny>,
        client_request_token: Option<String>,
        return_consumed_capacity: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let statements: Vec<StatementArg> = extract_arg(statements, "statements")?;
        let input = ExecuteTransactionInput {
            transact_statements: statements.into_iter().map(StatementArg::into_core).collect::<PyResult<_>>()?,
            client_request_token,
            return_consumed_capacity: constant!(
                return_consumed_capacity,
                ReturnConsumedCapacity,
                "return_consumed_capacity"
            )?,
        };
        self.run(py, async move {
            finish(client.execute_transaction(input).await, |py, output| {
                let responses = PyList::empty(py);
                for item in &output.responses {
                    responses.append(optional_item(py, item.as_ref())?)?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "responses"), responses.into_any()),
                        (intern!(py, "consumed_capacity"), capacities(py, &output.consumed_capacity)?.into_any()),
                    ],
                )
            })
        })
    }

    /// `CreateTable`.
    #[pyo3(signature = (table_name, *, attribute_definitions, key_schema, local_secondary_indexes = Vec::new(), global_secondary_indexes = Vec::new(), billing_mode = "PAY_PER_REQUEST", provisioned_throughput = None, on_demand_throughput = None, stream_specification = None, sse_specification = None, tags = PyStrMap::default(), table_class = None, deletion_protection_enabled = false))]
    #[allow(clippy::too_many_arguments)]
    fn create_table<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        attribute_definitions: Vec<(String, String)>,
        key_schema: (String, Option<String>),
        local_secondary_indexes: Vec<LocalIndexArg>,
        global_secondary_indexes: Vec<GlobalIndexArg>,
        billing_mode: &str,
        provisioned_throughput: Option<(i64, i64)>,
        on_demand_throughput: Option<(Option<i64>, Option<i64>)>,
        stream_specification: Option<(bool, Option<String>)>,
        sse_specification: Option<(bool, Option<String>, Option<String>)>,
        tags: PyStrMap,
        table_class: Option<&str>,
        deletion_protection_enabled: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = create_table_input(
            table_name,
            attribute_definitions,
            key_schema,
            local_secondary_indexes,
            global_secondary_indexes,
            billing_mode,
            provisioned_throughput,
            on_demand_throughput,
            stream_specification,
            sse_specification,
            tags,
            table_class,
            deletion_protection_enabled,
        )?;
        self.run(py, async move { finish(client.create_table(input).await, table_output) })
    }

    /// `DeleteTable`.
    fn delete_table<'py>(&self, py: Python<'py>, table_name: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move { finish(client.delete_table(&table_name).await, table_output) })
    }

    /// `DescribeTable`.
    fn describe_table<'py>(&self, py: Python<'py>, table_name: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move { finish(client.describe_table(&table_name).await, table_output) })
    }

    /// `UpdateTable`. Index changes are dicts: `{"create": {...}}`, `{"update": {"index_name": ...,
    /// "provisioned_throughput": ...}}` or `{"delete": "index_name"}`.
    #[pyo3(signature = (table_name, *, attribute_definitions = Vec::new(), billing_mode = None, provisioned_throughput = None, on_demand_throughput = None, global_secondary_index_updates = None, stream_specification = None, sse_specification = None, table_class = None, deletion_protection_enabled = None))]
    #[allow(clippy::too_many_arguments)]
    fn update_table<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        attribute_definitions: Vec<(String, String)>,
        billing_mode: Option<&str>,
        provisioned_throughput: Option<(i64, i64)>,
        on_demand_throughput: Option<(Option<i64>, Option<i64>)>,
        global_secondary_index_updates: Option<&Bound<'py, PyList>>,
        stream_specification: Option<(bool, Option<String>)>,
        sse_specification: Option<(bool, Option<String>, Option<String>)>,
        table_class: Option<&str>,
        deletion_protection_enabled: Option<bool>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let mut updates = Vec::new();
        for update in global_secondary_index_updates.into_iter().flatten() {
            let update = update
                .cast_into::<PyDict>()
                .map_err(|_| ValidationError::new_err("global_secondary_index_updates entries must be dicts"))?;
            if let Some(create) = update.get_item("create")? {
                updates.push(GlobalSecondaryIndexUpdate::Create(create.extract::<GlobalIndexArg>()?.into_core()?));
            } else if let Some(change) = update.get_item("update")? {
                let change =
                    change.cast_into::<PyDict>().map_err(|_| ValidationError::new_err("\"update\" must be a dict"))?;
                let index_name: String = change
                    .get_item("index_name")?
                    .ok_or_else(|| ValidationError::new_err("\"update\" needs index_name"))?
                    .extract()?;
                let provisioned: Option<(i64, i64)> =
                    change.get_item("provisioned_throughput")?.map(|value| value.extract()).transpose()?.flatten();
                let demand: Option<(Option<i64>, Option<i64>)> =
                    change.get_item("on_demand_throughput")?.map(|value| value.extract()).transpose()?.flatten();
                updates.push(GlobalSecondaryIndexUpdate::Update {
                    index_name,
                    provisioned_throughput: throughput(provisioned),
                    on_demand_throughput: on_demand(demand),
                });
            } else if let Some(index_name) = update.get_item("delete")? {
                updates.push(GlobalSecondaryIndexUpdate::Delete { index_name: index_name.extract()? });
            } else {
                return Err(ValidationError::new_err(
                    "global_secondary_index_updates entries need a \"create\", \"update\" or \"delete\" key",
                ));
            }
        }
        let input = UpdateTableInput {
            table_name,
            attribute_definitions: attribute_definitions
                .into_iter()
                .map(|(name, kind)| {
                    Ok(AttributeDefinition { name, attribute_type: constant!(&kind, ScalarType, "attribute type")? })
                })
                .collect::<PyResult<_>>()?,
            billing_mode: optional_constant(billing_mode, |value| constant!(value, BillingMode, "billing_mode"))?,
            provisioned_throughput: throughput(provisioned_throughput),
            on_demand_throughput: on_demand(on_demand_throughput),
            global_secondary_index_updates: updates,
            stream_specification: stream(stream_specification)?,
            sse_specification: sse(sse_specification),
            table_class: optional_constant(table_class, |value| constant!(value, TableClass, "table_class"))?,
            deletion_protection_enabled,
        };
        self.run(py, async move { finish(client.update_table(input).await, table_output) })
    }

    /// `ListTables` (one page).
    #[pyo3(signature = (*, exclusive_start_table_name = None, limit = None))]
    fn list_tables<'py>(
        &self,
        py: Python<'py>,
        exclusive_start_table_name: Option<String>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = ListTablesInput { exclusive_start_table_name, limit };
        self.run(py, async move {
            finish(client.list_tables(input).await, |py, output| {
                dict(
                    py,
                    &[
                        (intern!(py, "table_names"), output.table_names.into_pyobject(py)?.into_any()),
                        (
                            intern!(py, "last_evaluated_table_name"),
                            output.last_evaluated_table_name.into_pyobject(py)?.into_any(),
                        ),
                    ],
                )
            })
        })
    }

    /// Waits until the table is ACTIVE with every index ACTIVE (`exists=True`) or until it no
    /// longer exists (`exists=False`). Awaitable: the description, or `None` once deleted.
    #[pyo3(signature = (table_name, *, exists = true, timeout = 300.0))]
    fn wait_for_table<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        exists: bool,
        timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let timeout = duration(timeout, "timeout")?;
        self.run(py, async move {
            let waited = client.wait_for_table(&table_name, exists, timeout).await;
            Deferred::new(move |py| match waited {
                Ok(Some(description)) => Ok(table_description(py, &description)?.into_any().unbind()),
                Ok(None) => Ok(py.None()),
                Err(error) => Err(error_in(py, error)),
            })
        })
    }

    /// `UpdateTimeToLive`; returns `(status, attribute_name)`.
    #[pyo3(signature = (table_name, *, enabled, attribute_name))]
    fn update_time_to_live<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        enabled: bool,
        attribute_name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = UpdateTimeToLiveInput { table_name, enabled, attribute_name };
        self.run(py, async move {
            finish(client.update_time_to_live(input).await, |py, output| {
                Ok(ttl_to_py(&output).into_pyobject(py)?.into_any().unbind())
            })
        })
    }

    /// `DescribeTimeToLive`; returns `(status, attribute_name)`.
    fn describe_time_to_live<'py>(&self, py: Python<'py>, table_name: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.describe_time_to_live(&table_name).await, |py, output| {
                Ok(ttl_to_py(&output).into_pyobject(py)?.into_any().unbind())
            })
        })
    }

    /// `TagResource`.
    fn tag_resource<'py>(&self, py: Python<'py>, resource_arn: String, tags: PyStrMap) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move { finish(client.tag_resource(&resource_arn, tags.0).await, |py, ()| Ok(py.None())) })
    }

    /// `UntagResource`.
    fn untag_resource<'py>(
        &self,
        py: Python<'py>,
        resource_arn: String,
        tag_keys: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(
            py,
            async move { finish(client.untag_resource(&resource_arn, tag_keys).await, |py, ()| Ok(py.None())) },
        )
    }

    /// `ListTagsOfResource` (every page); returns a dict of tags.
    fn list_tags_of_resource<'py>(&self, py: Python<'py>, resource_arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.list_tags_of_resource(&resource_arn).await, |py, output| {
                Ok(output.tags.into_pyobject(py)?.into_any().unbind())
            })
        })
    }

    /// `DescribeContinuousBackups`.
    fn describe_continuous_backups<'py>(&self, py: Python<'py>, table_name: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.describe_continuous_backups(&table_name).await, |py, output| {
                Ok(continuous_backups(py, &output)?.into_any().unbind())
            })
        })
    }

    /// `UpdateContinuousBackups` (point-in-time recovery).
    #[pyo3(signature = (table_name, *, enabled, recovery_period_in_days = None))]
    fn update_continuous_backups<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        enabled: bool,
        recovery_period_in_days: Option<i64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(
                client.update_continuous_backups(&table_name, enabled, recovery_period_in_days).await,
                |py, output| Ok(continuous_backups(py, &output)?.into_any().unbind()),
            )
        })
    }

    /// `CreateBackup`.
    fn create_backup<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        backup_name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.create_backup(&table_name, &backup_name).await, |py, output| {
                Ok(backup_details(py, &output)?.into_any().unbind())
            })
        })
    }

    /// `DescribeBackup`.
    fn describe_backup<'py>(&self, py: Python<'py>, backup_arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.describe_backup(&backup_arn).await, |py, output| {
                Ok(backup_description(py, &output)?.into_any().unbind())
            })
        })
    }

    /// `DeleteBackup`.
    fn delete_backup<'py>(&self, py: Python<'py>, backup_arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        self.run(py, async move {
            finish(client.delete_backup(&backup_arn).await, |py, output| {
                Ok(backup_description(py, &output)?.into_any().unbind())
            })
        })
    }

    /// `ListBackups` (one page).
    #[pyo3(signature = (*, table_name = None, limit = None, exclusive_start_backup_arn = None, backup_type = None, time_range_lower_bound = None, time_range_upper_bound = None))]
    #[allow(clippy::too_many_arguments)]
    fn list_backups<'py>(
        &self,
        py: Python<'py>,
        table_name: Option<String>,
        limit: Option<u32>,
        exclusive_start_backup_arn: Option<String>,
        backup_type: Option<&str>,
        time_range_lower_bound: Option<f64>,
        time_range_upper_bound: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = ListBackupsInput {
            table_name,
            limit,
            exclusive_start_backup_arn,
            backup_type: optional_constant(backup_type, |value| constant!(value, BackupTypeFilter, "backup_type"))?,
            time_range_lower_bound,
            time_range_upper_bound,
        };
        self.run(py, async move {
            finish(client.list_backups(input).await, |py, output| {
                let backups = PyList::empty(py);
                for backup in &output.backups {
                    backups.append(backup_summary(py, backup)?)?;
                }
                dict(
                    py,
                    &[
                        (intern!(py, "backups"), backups.into_any()),
                        (
                            intern!(py, "last_evaluated_backup_arn"),
                            output.last_evaluated_backup_arn.into_pyobject(py)?.into_any(),
                        ),
                    ],
                )
            })
        })
    }

    /// `RestoreTableFromBackup`.
    #[pyo3(signature = (target_table_name, backup_arn, *, billing_mode = None, provisioned_throughput = None, global_secondary_indexes = None, sse_specification = None))]
    #[allow(clippy::too_many_arguments)]
    fn restore_table_from_backup<'py>(
        &self,
        py: Python<'py>,
        target_table_name: String,
        backup_arn: String,
        billing_mode: Option<&str>,
        provisioned_throughput: Option<(i64, i64)>,
        global_secondary_indexes: Option<Vec<GlobalIndexArg>>,
        sse_specification: Option<(bool, Option<String>, Option<String>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = RestoreTableFromBackupInput {
            target_table_name,
            backup_arn,
            overrides: RestoreOverrides {
                billing_mode: optional_constant(billing_mode, |value| constant!(value, BillingMode, "billing_mode"))?,
                provisioned_throughput: throughput(provisioned_throughput),
                global_secondary_indexes: global_secondary_indexes
                    .map(|indexes| indexes.into_iter().map(GlobalIndexArg::into_core).collect())
                    .transpose()?,
                sse_specification: sse(sse_specification),
            },
        };
        self.run(py, async move { finish(client.restore_table_from_backup(input).await, table_output) })
    }

    /// `RestoreTableToPointInTime`.
    #[pyo3(signature = (source_table_name, target_table_name, *, use_latest_restorable_time = true, restore_date_time = None, billing_mode = None, provisioned_throughput = None, global_secondary_indexes = None, sse_specification = None))]
    #[allow(clippy::too_many_arguments)]
    fn restore_table_to_point_in_time<'py>(
        &self,
        py: Python<'py>,
        source_table_name: String,
        target_table_name: String,
        use_latest_restorable_time: bool,
        restore_date_time: Option<f64>,
        billing_mode: Option<&str>,
        provisioned_throughput: Option<(i64, i64)>,
        global_secondary_indexes: Option<Vec<GlobalIndexArg>>,
        sse_specification: Option<(bool, Option<String>, Option<String>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let input = RestoreTableToPointInTimeInput {
            source_table_name,
            target_table_name,
            use_latest_restorable_time,
            restore_date_time,
            overrides: RestoreOverrides {
                billing_mode: optional_constant(billing_mode, |value| constant!(value, BillingMode, "billing_mode"))?,
                provisioned_throughput: throughput(provisioned_throughput),
                global_secondary_indexes: global_secondary_indexes
                    .map(|indexes| indexes.into_iter().map(GlobalIndexArg::into_core).collect())
                    .transpose()?,
                sse_specification: sse(sse_specification),
            },
        };
        self.run(py, async move { finish(client.restore_table_to_point_in_time(input).await, table_output) })
    }

    /// Records exactly these event kinds (names); all others cost one atomic load.
    fn set_event_filter(&self, kinds: Vec<String>) -> PyResult<()> {
        let kinds = kinds
            .iter()
            .map(|name| {
                EventKind::parse(name).ok_or_else(|| ValidationError::new_err(format!("unknown event kind {name:?}")))
            })
            .collect::<PyResult<Vec<_>>>()?;
        self.client.events().set_enabled(&kinds);
        Ok(())
    }

    /// Buffered events as `(kind, message, fields)` tuples, without waiting.
    fn drain_events<'py>(&self, py: Python<'py>, max: usize) -> PyResult<Bound<'py, PyList>> {
        events_to_py(py, self.client.events().drain(max))
    }

    /// Waits up to `timeout` seconds until events are buffered (awaitable, returns whether
    /// they are); take them with `drain_events`.
    fn wait_events<'py>(&self, py: Python<'py>, timeout: f64) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let timeout = duration(timeout, "timeout")?;
        self.run(py, async move { Deferred::value(client.events().wait(timeout).await) })
    }

    /// Returns and resets the number of events dropped because the buffer was full.
    fn take_dropped_events(&self) -> u64 {
        self.client.events().take_dropped()
    }

    /// A snapshot of the metrics: `{"in_flight": n, "latency_buckets_ms": [...], "operations": {name: {...}}}`.
    fn metrics<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let snapshot = self.client.metrics().snapshot();
        let operations = PyDict::new(py);
        for (name, metrics) in &snapshot.operations {
            let entry = PyDict::new(py);
            entry.set_item("calls", metrics.calls)?;
            entry.set_item("errors", metrics.errors)?;
            entry.set_item("attempts", metrics.attempts)?;
            entry.set_item("throttles", metrics.throttles)?;
            entry.set_item("duration", metrics.duration)?;
            entry.set_item("read_capacity_units", metrics.read_capacity_units)?;
            entry.set_item("write_capacity_units", metrics.write_capacity_units)?;
            entry.set_item("latency_buckets", metrics.latency_buckets.clone())?;
            operations.set_item(*name, entry)?;
        }
        let result = PyDict::new(py);
        result.set_item("in_flight", snapshot.in_flight)?;
        let bounds: Vec<Option<f64>> =
            LATENCY_BUCKETS_MS.iter().map(|bound| bound.is_finite().then_some(*bound)).collect();
        result.set_item("latency_buckets_ms", bounds)?;
        result.set_item("operations", operations)?;
        Ok(result)
    }

    /// Resets every metric counter.
    fn reset_metrics(&self) {
        self.client.metrics().reset();
    }
}
