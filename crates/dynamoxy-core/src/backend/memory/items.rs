//! Single-item reads and writes. Writes are split into *prepare* (validate, evaluate the
//! condition, compute the new item) and *apply*, so that transactions can prepare every
//! operation before applying any.

use super::State;
use super::table::{CapacityMeter, Index, StoredKey, Table, read_units};
use crate::error::{Error, Result, ServiceError};
use crate::expr::{
    Condition, ExpressionInput, ParsedExpressions, Path, SetValue, UpdateExpression, UpdateOperand, apply_update,
    condition_paths, evaluate, parse_request, project, validate_update,
};
use crate::types::{
    DeleteItemInput, GetItemInput, GetItemOutput, PutItemInput, ReturnValues, ReturnValuesOnConditionCheckFailure,
    UpdateItemInput, WriteItemOutput,
};
use crate::value::{Item, MAX_ITEM_SIZE, item_size};

/// Why a write could not be prepared.
#[derive(Debug)]
pub enum Failure {
    /// The condition does not hold; carries the item when `ALL_OLD` was requested.
    Condition(Option<Item>),
    /// The write is invalid for this item (e.g. an update path that does not exist).
    Invalid(Error),
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Invalid(error)
    }
}

impl Failure {
    /// The error a single-item operation returns for this failure.
    pub fn into_error(self) -> Error {
        match self {
            Self::Condition(item) => ServiceError::conditional_check_failed(item).into(),
            Self::Invalid(error) => error,
        }
    }
}

/// A validated write, ready to apply. The item it replaces is still in the table until
/// [`apply`] returns it.
#[derive(Debug)]
pub struct Prepared {
    /// Table name.
    pub table: String,
    /// Key of the item.
    pub key: StoredKey,
    /// The item after the write (`None`: deleted or does not exist).
    pub new: Option<Item>,
    /// Whether anything is written (`false` for condition checks).
    pub writes: bool,
    /// Size of the item a condition check read (for its capacity).
    pub read_size: usize,
    /// Paths written by an update (for `UPDATED_OLD` / `UPDATED_NEW`).
    pub updated_paths: Vec<crate::expr::Path>,
}

impl Prepared {
    fn write(table: &Table, key: StoredKey, new: Option<Item>, updated_paths: Vec<crate::expr::Path>) -> Self {
        Self { table: table.name.clone(), key, new, writes: true, read_size: 0, updated_paths }
    }
}

fn check_condition(
    condition: Option<&Condition>,
    old: Option<&Item>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<(), Failure> {
    let Some(condition) = condition else { return Ok(()) };
    let empty = Item::new();
    if evaluate(condition, old.unwrap_or(&empty)) {
        return Ok(());
    }
    let item = match return_on_failure {
        ReturnValuesOnConditionCheckFailure::AllOld => old.cloned(),
        ReturnValuesOnConditionCheckFailure::None => None,
    };
    Err(Failure::Condition(item))
}

/// Prepares a `PutItem` (also used by transactions and batch writes).
pub fn prepare_put(
    table: &Table,
    item: Item,
    condition: Option<&Condition>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<Prepared, Failure> {
    let key = table.validate_item(&item)?;
    table.check_local_index_size(&item, false)?;
    check_condition(condition, table.items.get(&key), return_on_failure)?;
    Ok(Prepared::write(table, key, Some(item), Vec::new()))
}

/// Prepares a `DeleteItem`.
pub fn prepare_delete(
    table: &Table,
    key: &Item,
    condition: Option<&Condition>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<Prepared, Failure> {
    let key = table.key.exact_key(key)?;
    check_condition(condition, table.items.get(&key), return_on_failure)?;
    Ok(Prepared::write(table, key, None, Vec::new()))
}

/// Prepares a condition check (transactions).
pub fn prepare_check(
    table: &Table,
    key: &Item,
    condition: Option<&Condition>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<Prepared, Failure> {
    let key = table.key.exact_key(key)?;
    let old = table.items.get(&key);
    check_condition(condition, old, return_on_failure)?;
    let read_size = old.map_or(0, item_size);
    Ok(Prepared { table: table.name.clone(), key, new: None, writes: false, read_size, updated_paths: Vec::new() })
}

/// The paths an update reads, its `SET` operands, each with whether a function reads it
/// (`if_not_exists`, `list_append`).
fn update_sources(update: &UpdateExpression) -> Vec<(&Path, bool)> {
    fn operand<'a>(value: &'a UpdateOperand, function: bool, paths: &mut Vec<(&'a Path, bool)>) {
        match value {
            UpdateOperand::Path(path) => paths.push((path, function)),
            UpdateOperand::Value(_) => {}
            UpdateOperand::IfNotExists(path, fallback) => {
                paths.push((path, true));
                operand(fallback, true, paths);
            }
            UpdateOperand::ListAppend(left, right) => {
                operand(left, true, paths);
                operand(right, true, paths);
            }
        }
    }
    let mut paths = Vec::new();
    for (_, value) in &update.set {
        match value {
            SetValue::Operand(value) => operand(value, false, &mut paths),
            SetValue::Plus(left, right) | SetValue::Minus(left, right) => {
                operand(left, false, &mut paths);
                operand(right, false, &mut paths);
            }
        }
    }
    paths
}

fn key_path_error(label: &str, root: &str) -> Error {
    Error::validation_exception(format!(
        "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: {label}: {root}"
    ))
}

/// The nested paths of a write (its update's `SET` operands and targets, then its condition),
/// each with whether a function of the update reads it.
fn written_paths(parsed: &ParsedExpressions) -> Vec<(&Path, bool)> {
    let mut paths = Vec::new();
    if let Some(update) = &parsed.update {
        // The table's own key attributes as targets are refused before ("Cannot update attribute").
        paths.extend(update_sources(update));
        paths.extend(update.paths().map(|path| (path, false)));
    }
    paths.extend(parsed.condition.iter().flat_map(condition_paths).map(|path| (path, false)));
    paths.retain(|(path, _)| !path.is_top_level());
    paths
}

/// Refuses a read's path into a key attribute (`pk.x`, `gk[0]`) of what it reads, in its
/// projection and filter, before any item is read: key attributes are scalars. A read of the
/// table takes paths into the keys of its indexes, which match nothing (`GetItem` projecting
/// `gk.x` returns an empty item, a `Scan` filter on it no item); a read of an index (`index`)
/// refuses paths into the index's key too. Measured in eu-north-1 on 2026-12-22 and 2026-12-23,
/// rounds 6 (keypath-*) and 7 (gk-*, lk-get, sk-get).
pub fn check_read_paths(table: &Table, index: Option<&Index>, parsed: &ParsedExpressions) -> Result<()> {
    let filter = parsed.filter.iter().flat_map(condition_paths);
    let root = parsed
        .projection
        .iter()
        .flatten()
        .chain(filter)
        .filter(|path| !path.is_top_level())
        .map(Path::root)
        .find(|root| table.key.has(root) || index.is_some_and(|index| index.key.has(root)));
    root.map_or(Ok(()), |root| Err(key_path_error("Key", root)))
}

/// Refuses a single write's path into a key attribute of the table or of any of its indexes, in
/// its update or condition. DynamoDB names an index key `Key` like the table's, except where a
/// function of the update reads it (`SET c = if_not_exists(gk.x, :one)`), which it names
/// `IndexKey` (measured in eu-north-1 on 2026-12-23, round 7, gk-update-*, gk-put-condition-index,
/// gk-delete-condition, lk-put-condition).
fn check_write_paths(table: &Table, parsed: &ParsedExpressions) -> Result<()> {
    let paths = written_paths(parsed);
    if let Some((path, _)) = paths.iter().find(|(path, _)| table.key.has(path.root())) {
        return Err(key_path_error("Key", path.root()));
    }
    match paths.iter().find(|(path, _)| is_index_key(table, path)) {
        Some((path, function)) => Err(key_path_error(if *function { "IndexKey" } else { "Key" }, path.root())),
        None => Ok(()),
    }
}

fn is_index_key(table: &Table, path: &Path) -> bool {
    table.indexes.iter().any(|index| index.key.has(path.root()))
}

/// What the table's keys refuse of a transaction action's expressions: an update of a key
/// attribute, and a path into one of the table (`Key`) or of an index (`IndexKey`). DynamoDB
/// cancels the transaction with it as the action's `ValidationError` reason (measured in
/// eu-north-1 on 2026-12-22 and 2026-12-23, rounds 6 and 7: keypath-transaction, pk-check, gk-check-index,
/// lk-check, tx-pk-update-*, tx-gk-update-operand, tx-update-key).
pub fn action_key_error(table: &Table, parsed: &ParsedExpressions) -> Option<Error> {
    if let Some(update) = &parsed.update
        && let Err(error) = validate_update_for(table, update)
    {
        return Some(error);
    }
    let paths = written_paths(parsed);
    let label = |path: &Path| {
        if table.key.has(path.root()) { Some("Key") } else { is_index_key(table, path).then_some("IndexKey") }
    };
    paths.iter().find_map(|(path, _)| label(path).map(|label| key_path_error(label, path.root())))
}

/// Validates an update against the table's key (before any item is looked at).
pub fn validate_update_for(table: &Table, update: &UpdateExpression) -> Result<()> {
    validate_update(update, &table.key.names())
}

/// Whether an update only removes (`REMOVE` and `DELETE` actions): of an item that does not
/// exist, it changes nothing and adds no item. DynamoDB answers `REMOVE a`, `DELETE s :s` and both
/// of a missing item with no item and no `ALL_NEW` attributes, and `REMOVE q.x` (whose parent is
/// missing) without an error (measured in eu-north-1 on 2026-12-22 and 2026-12-23, rounds 6 and 7,
/// remove-* and missing-*). With a `SET` or `ADD` beside it the item is created, and
/// `REMOVE q.x SET c = :one` is refused for its missing parent as of an item that exists.
pub fn removes_only(update: &UpdateExpression) -> bool {
    update.set.is_empty() && update.add.is_empty()
}

/// The item an update leaves of the item stored at `key` (`None`: an update that only removes,
/// of an item that does not exist, leaves none).
pub fn updated_item(table: &Table, key: &Item, update: &UpdateExpression) -> Result<Option<Item>> {
    let stored = table.key.exact_key(key)?;
    match table.items.get(&stored) {
        None if removes_only(update) => Ok(None),
        old => apply_update(update, old.unwrap_or(key)).map(Some),
    }
}

/// Prepares an `UpdateItem`. A missing item is created from its key (an upsert), unless the
/// condition prevents it or the update only removes attributes ([`removes_only`]).
///
/// The index keys the update leaves (their type, an empty value, their size) are checked before
/// the condition, and everything else about the updated item after it: a result out of range, a
/// missing parent (measured in eu-north-1 on 2026-12-22 and 2026-12-23, rounds 6 and 7: update-gk-*,
/// tx-gk-*, update-precision-condition, tx-remove-missing-parent-condition).
pub fn prepare_update(
    table: &Table,
    key: &Item,
    update: Option<&UpdateExpression>,
    condition: Option<&Condition>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<Prepared, Failure> {
    let stored = table.key.exact_key(key)?;
    let old = table.items.get(&stored);
    let updated = update.map(|update| updated_item(table, key, update));
    if let Some(Ok(Some(new))) = &updated {
        for index in &table.indexes {
            index.check_item(new, true)?;
        }
    }
    check_condition(condition, old, return_on_failure)?;
    let new = match updated {
        Some(updated) => match updated? {
            Some(new) => new,
            None => {
                // Nothing is written, but the key is held to its limits as for any other update.
                table.validate_updated(key)?;
                return Ok(Prepared::write(table, stored, None, Vec::new()));
            }
        },
        None => old.unwrap_or(key).clone(),
    };
    // An item without an update (a key alone) is written as given; an updated one has the
    // update's messages.
    if update.is_some() {
        table.validate_updated(&new)?
    } else {
        table.validate_item(&new)?
    };
    table.check_local_index_size(&new, update.is_some())?;
    let updated_paths = update.map_or_else(Vec::new, |update| update.paths().cloned().collect());
    Ok(Prepared::write(table, stored, Some(new), updated_paths))
}

/// Applies a prepared write and records its capacity. Returns the item it replaced or deleted
/// (condition checks write nothing and return `None`).
pub fn apply(state: &mut State, prepared: Prepared, meter: &mut CapacityMeter, multiplier: f64) -> Option<Item> {
    let at = state.clock.now();
    let table = state.tables.get_mut(&prepared.table)?;
    if !prepared.writes {
        return None;
    }
    let old = table.write(&prepared.key, prepared.new, at);
    let table = &*table;
    meter.write(table, old.as_ref(), table.items.get(&prepared.key), multiplier);
    old
}

/// DynamoDB's request-validation envelope of single-item writes (`PutItem`, `UpdateItem`,
/// `DeleteItem`): their expression and placeholder errors read "1 validation error detected: ..."
/// (captured by dynoxide-rs in us-east-1 and eu-west-2, and measured, docs/parity), where reads and
/// transactions send them bare.
fn enveloped(error: Error) -> Error {
    const ENVELOPE: &str = "1 validation error detected: ";
    match error {
        Error::Service(mut service)
            if service.code == "ValidationException" && !service.message.starts_with(ENVELOPE) =>
        {
            service.message = format!("{ENVELOPE}{}", service.message);
            Error::Service(service)
        }
        other => other,
    }
}

/// [`enveloped`] for the attribute names of an item DynamoDB refuses (empty, 64 KB or more), and
/// not for the item's other errors ("Item size has exceeded the maximum allowed size" is bare).
fn enveloped_names(error: Error) -> Error {
    let message = error.as_service().map(|service| service.message.as_str());
    if message.is_some_and(|message| message == crate::expr::EMPTY_NAME || message == crate::expr::NAME_TOO_LARGE) {
        enveloped(error)
    } else {
        error
    }
}

/// `PutItem` and `DeleteItem` only return the old item.
fn check_return_values(return_values: ReturnValues) -> Result<()> {
    if !matches!(return_values, ReturnValues::None | ReturnValues::AllOld) {
        return Err(Error::validation_exception("ReturnValues can only be ALL_OLD or NONE"));
    }
    Ok(())
}

/// `GetItem`.
pub fn get_item(state: &State, input: &GetItemInput) -> Result<GetItemOutput> {
    let table = state.table(&input.table_name)?;
    let parsed = parse_request(
        ExpressionInput { projection: input.projection_expression.as_deref(), ..Default::default() },
        &input.expression_attribute_names,
        &Default::default(),
    )?;
    check_read_paths(table, None, &parsed)?;
    let key = table.key.exact_key(&input.key)?;
    let found = table.items.get(&key);
    let mut meter = CapacityMeter::default();
    meter.read(&table.name, None, read_units(found.map_or(0, item_size), input.consistent_read));
    let item = found.map(|item| match &parsed.projection {
        Some(paths) => project(item, paths),
        None => item.clone(),
    });
    Ok(GetItemOutput { item, consumed_capacity: meter.table_report(&table.name, input.return_consumed_capacity) })
}

/// `PutItem`.
pub fn put_item(state: &mut State, input: PutItemInput) -> Result<WriteItemOutput> {
    check_return_values(input.return_values)?;
    let parsed = parse_request(
        ExpressionInput { condition: input.condition_expression.as_deref(), ..Default::default() },
        &input.expression_attribute_names,
        &input.expression_attribute_values,
    )
    .map_err(enveloped)?;
    let table = state.table(&input.table_name)?;
    check_write_paths(table, &parsed)?;
    let mut meter = CapacityMeter::default();
    let prepared =
        prepare_put(table, input.item, parsed.condition.as_ref(), input.return_values_on_condition_check_failure)
            .map_err(Failure::into_error)
            .map_err(enveloped_names)?;
    let metrics = if input.return_item_collection_metrics {
        prepared.new.as_ref().and_then(|item| table.item_collection_metrics(item))
    } else {
        None
    };
    let table_name = prepared.table.clone();
    let old = apply(state, prepared, &mut meter, 1.0);
    Ok(WriteItemOutput {
        attributes: if input.return_values == ReturnValues::AllOld { old } else { None },
        consumed_capacity: meter.table_report(&table_name, input.return_consumed_capacity),
        item_collection_metrics: metrics,
    })
}

/// `DeleteItem`.
pub fn delete_item(state: &mut State, input: DeleteItemInput) -> Result<WriteItemOutput> {
    check_return_values(input.return_values)?;
    let parsed = parse_request(
        ExpressionInput { condition: input.condition_expression.as_deref(), ..Default::default() },
        &input.expression_attribute_names,
        &input.expression_attribute_values,
    )
    .map_err(enveloped)?;
    let table = state.table(&input.table_name)?;
    check_write_paths(table, &parsed)?;
    let mut meter = CapacityMeter::default();
    let prepared =
        prepare_delete(table, &input.key, parsed.condition.as_ref(), input.return_values_on_condition_check_failure)
            .map_err(Failure::into_error)?;
    let metrics = if input.return_item_collection_metrics {
        table.items.get(&prepared.key).and_then(|item| table.item_collection_metrics(item))
    } else {
        None
    };
    let table_name = prepared.table.clone();
    let old = apply(state, prepared, &mut meter, 1.0);
    Ok(WriteItemOutput {
        attributes: if input.return_values == ReturnValues::AllOld { old } else { None },
        consumed_capacity: meter.table_report(&table_name, input.return_consumed_capacity),
        item_collection_metrics: metrics,
    })
}

/// `UpdateItem`.
pub fn update_item(state: &mut State, input: UpdateItemInput) -> Result<WriteItemOutput> {
    let parsed = parse_request(
        ExpressionInput {
            condition: input.condition_expression.as_deref(),
            update: input.update_expression.as_deref(),
            ..Default::default()
        },
        &input.expression_attribute_names,
        &input.expression_attribute_values,
    )
    .map_err(enveloped)?;
    let table = state.table(&input.table_name)?;
    if let Some(update) = &parsed.update {
        // Overlapping and conflicting paths are request validation, in the envelope; an update of
        // a key attribute is refused bare (dynoxide-rs, src/actions/helpers.rs).
        crate::expr::validate_update(update, &[]).map_err(enveloped)?;
        validate_update_for(table, update)?;
        // DynamoDB refuses an update whose request writes more than 400 KB before it reads the item (captured
        // by dynoxide-rs, src/actions/update_item.rs). Only the values count here: what it counted on top of them in
        // October refused updates that it takes since (sizes.update_charge_over_400kb in docs/parity: a value of
        // 409,580 bytes, whose item stays under 400 KB). The item's own size is checked once it is made.
        if update.written_values_size() > MAX_ITEM_SIZE {
            return Err(Error::validation_exception(crate::error::UPDATE_SIZE_MESSAGE));
        }
    }
    // Also for an update that has a condition and no update expression.
    check_write_paths(table, &parsed)?;
    let mut meter = CapacityMeter::default();
    let prepared = prepare_update(
        table,
        &input.key,
        parsed.update.as_ref(),
        parsed.condition.as_ref(),
        input.return_values_on_condition_check_failure,
    )
    .map_err(Failure::into_error)?;
    let metrics = if input.return_item_collection_metrics {
        prepared.new.as_ref().and_then(|item| table.item_collection_metrics(item))
    } else {
        None
    };
    let mut prepared = prepared;
    let paths = std::mem::take(&mut prepared.updated_paths);
    let table_name = prepared.table.clone();
    let key = prepared.key.clone();
    let old = apply(state, prepared, &mut meter, 1.0);
    let new = || state.tables.get(&table_name).and_then(|table| table.items.get(&key));
    let non_empty = |item: Item| (!item.is_empty()).then_some(item);
    let attributes = match input.return_values {
        ReturnValues::None => None,
        ReturnValues::AllOld => old,
        ReturnValues::AllNew => new().cloned(),
        ReturnValues::UpdatedOld => old.and_then(|old| non_empty(project(&old, &paths))),
        ReturnValues::UpdatedNew => new().and_then(|new| non_empty(project(new, &paths))),
    };
    Ok(WriteItemOutput {
        attributes,
        consumed_capacity: meter.table_report(&table_name, input.return_consumed_capacity),
        item_collection_metrics: metrics,
    })
}
