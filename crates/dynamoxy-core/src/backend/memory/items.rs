//! Single-item reads and writes. Writes are split into *prepare* (validate, evaluate the
//! condition, compute the new item) and *apply*, so that transactions can prepare every
//! operation before applying any.

use super::State;
use super::table::{CapacityMeter, StoredKey, Table, read_units};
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

/// The paths an update reads: its `SET` operands.
fn update_sources(update: &UpdateExpression) -> Vec<&Path> {
    fn operand<'a>(value: &'a UpdateOperand, paths: &mut Vec<&'a Path>) {
        match value {
            UpdateOperand::Path(path) => paths.push(path),
            UpdateOperand::Value(_) => {}
            UpdateOperand::IfNotExists(path, fallback) => {
                paths.push(path);
                operand(fallback, paths);
            }
            UpdateOperand::ListAppend(left, right) => {
                operand(left, paths);
                operand(right, paths);
            }
        }
    }
    let mut paths = Vec::new();
    for (_, value) in &update.set {
        match value {
            SetValue::Operand(value) => operand(value, &mut paths),
            SetValue::Plus(left, right) | SetValue::Minus(left, right) => {
                operand(left, &mut paths);
                operand(right, &mut paths);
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

/// The paths of an update (its targets and `SET` operands), condition and filter, which may not
/// lead into an index key.
fn expression_paths(parsed: &ParsedExpressions) -> Vec<&Path> {
    let mut paths: Vec<&Path> = Vec::new();
    if let Some(update) = &parsed.update {
        // The table's own key attributes as targets are refused before ("Cannot update attribute").
        paths.extend(update_sources(update));
        paths.extend(update.paths());
    }
    for condition in [&parsed.condition, &parsed.filter].into_iter().flatten() {
        paths.extend(condition_paths(condition));
    }
    paths
}

/// Refuses a path into a key attribute (`pk.x`, `gk[0]`) before any item is read: key attributes
/// are scalars. DynamoDB refuses a path into one of the table's key attributes anywhere, a
/// projection included (`Key: pk`), and a path into an index key in a condition, naming it `Key`
/// too (`PutItem` with `attribute_exists(gk.x)`), but takes one in a projection (`GetItem`
/// projecting `gk[0]` returns an empty item): measured in eu-north-1 on 2026-12-22, round 6,
/// keypath-*. Paths into index keys in filters and updates are refused like conditions (round 7
/// asks). Transactions check the index keys per action ([`index_key_path`]): with
/// `index_keys: false` only the table's key attributes are checked.
pub fn check_key_paths(table: &Table, parsed: &ParsedExpressions, index_keys: bool) -> Result<()> {
    let expressions = expression_paths(parsed);
    let projection = parsed.projection.iter().flatten();
    for path in expressions.iter().copied().chain(projection).filter(|path| !path.is_top_level()) {
        if table.key.has(path.root()) {
            return Err(key_path_error("Key", path.root()));
        }
    }
    if index_keys && let Some(root) = index_key_root(table, &expressions) {
        return Err(key_path_error("Key", root));
    }
    Ok(())
}

fn index_key_root<'a>(table: &Table, paths: &[&'a Path]) -> Option<&'a str> {
    paths
        .iter()
        .filter(|path| !path.is_top_level())
        .map(|path| path.root())
        .find(|root| table.indexes.iter().any(|index| index.key.has(root)))
}

/// A transaction action's path into an index key, in its condition or update: DynamoDB cancels the
/// transaction with a `ValidationError` reason naming it `IndexKey` (measured in eu-north-1 on
/// 2026-12-22, round 6, keypath-transaction: a `ConditionCheck` of `attribute_exists(gk.x)`).
pub fn index_key_path(table: &Table, parsed: &ParsedExpressions) -> Option<Error> {
    index_key_root(table, &expression_paths(parsed)).map(|root| key_path_error("IndexKey", root))
}

/// Validates an update against the table's key (before any item is looked at).
pub fn validate_update_for(table: &Table, update: &UpdateExpression) -> Result<()> {
    validate_update(update, &table.key.names())
}

/// Whether an update only removes (`REMOVE` and `DELETE` actions): of an item that does not
/// exist, it changes nothing and adds no item. DynamoDB answers `REMOVE a` of a missing item with
/// no item and `ALL_NEW` attributes, and `REMOVE q.x` (whose parent is missing) without an error
/// (measured in eu-north-1 on 2026-12-22, round 6, remove-creates and remove-missing-item);
/// `DELETE` is taken alike (round 7 asks).
pub fn removes_only(update: &UpdateExpression) -> bool {
    update.set.is_empty() && update.add.is_empty()
}

/// Applies `update` to the stored item `old`, or to the key of an item that does not exist: then
/// its `REMOVE` and `DELETE` actions have nothing to act on and are left out, nested paths whose
/// parent is missing included (DynamoDB takes `REMOVE q.x` of a missing item: round 6,
/// remove-missing-item; with a `SET` beside it, round 7 asks).
fn apply_to(update: &UpdateExpression, old: Option<&Item>, key: &Item) -> Result<Item> {
    match old {
        Some(old) => apply_update(update, old),
        None if update.remove.is_empty() && update.delete.is_empty() => apply_update(update, key),
        None => {
            let setting = UpdateExpression { remove: Vec::new(), delete: Vec::new(), ..update.clone() };
            apply_update(&setting, key)
        }
    }
}

/// The item an update leaves of the item stored at `key` (`None`: an update that only removes,
/// of an item that does not exist, leaves none).
pub fn updated_item(table: &Table, key: &Item, update: &UpdateExpression) -> Result<Option<Item>> {
    let stored = table.key.exact_key(key)?;
    match table.items.get(&stored) {
        None if removes_only(update) => Ok(None),
        old => apply_to(update, old, key).map(Some),
    }
}

/// Prepares an `UpdateItem`. A missing item is created from its key (an upsert), unless the
/// condition prevents it or the update only removes attributes ([`removes_only`]).
/// `index_first`: a transaction's update, which DynamoDB cancels for an index key of the wrong
/// type before it evaluates the condition (measured in eu-north-1 on 2026-12-22, round 6,
/// tx-index-key-type-condition); a single `UpdateItem` checks the condition first.
pub fn prepare_update(
    table: &Table,
    key: &Item,
    update: Option<&UpdateExpression>,
    condition: Option<&Condition>,
    return_on_failure: ReturnValuesOnConditionCheckFailure,
    index_first: bool,
) -> Result<Prepared, Failure> {
    let stored = table.key.exact_key(key)?;
    let old = table.items.get(&stored);
    if index_first
        && let Some(update) = update
        && let Ok(Some(new)) = updated_item(table, key, update)
    {
        for index in &table.indexes {
            index.check_item(&new, true)?;
        }
    }
    check_condition(condition, old, return_on_failure)?;
    if old.is_none() && update.is_some_and(removes_only) {
        // Nothing is written, but the key is held to its limits as for any other update.
        table.validate_updated(key)?;
        return Ok(Prepared::write(table, stored, None, Vec::new()));
    }
    let base = old.unwrap_or(key);
    let (new, updated_paths) = match update {
        Some(update) => (apply_to(update, old, key)?, update.paths().cloned().collect()),
        None => (base.clone(), Vec::new()),
    };
    // An item without an update (a key alone) is written as given; an updated one has the
    // update's messages.
    if update.is_some() {
        table.validate_updated(&new)?
    } else {
        table.validate_item(&new)?
    };
    table.check_local_index_size(&new, update.is_some())?;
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
    check_key_paths(table, &parsed, true)?;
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
    check_key_paths(table, &parsed, true)?;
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
    check_key_paths(table, &parsed, true)?;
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
        // DynamoDB holds an update to 400 KB by what its request carries before it reads the item
        // (captured by dynoxide-rs, src/actions/update_item.rs).
        if update.request_charge() > MAX_ITEM_SIZE {
            return Err(Error::validation_exception(crate::error::UPDATE_SIZE_MESSAGE));
        }
    }
    // Also for an update that has a condition and no update expression.
    check_key_paths(table, &parsed, true)?;
    let mut meter = CapacityMeter::default();
    let prepared = prepare_update(
        table,
        &input.key,
        parsed.update.as_ref(),
        parsed.condition.as_ref(),
        input.return_values_on_condition_check_failure,
        false,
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
