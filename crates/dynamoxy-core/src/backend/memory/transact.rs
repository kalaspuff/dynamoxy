//! `TransactGetItems` and `TransactWriteItems`: all-or-nothing, with cancellation reasons per
//! operation, idempotency tokens and transactional (2x) capacity.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};

use super::State;
use super::items::{
    Failure, Prepared, action_key_error, apply, check_read_paths, prepare_check, prepare_delete, prepare_put,
    prepare_update, updated_item,
};
use super::table::{CapacityMeter, read_units, write_units};
use crate::error::{CancellationReason, Error, Result, ServiceError};
use crate::expr::{
    ExpressionInput, SetValue, UpdateExpression, UpdateOperand, parse_request, project, validate_update,
};
use crate::types::{
    TransactGetItemsInput, TransactGetItemsOutput, TransactWriteItem, TransactWriteItemsInput, TransactWriteItemsOutput,
};
use crate::value::{AttributeValue, Item, item_size};

/// Largest total item size of one transaction (4 MB).
const TRANSACTION_SIZE_LIMIT: usize = 4 * 1024 * 1024;

/// Most item data `TransactGetItems` returns. Its documented 4 MB is 4 MiB less a little that is not
/// the items: measured in eu-north-1 on 2026-12-23 (docs/parity, round 8, tget-limit), eleven items of
/// 4,194,067 bytes in all are returned, and of 4,194,115 refused.
const TRANSACT_GET_SIZE_LIMIT: usize = 4_194_067;

/// DynamoDB's refusal of a `TransactWriteItems` over 4 MB (measured in eu-north-1 on 2026-10-31,
/// docs/parity: eleven updates writing 390 KB each).
fn payload_too_large(size: usize) -> Error {
    invalid(format!("Transaction payload size cannot exceed 4MB. Payload Size: {size}"))
}

fn invalid(message: impl Into<String>) -> Error {
    Error::validation_exception(message)
}

/// The size of the names behind the `#placeholders` of an expression, each as often as it is named.
fn names_size(expression: &str, names: &BTreeMap<String, String>) -> usize {
    let placeholders = expression.split('#').skip(1).map(|rest| {
        let end = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(rest.len());
        &rest[..end]
    });
    placeholders.filter_map(|name| names.get(&format!("#{name}"))).map(String::len).sum()
}

/// The values that an update gives attributes by itself (`SET a = :value`), whatever the item holds.
fn given_values(update: &UpdateExpression) -> Item {
    let given = update.set.iter().filter_map(|(path, value)| match value {
        SetValue::Operand(UpdateOperand::Value(value)) if path.is_top_level() => {
            Some((path.root().to_owned(), value.clone()))
        }
        _ => None,
    });
    given.collect()
}

fn check_count(count: usize) -> Result<()> {
    if count == 0 || count > 100 {
        return Err(invalid(format!(
            "1 validation error detected: Value at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to 100 and greater than or equal to 1 (got {count})"
        )));
    }
    Ok(())
}

/// The reason of an action whose key the table refuses, or none.
fn key_reason(error: Option<&Error>) -> CancellationReason {
    error.map_or_else(CancellationReason::none, validation_reason)
}

/// The `ValidationError` reason of a cancelled transaction for what an action's request may not do.
fn validation_reason(error: &Error) -> CancellationReason {
    let message = match error {
        Error::Service(service) => service.message.clone(),
        other => other.to_string(),
    };
    CancellationReason { code: "ValidationError".into(), message: Some(message), item: None }
}

/// `TransactGetItems`.
pub fn transact_get_items(state: &State, input: &TransactGetItemsInput) -> Result<TransactGetItemsOutput> {
    check_count(input.transact_items.len())?;
    let mut seen = BTreeSet::new();
    let mut parsed = Vec::with_capacity(input.transact_items.len());
    let (mut key_reasons, mut invalid_key) = (Vec::with_capacity(input.transact_items.len()), false);
    for get in &input.transact_items {
        let table = state.table(&get.table_name)?;
        let key = table.key.exact_key(&get.key)?;
        // A key over its size limit cancels the transaction (measured in eu-north-1 on 2026-12-23,
        // round 8, key-pk-big-get, key-sk-big-get).
        let too_large = table.key.transaction_key(&get.key)?.err();
        invalid_key |= too_large.is_some();
        key_reasons.push(key_reason(too_large.as_ref()));
        if !seen.insert((get.table_name.clone(), key.clone())) {
            return Err(invalid("Transaction request cannot include multiple operations on one item"));
        }
        let expressions = parse_request(
            ExpressionInput { projection: get.projection_expression.as_deref(), ..Default::default() },
            &get.expression_attribute_names,
            &Default::default(),
        )?;
        check_read_paths(table, None, &expressions)?;
        parsed.push((table, key, expressions.projection));
    }
    if invalid_key {
        return Err(ServiceError::transaction_canceled(key_reasons).into());
    }
    let mut meter = CapacityMeter::default();
    let mut responses = Vec::with_capacity(parsed.len());
    let mut returned = 0;
    for (table, key, projection) in parsed {
        let found = table.items.get(&key);
        meter.read(&table.name, None, 2.0 * read_units(found.map_or(0, item_size), true));
        // A projection that matches nothing of an item returns no item, where GetItem returns
        // an empty one (measured in eu-north-1 on 2026-12-22, round 6, tget-empty-projection).
        let response = found
            .map(|item| match &projection {
                Some(paths) => project(item, paths),
                None => item.clone(),
            })
            .filter(|item| !item.is_empty());
        returned += response.as_ref().map_or(0, item_size);
        responses.push(response);
    }
    // DynamoDB refuses to return more than 4 MB (measured in eu-north-1 on 2026-10-31,
    // docs/parity: eleven 390 KB items). Counted here as the size of the items returned (round 2:
    // the items, not the response). A `TransactWriteItems` of exactly 4 MiB is taken (round 7, tw-4mib).
    if returned > TRANSACT_GET_SIZE_LIMIT {
        return Err(invalid("Payload in response is too large."));
    }
    Ok(TransactGetItemsOutput { responses, consumed_capacity: meter.reports(input.return_consumed_capacity) })
}

/// A hash of every parameter of a transaction's operations (an idempotency token may only be
/// reused for the same request).
pub fn fingerprint(input: &TransactWriteItemsInput) -> u64 {
    let mut hasher = DefaultHasher::new();
    input.transact_items.len().hash(&mut hasher);
    for operation in &input.transact_items {
        let (kind, item, update) = match operation {
            TransactWriteItem::ConditionCheck { key, .. } => (0u8, key, None),
            TransactWriteItem::Put { item, .. } => (1, item, None),
            TransactWriteItem::Delete { key, .. } => (2, key, None),
            TransactWriteItem::Update { key, update_expression, .. } => (3, key, Some(update_expression)),
        };
        let target = operation.target();
        kind.hash(&mut hasher);
        target.table_name.hash(&mut hasher);
        target.condition_expression.hash(&mut hasher);
        target.expression_attribute_names.hash(&mut hasher);
        target.expression_attribute_values.len().hash(&mut hasher);
        for (placeholder, value) in &target.expression_attribute_values {
            placeholder.hash(&mut hasher);
            hash_value(value, &mut hasher);
        }
        target.return_values_on_condition_check_failure.hash(&mut hasher);
        hash_item(item, &mut hasher);
        update.hash(&mut hasher);
    }
    hasher.finish()
}

fn hash_item(item: &Item, hasher: &mut DefaultHasher) {
    item.len().hash(hasher);
    for (name, value) in item {
        name.hash(hasher);
        hash_value(value, hasher);
    }
}

pub(super) fn hash_value(value: &AttributeValue, hasher: &mut DefaultHasher) {
    std::mem::discriminant(value).hash(hasher);
    match value {
        AttributeValue::S(text) => text.hash(hasher),
        AttributeValue::N(number) => number.hash(hasher),
        AttributeValue::B(bytes) => bytes.hash(hasher),
        AttributeValue::Bool(flag) => flag.hash(hasher),
        AttributeValue::Null => {}
        AttributeValue::L(values) => {
            values.len().hash(hasher);
            for value in values {
                hash_value(value, hasher);
            }
        }
        AttributeValue::M(item) => hash_item(item, hasher),
        AttributeValue::Ss(values) => values.hash(hasher),
        AttributeValue::Ns(values) => values.hash(hasher),
        AttributeValue::Bs(values) => values.hash(hasher),
    }
}

/// `TransactWriteItems`.
pub fn transact_write_items(state: &mut State, input: TransactWriteItemsInput) -> Result<TransactWriteItemsOutput> {
    check_count(input.transact_items.len())?;
    let token = match &input.client_request_token {
        Some(token) if token.is_empty() || token.len() > 36 => {
            return Err(invalid(
                "1 validation error detected: Value at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36 and greater than or equal to 1",
            ));
        }
        token => token.clone(),
    };
    let request_fingerprint = fingerprint(&input);
    let current = state.clock.now();
    // Request-level validation: expressions, keys, duplicate items, size.
    let mut seen = BTreeSet::new();
    let mut parsed = Vec::with_capacity(input.transact_items.len());
    let (mut key_reasons, mut invalid_key) = (Vec::with_capacity(input.transact_items.len()), false);
    let (mut total_size, mut invalid_index_key) = (0usize, false);
    for operation in &input.transact_items {
        let target = operation.target();
        if matches!(operation, TransactWriteItem::ConditionCheck { .. }) && target.condition_expression.is_none() {
            return Err(invalid(
                "1 validation error detected: Value null at 'transactItems.member.conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null",
            ));
        }
        let expressions = parse_request(
            ExpressionInput {
                condition: target.condition_expression.as_deref(),
                update: match operation {
                    TransactWriteItem::Update { update_expression, .. } => Some(update_expression.as_str()),
                    _ => None,
                },
                ..Default::default()
            },
            &target.expression_attribute_names,
            &target.expression_attribute_values,
        )?;
        let table = state.table(&target.table_name)?;
        let key = match operation {
            TransactWriteItem::Put { item, .. } => table.validate_transaction_put(item)?,
            TransactWriteItem::ConditionCheck { key, .. }
            | TransactWriteItem::Delete { key, .. }
            | TransactWriteItem::Update { key, .. } => table.key.transaction_key(key)?,
        };
        if let Some(update) = &expressions.update {
            validate_update(update, &[])?;
            // An update that sets an index key to an empty value refuses the whole request, also
            // when its condition fails or another action's does (measured in eu-north-1 on
            // 2026-12-22, round 6, tx-index-key-empty*); a value of the wrong type or over the key
            // size limits cancels it with a reason (prepare_update; round 7, tx-gk-big-*,
            // tx-lk-big-*).
            if let TransactWriteItem::Update { key, .. } = operation
                && let Ok(Some(new)) = updated_item(table, key, update)
            {
                for index in &table.indexes {
                    index.check_empty_values(&new, true)?;
                }
            }
        }
        // DynamoDB's payload size, from the request alone (measured in eu-north-1 on 2026-12-24,
        // docs/parity): a put's item, another action's key, and of each expression its text as
        // sent, every value as often as it is named, and the name behind a `#placeholder` (measured in
        // eu-north-1 on 2026-12-25, run 6, payload_updates_placeholder: named once in each action, so
        // that a name counts as often as it is named follows the values).
        let update_text = match operation {
            TransactWriteItem::Update { update_expression, .. } => Some(update_expression),
            _ => None,
        };
        let texts = target.condition_expression.iter().chain(update_text);
        total_size += texts.map(|text| names_size(text, &target.expression_attribute_names)).sum::<usize>();
        total_size += target.condition_expression.as_ref().map_or(0, String::len);
        total_size += expressions.condition.as_ref().map_or(0, crate::expr::condition_values_size);
        total_size += match operation {
            TransactWriteItem::Put { item, .. } => item_size(item),
            TransactWriteItem::Update { key, update_expression, .. } => {
                let values = expressions.update.as_ref().map_or(0, UpdateExpression::values_size);
                item_size(key) + update_expression.len() + values
            }
            TransactWriteItem::ConditionCheck { key, .. } | TransactWriteItem::Delete { key, .. } => item_size(key),
        };
        let refused_by_an_index =
            |given: &Item| table.indexes.iter().any(|index| index.check_item(given, false).is_err());
        invalid_index_key |= match operation {
            TransactWriteItem::Put { item, .. } => refused_by_an_index(item),
            TransactWriteItem::Update { .. } => {
                expressions.update.as_ref().is_some_and(|update| refused_by_an_index(&given_values(update)))
            }
            _ => false,
        };
        invalid_key |= key.is_err();
        key_reasons.push(key_reason(key.as_ref().err()));
        if let Ok(key) = key
            && !seen.insert((target.table_name.clone(), key))
        {
            return Err(invalid("Transaction request cannot include multiple operations on one item"));
        }
        parsed.push(expressions);
    }
    if total_size > TRANSACTION_SIZE_LIMIT {
        return Err(payload_too_large(total_size));
    }

    // What the table's key refuses cancels the transaction before anything else is looked at: the
    // token, which stays unused (tok8-reason-*), and the conditions of the other actions
    // (key-*-after-failing; both measured in eu-north-1 on 2026-12-23, round 8).
    if invalid_key {
        return Err(ServiceError::transaction_canceled(key_reasons).into());
    }
    // An index key that a put or an update's `SET key = :value` gives the wrong type is refused before the token is
    // looked at too, which stays unused, though the reasons of the other actions are given (measured in eu-north-1 on
    // 2026-12-24 and 2026-12-25, tokens.reason_index_key*; an operand of the wrong type uses the token,
    // reason_operand*).
    let token = token.filter(|_| !invalid_index_key);
    if let Some(token) = &token
        && let Some(sizes) = state.tokens.replayed(token, request_fingerprint, current)?
    {
        // A replay of a transaction that succeeded: nothing is written again, and DynamoDB bills
        // it as a transactional read of the items the first call wrote (2 units per 4 KB, of the
        // larger of each item's old and new image), in the replay's own capacity mode.
        let mut meter = CapacityMeter::default();
        for (table, size) in sizes {
            meter.read(table, None, 2.0 * read_units(*size, true));
        }
        return Ok(TransactWriteItemsOutput {
            consumed_capacity: meter.reports(input.return_consumed_capacity),
            ..TransactWriteItemsOutput::default()
        });
    }

    // Prepare every operation; any failure cancels the whole transaction. Every operation gets
    // its own reason here. DynamoDB does not always look at the others once one is invalid: beside
    // a ValidationError, a put whose condition fails was reported ConditionalCheckFailed in round 6
    // (tx-reasons-validation-condition) and None in round 7 (tx-gk-big-update-other-fails).
    let mut prepared: Vec<Prepared> = Vec::with_capacity(parsed.len());
    let mut reasons = Vec::with_capacity(parsed.len());
    let mut canceled = false;
    for (operation, expressions) in input.transact_items.iter().zip(&parsed) {
        let target = operation.target();
        let table = state.table(&target.table_name)?;
        let on_failure = target.return_values_on_condition_check_failure;
        let condition = expressions.condition.as_ref();
        let result = match operation {
            _ if let Some(error) = action_key_error(table, expressions) => Err(Failure::Invalid(error)),
            TransactWriteItem::ConditionCheck { key, .. } => prepare_check(table, key, condition, on_failure),
            TransactWriteItem::Put { item, .. } => prepare_put(table, item.clone(), condition, on_failure),
            TransactWriteItem::Delete { key, .. } => prepare_delete(table, key, condition, on_failure),
            TransactWriteItem::Update { key, .. } => {
                prepare_update(table, key, expressions.update.as_ref(), condition, on_failure)
            }
        };
        match result {
            Ok(write) => {
                reasons.push(CancellationReason::none());
                prepared.push(write);
            }
            Err(Failure::Condition(item)) => {
                canceled = true;
                reasons.push(CancellationReason {
                    code: "ConditionalCheckFailed".into(),
                    message: Some("The conditional request failed".into()),
                    item,
                });
            }
            Err(Failure::Invalid(error)) => {
                canceled = true;
                reasons.push(validation_reason(&error));
            }
        }
    }
    if canceled {
        if let Some(token) = token {
            state.tokens.record(token, request_fingerprint, current, None);
        }
        return Err(ServiceError::transaction_canceled(reasons).into());
    }
    let mut meter = CapacityMeter::default();
    let mut output = TransactWriteItemsOutput::default();
    let mut sizes = Vec::with_capacity(prepared.len());
    for write in prepared {
        if input.return_item_collection_metrics
            && write.writes
            && let Some(table) = state.tables.get(&write.table)
            && table.has_item_collections()
        {
            let reported = output.item_collection_metrics.entry(write.table.clone()).or_default();
            table.report_item_collection(&write.key, reported);
        }
        if write.writes {
            let old = state.tables.get(&write.table).and_then(|table| table.items.get(&write.key)).map_or(0, item_size);
            sizes.push((write.table.clone(), old.max(write.new.as_ref().map_or(0, item_size))));
            apply(state, write, &mut meter, 2.0);
        } else {
            // A condition check costs what a write of the item would (measured in eu-north-1 on 2026-12-25,
            // docs/parity, run 6, units_condition_check).
            sizes.push((write.table.clone(), write.read_size));
            meter.write_of(&write.table, 2.0 * write_units(write.read_size));
        }
    }
    if let Some(token) = token {
        state.tokens.record(token, request_fingerprint, current, Some(sizes));
    }
    output.consumed_capacity = meter.reports(input.return_consumed_capacity);
    Ok(output)
}
