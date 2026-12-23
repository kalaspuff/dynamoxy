//! Applies an [`UpdateExpression`] to an item, with DynamoDB's semantics.
//!
//! All right-hand sides are evaluated against the item *before* the update (so
//! `SET a = b, b = a` swaps two attributes), then `SET`, `REMOVE`, `ADD` and `DELETE` are applied.
//! `SET` of list elements goes in order of their index (`SET l[4] = :b, l[3] = :a` past the end
//! appends `a`, then `b`), and `REMOVE` of list elements uses the original indexes.

use std::collections::HashSet;
use std::hash::Hash;

use super::ast::{Condition, Operand, Path, PathElement, SetValue, UpdateExpression, UpdateOperand};
use super::eval::resolve;
use crate::error::{Error, Result};
use crate::value::{AttributeValue, Item, Number, value_size};

fn invalid(message: impl std::fmt::Display) -> Error {
    Error::validation_exception(format!("Invalid UpdateExpression: {message}"))
}

fn invalid_path() -> Error {
    Error::validation_exception("The document path provided in the update expression is invalid for update")
}

fn missing_attribute() -> Error {
    Error::validation_exception("The provided expression refers to an attribute that does not exist in the item")
}

fn incorrect_type() -> Error {
    Error::validation_exception("An operand in the update expression has an incorrect data type")
}

/// Whether applying `update` twice in a row has the effect of applying it once, so that a request
/// that may have been applied can be sent again.
///
/// Not idempotent: `ADD` of a number, an action whose value reads a path the update writes
/// (`SET n = n + :one`, `SET l = list_append(l, :v)`, `SET a = b, b = a`), and actions on a list
/// element: `REMOVE l[0]` removes the next element too, `SET l[5]` and `ADD l[5]` past the end
/// append, and `DELETE l[0]` of every element of the set there removes the list's element, so
/// that the next one takes its place. Idempotent are `SET a = if_not_exists(a, :v)` (once `a`
/// exists, it stays) and actions on an attribute of a map in a list (`ADD l[0].tags :v`), which
/// leave the list's elements where they are.
pub fn is_idempotent(update: &UpdateExpression) -> bool {
    let on_element = |path: &Path| matches!(path.0.last(), Some(PathElement::Index(_)));
    if update.add.iter().any(|(path, value)| matches!(value, AttributeValue::N(_)) || on_element(path))
        || update.delete.iter().any(|(path, _)| on_element(path))
        || update.remove.iter().any(on_element)
        || update.set.iter().any(|(path, _)| on_element(path))
    {
        return false;
    }
    let written: Vec<&Path> = update.paths().collect();
    update.set.iter().all(|(target, value)| {
        let mut read = Vec::new();
        match value {
            SetValue::Operand(UpdateOperand::IfNotExists(path, fallback)) if path == target => {
                read_paths(fallback, &mut read);
            }
            SetValue::Operand(operand) => read_paths(operand, &mut read),
            SetValue::Plus(left, right) | SetValue::Minus(left, right) => {
                read_paths(left, &mut read);
                read_paths(right, &mut read);
            }
        }
        read.iter().all(|path| written.iter().all(|other| !overlap(path, other)))
    })
}

/// The paths an operand reads.
fn read_paths<'a>(operand: &'a UpdateOperand, out: &mut Vec<&'a Path>) {
    match operand {
        UpdateOperand::Path(path) => out.push(path),
        UpdateOperand::Value(_) => {}
        UpdateOperand::IfNotExists(path, fallback) => {
            out.push(path);
            read_paths(fallback, out);
        }
        UpdateOperand::ListAppend(first, second) => {
            read_paths(first, out);
            read_paths(second, out);
        }
    }
}

/// Whether one path is the other or leads into it (`a` and `a.b`).
fn overlap(left: &Path, right: &Path) -> bool {
    let shared = left.0.len().min(right.0.len());
    left.0[..shared] == right.0[..shared]
}

/// Checks an update before applying it: key attributes are not touched, no two actions write
/// overlapping paths, `ADD` takes numbers or sets, `DELETE` takes sets, and arithmetic and
/// `list_append` take no value of another type.
pub fn validate_update(update: &UpdateExpression, key_names: &[&str]) -> Result<()> {
    let paths: Vec<&Path> = update.paths().collect();
    for path in &paths {
        if key_names.contains(&path.root()) {
            return Err(Error::validation_exception(format!(
                "One or more parameter values were invalid: Cannot update attribute {}. This attribute is part of the key",
                path.root()
            )));
        }
    }
    for (index, first) in paths.iter().enumerate() {
        for second in &paths[index + 1..] {
            // Two identical paths "overlap" too (measured in eu-north-1 on 2026-12-22, round 6:
            // `SET a = :v, a = :v`, path one: [a], path two: [a]).
            if first == second || first.is_prefix_of(second) || second.is_prefix_of(first) {
                return Err(invalid(format!(
                    "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: {}, path two: {}",
                    first.error_notation(),
                    second.error_notation()
                )));
            }
        }
    }
    for (_, value) in &update.add {
        if !matches!(value, AttributeValue::N(_)) && !value.is_set() {
            return Err(invalid(format!(
                "Incorrect operand type for operator or function; operator: ADD, operand type: {}, typeSet: ALLOWED_FOR_ADD_OPERAND",
                value.value_type().error_name()
            )));
        }
    }
    for (_, value) in &update.delete {
        if !value.is_set() {
            return Err(invalid(format!(
                "Incorrect operand type for operator or function; operator: DELETE, operand type: {}",
                value.value_type().error_name()
            )));
        }
    }
    for (_, value) in &update.set {
        match value {
            SetValue::Operand(operand) => check_operand_types(operand)?,
            SetValue::Plus(left, right) => check_arithmetic_types("+", left, right)?,
            SetValue::Minus(left, right) => check_arithmetic_types("-", left, right)?,
        }
    }
    Ok(())
}

/// Refuses a value of the request that arithmetic cannot take, before any item is read. An
/// attribute of the wrong type fails once the item is known ([`incorrect_type`]).
fn check_arithmetic_types(operator: &str, left: &UpdateOperand, right: &UpdateOperand) -> Result<()> {
    for operand in [left, right] {
        check_operand_types(operand)?;
        if let UpdateOperand::Value(value) = operand
            && !matches!(value, AttributeValue::N(_))
        {
            return Err(invalid(format!(
                "Incorrect operand type for operator or function; operator: {operator}, operand type: {}",
                value.value_type().error_name()
            )));
        }
    }
    Ok(())
}

/// Refuses a value of the request that is not a list as an operand of `list_append`
/// (`list_append(:s, :s)`: measured in eu-north-1 on 2026-12-23, round 7, append-strings).
fn check_operand_types(operand: &UpdateOperand) -> Result<()> {
    match operand {
        UpdateOperand::Path(_) | UpdateOperand::Value(_) => Ok(()),
        UpdateOperand::IfNotExists(_, fallback) => check_operand_types(fallback),
        UpdateOperand::ListAppend(first, second) => {
            for operand in [first, second] {
                check_operand_types(operand)?;
                if let UpdateOperand::Value(value) = &**operand
                    && !matches!(value, AttributeValue::L(_))
                {
                    return Err(invalid(format!(
                        "Incorrect operand type for operator or function; operator or function: list_append, operand type: {}",
                        value.value_type().as_str()
                    )));
                }
            }
            Ok(())
        }
    }
}

fn evaluate_operand(operand: &UpdateOperand, item: &Item) -> Result<AttributeValue> {
    match operand {
        UpdateOperand::Path(path) => resolve(item, path).cloned().ok_or_else(missing_attribute),
        UpdateOperand::Value(value) => Ok(value.clone()),
        UpdateOperand::IfNotExists(path, fallback) => match resolve(item, path) {
            Some(value) => Ok(value.clone()),
            None => evaluate_operand(fallback, item),
        },
        UpdateOperand::ListAppend(first, second) => {
            let first = evaluate_operand(first, item)?;
            let second = evaluate_operand(second, item)?;
            match (first, second) {
                (AttributeValue::L(mut first), AttributeValue::L(second)) => {
                    first.extend(second);
                    Ok(AttributeValue::L(first))
                }
                _ => Err(incorrect_type()),
            }
        }
    }
}

fn evaluate_set_value(value: &SetValue, item: &Item) -> Result<AttributeValue> {
    let arithmetic = |left: &UpdateOperand, right: &UpdateOperand| -> Result<(Number, Number)> {
        match (evaluate_operand(left, item)?, evaluate_operand(right, item)?) {
            (AttributeValue::N(left), AttributeValue::N(right)) => Ok((left, right)),
            _ => Err(incorrect_type()),
        }
    };
    match value {
        SetValue::Operand(operand) => evaluate_operand(operand, item),
        SetValue::Plus(left, right) => {
            let (left, right) = arithmetic(left, right)?;
            Ok(AttributeValue::N(left.checked_add(&right).map_err(arithmetic_error)?))
        }
        SetValue::Minus(left, right) => {
            let (left, right) = arithmetic(left, right)?;
            Ok(AttributeValue::N(left.checked_sub(&right).map_err(arithmetic_error)?))
        }
    }
}

/// The container that holds the last element of `path`, creating nothing.
fn parent_mut<'a>(item: &'a mut Item, path: &Path) -> Option<&'a mut AttributeValue> {
    let elements = &path.0[..path.0.len() - 1];
    let Some((PathElement::Name(root), rest)) = elements.split_first() else { return None };
    let mut current = item.get_mut(root)?;
    for element in rest {
        current = match (element, current) {
            (PathElement::Name(name), AttributeValue::M(map)) => map.get_mut(name)?,
            (PathElement::Index(index), AttributeValue::L(list)) => list.get_mut(*index)?,
            _ => return None,
        };
    }
    Some(current)
}

fn assign(item: &mut Item, path: &Path, value: AttributeValue) -> Result<()> {
    if path.is_top_level() {
        item.insert(path.root().to_owned(), value);
        return Ok(());
    }
    let last = path.0.last().cloned();
    let parent = parent_mut(item, path).ok_or_else(invalid_path)?;
    match (last, parent) {
        (Some(PathElement::Name(name)), AttributeValue::M(map)) => {
            map.insert(name, value);
            Ok(())
        }
        (Some(PathElement::Index(index)), AttributeValue::L(list)) => {
            if index < list.len() {
                list[index] = value;
            } else {
                list.push(value);
            }
            Ok(())
        }
        _ => Err(invalid_path()),
    }
}

/// Whether the container that would hold the last element of `path` exists and has its type (a
/// map for a name, a list for an index). Top-level paths always have one: the item.
fn has_parent(item: &mut Item, path: &Path) -> bool {
    if path.is_top_level() {
        return true;
    }
    matches!(
        (path.0.last(), parent_mut(item, path)),
        (Some(PathElement::Name(_)), Some(AttributeValue::M(_)))
            | (Some(PathElement::Index(_)), Some(AttributeValue::L(_)))
    )
}

/// The refusal of arithmetic (`+`, `-`, `ADD` of numbers) whose exact result DynamoDB cannot
/// store. DynamoDB calls a result past 38 significant digits an overflow too: `1 + 1E+125` answers
/// "Number overflow. ..." (measured in eu-north-1 on 2026-12-22, round 6, tx-precision), where a
/// written number of 39 digits answers "Attempting to store more than 38 significant digits".
/// So do results inside the range: `1 + 1E+50`, `1 + 1E-100` (round 7, precision-*).
fn arithmetic_error(error: crate::value::NumberError) -> Error {
    let error = match error {
        crate::value::NumberError::TooPrecise => crate::value::NumberError::Overflow,
        other => other,
    };
    Error::validation_exception(error.to_string())
}

/// Removes the value at `path`; a missing value is ignored, but not a missing parent: DynamoDB
/// refuses `REMOVE a.b` where `a` does not exist (measured in eu-north-1 on 2026-12-22, round 6,
/// remove-missing-parent). An update that only removes, of an item that does not exist, is taken
/// without looking at its paths (`backend/memory/items.rs`).
fn remove(item: &mut Item, path: &Path) -> Result<()> {
    if path.is_top_level() {
        item.remove(path.root());
        return Ok(());
    }
    let last = path.0.last().cloned();
    let parent = parent_mut(item, path).ok_or_else(invalid_path)?;
    match (last, parent) {
        (Some(PathElement::Name(name)), AttributeValue::M(map)) => {
            map.remove(&name);
            Ok(())
        }
        (Some(PathElement::Index(index)), AttributeValue::L(list)) => {
            if index < list.len() {
                list.remove(index);
            }
            Ok(())
        }
        _ => Err(invalid_path()),
    }
}

/// Adds the elements of `added` that `existing` lacks, in linear time (sets may be large).
fn set_union<T: Eq + Hash + Clone>(existing: &mut Vec<T>, added: &[T]) {
    let mut seen: HashSet<&T> = existing.iter().collect();
    let fresh: Vec<T> = added.iter().filter(|value| seen.insert(value)).cloned().collect();
    existing.extend(fresh);
}

/// Removes the elements of `removed` from `current`, in linear time.
fn set_difference<T: Eq + Hash>(current: &mut Vec<T>, removed: &[T]) {
    let removed: HashSet<&T> = removed.iter().collect();
    current.retain(|value| !removed.contains(value));
}

fn add(item: &mut Item, path: &Path, value: &AttributeValue) -> Result<()> {
    let existing = resolve(item, path).cloned();
    let updated = match (existing, value) {
        (None, value) => value.clone(),
        (Some(AttributeValue::N(current)), AttributeValue::N(delta)) => {
            AttributeValue::N(current.checked_add(delta).map_err(arithmetic_error)?)
        }
        (Some(AttributeValue::Ss(mut current)), AttributeValue::Ss(added)) => {
            set_union(&mut current, added);
            AttributeValue::Ss(current)
        }
        (Some(AttributeValue::Ns(mut current)), AttributeValue::Ns(added)) => {
            set_union(&mut current, added);
            AttributeValue::Ns(current)
        }
        (Some(AttributeValue::Bs(mut current)), AttributeValue::Bs(added)) => {
            set_union(&mut current, added);
            AttributeValue::Bs(current)
        }
        _ => return Err(incorrect_type()),
    };
    assign(item, path, updated)
}

/// Removes the elements of `value` from the set at `path`; a missing set is ignored, but not a
/// missing parent (as for `REMOVE`).
fn delete(item: &mut Item, path: &Path, value: &AttributeValue) -> Result<()> {
    let Some(existing) = resolve(item, path).cloned() else {
        return if has_parent(item, path) { Ok(()) } else { Err(invalid_path()) };
    };
    let remaining = match (existing, value) {
        (AttributeValue::Ss(mut current), AttributeValue::Ss(removed)) => {
            set_difference(&mut current, removed);
            (!current.is_empty()).then_some(AttributeValue::Ss(current))
        }
        (AttributeValue::Ns(mut current), AttributeValue::Ns(removed)) => {
            set_difference(&mut current, removed);
            (!current.is_empty()).then_some(AttributeValue::Ns(current))
        }
        (AttributeValue::Bs(mut current), AttributeValue::Bs(removed)) => {
            set_difference(&mut current, removed);
            (!current.is_empty()).then_some(AttributeValue::Bs(current))
        }
        _ => return Err(incorrect_type()),
    };
    match remaining {
        Some(value) => assign(item, path, value),
        None => remove(item, path),
    }
}

/// Applies `update` to `item` (the item before the update; empty if it does not exist).
///
/// Call [`validate_update`] first. Returns the item after the update.
pub fn apply_update(update: &UpdateExpression, item: &Item) -> Result<Item> {
    // Evaluate every SET value against the original item first.
    let values = update.set.iter().map(|(_, value)| evaluate_set_value(value, item)).collect::<Result<Vec<_>>>()?;
    // Assign in path order, which sets the elements of each list in order of their index: those
    // past the end append in that order, whatever the order of the actions.
    let mut assignments: Vec<(&Path, AttributeValue)> = update.set.iter().map(|(path, _)| path).zip(values).collect();
    assignments.sort_by(|left, right| left.0.cmp(right.0));
    let mut result = item.clone();
    for (path, value) in assignments {
        assign(&mut result, path, value)?;
    }
    // REMOVE list elements by their original indexes: paths in descending order remove the
    // highest index of each list first (paths never overlap, see `validate_update`).
    let mut removals: Vec<&Path> = update.remove.iter().collect();
    removals.sort_by(|left, right| right.cmp(left));
    for path in removals {
        remove(&mut result, path)?;
    }
    for (path, value) in &update.add {
        add(&mut result, path, value)?;
    }
    for (path, value) in &update.delete {
        delete(&mut result, path, value)?;
    }
    Ok(result)
}

/// What a path element counts for in DynamoDB's charges: the bytes of its name, or the digits of
/// a list index.
fn element_charge(element: &PathElement) -> usize {
    match element {
        PathElement::Name(name) => name.len(),
        PathElement::Index(index) => index.to_string().len(),
    }
}

/// What a path counts for as the target of an update: its first element, plus 4 and the element
/// for each later one.
fn target_charge(path: &Path) -> usize {
    path.0.iter().enumerate().map(|(i, part)| element_charge(part) + if i == 0 { 0 } else { 4 }).sum()
}

/// What a path counts for where it is read (an update's operand, a condition): 1, plus 14 and the
/// element for each element.
fn read_charge(path: &Path) -> usize {
    1 + path.0.iter().map(|part| 14 + element_charge(part)).sum::<usize>()
}

impl UpdateExpression {
    /// What DynamoDB charges an update for what its request carries, from the request alone
    /// (captured by dynoxide-rs against eu-west-2 on 2026-10-09 across 86 statements, and
    /// matching the payload size of `TransactWriteItems` measured in eu-north-1 on 2026-10-31,
    /// docs/parity): 3, plus 19 + target + value for each `SET` and `ADD`, and 1 + target for each
    /// `REMOVE` and `DELETE`. A target is its first element, plus 4 + element for each later one;
    /// a path read as an operand 1, plus 14 + element for each element; an element the bytes of
    /// its name or the digits of a list index; a value its size; `a + b` 34, `a - b` 37,
    /// `if_not_exists(p, v)` 39 and `list_append(a, b)` 37 more than their operands.
    pub fn request_charge(&self) -> usize {
        let target = target_charge;
        fn operand(value: &UpdateOperand) -> usize {
            match value {
                UpdateOperand::Path(path) => read_charge(path),
                UpdateOperand::Value(value) => value_size(value),
                UpdateOperand::IfNotExists(path, fallback) => 39 + read_charge(path) + operand(fallback),
                UpdateOperand::ListAppend(a, b) => 37 + operand(a) + operand(b),
            }
        }
        let set = self.set.iter().map(|(path, value)| {
            19 + target(path)
                + match value {
                    SetValue::Operand(single) => operand(single),
                    SetValue::Plus(a, b) => 34 + operand(a) + operand(b),
                    SetValue::Minus(a, b) => 37 + operand(a) + operand(b),
                }
        });
        let add = self.add.iter().map(|(path, value)| 19 + target(path) + value_size(value));
        let removes = self.remove.iter().chain(self.delete.iter().map(|(path, _)| path)).map(|path| 1 + target(path));
        3 + set.sum::<usize>() + add.sum::<usize>() + removes.sum::<usize>()
    }
}

/// What DynamoDB counts a condition for in the payload size of `TransactWriteItems`, from the
/// request alone (measured in eu-north-1 on 2026-10-31 through dynamoxy's own probe, whose runs are
/// in docs/parity, one form at a time): a path counts as where it is read (1, plus 14 and the
/// element for each element), a value its size, `size(p)` 22 more than its path; on top of its
/// operands, `attribute_exists` counts 48, `attribute_not_exists` 52, a comparison 42,
/// `BETWEEN` 55, `IN` 50, `begins_with` 51, `contains` 48, `attribute_type` 54, and `AND` 15, `OR`
/// 14 and `NOT` 21 on top of their parts.
pub fn condition_charge(condition: &Condition) -> usize {
    fn operand(operand: &Operand) -> usize {
        match operand {
            Operand::Path(p) => read_charge(p),
            Operand::Size(p) => 22 + read_charge(p),
            Operand::Value(value) => value_size(value),
        }
    }
    match condition {
        Condition::AttributeExists(p) => 48 + read_charge(p),
        Condition::AttributeNotExists(p) => 52 + read_charge(p),
        Condition::Compare(a, _, b) => 42 + operand(a) + operand(b),
        Condition::Between(a, low, high) => 55 + operand(a) + operand(low) + operand(high),
        Condition::In(a, candidates) => 50 + operand(a) + candidates.iter().map(operand).sum::<usize>(),
        Condition::BeginsWith(p, b) => 51 + read_charge(p) + operand(b),
        Condition::Contains(p, b) => 48 + read_charge(p) + operand(b),
        Condition::AttributeType(p, b) => 54 + read_charge(p) + operand(b),
        Condition::And(a, b) => 15 + condition_charge(a) + condition_charge(b),
        Condition::Or(a, b) => 14 + condition_charge(a) + condition_charge(b),
        Condition::Not(inner) => 21 + condition_charge(inner),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::expr::{ExpressionKind, Placeholders, parse_update};
    use crate::value::item;

    #[test]
    fn idempotent_updates_can_be_sent_twice() {
        let names = BTreeMap::from([("#n".to_owned(), "name".to_owned())]);
        let values = BTreeMap::from([
            (":one".to_owned(), AttributeValue::n(1)),
            (":tags".to_owned(), AttributeValue::Ss(vec!["a".into()])),
            (":l".to_owned(), AttributeValue::L(vec![AttributeValue::n(1)])),
        ]);
        let idempotent = |expression: &str| {
            let mut placeholders = Placeholders::new(&names, &values);
            is_idempotent(&parse_update(expression, &mut placeholders).unwrap())
        };
        for expression in [
            "SET #n = :one, z1 = :one REMOVE z2",
            "SET a = b",
            "SET a = if_not_exists(a, :one)",
            "SET a = b + :one",
            "SET m.x[0].y = :one",
            "ADD tags :tags DELETE z3 :tags",
            "ADD l[0].tags :tags DELETE m.x[0].tags :tags",
        ] {
            assert!(idempotent(expression), "{expression}");
        }
        for expression in [
            "ADD n :one",
            "SET n = n + :one",
            "SET n = :one - n",
            "SET l = list_append(l, :l)",
            "SET l = list_append(:l, if_not_exists(l, :l))",
            "SET a = if_not_exists(a, :one) + :one",
            "SET a = b, b = a",
            "SET a = m.x REMOVE m",
            "REMOVE l[0]",
            "SET l[5] = :one",
            "ADD l[0] :tags",
            "DELETE l[0] :tags",
            "ADD m.x[0][1] :tags",
            "DELETE m.x[0][1] :tags",
            "SET a = if_not_exists(b, :one), b = :one",
        ] {
            assert!(!idempotent(expression), "{expression}");
        }
    }

    /// Every update of one or two of these actions that `is_idempotent` lets a client send again
    /// changes nothing the second time, on items whose lists it could shift or append to.
    #[test]
    fn updates_sent_twice_change_nothing_the_second_time() {
        let tags = |tags: &[&str]| AttributeValue::Ss(tags.iter().map(|&tag| tag.to_owned()).collect());
        let list = |elements: &[AttributeValue]| AttributeValue::L(elements.to_vec());
        let inner = |set: AttributeValue| AttributeValue::M(item([("s", set)]));
        let values = BTreeMap::from([
            (":n".to_owned(), AttributeValue::n(1)),
            (":s".to_owned(), tags(&["x"])),
            (":l".to_owned(), list(&[AttributeValue::n(1)])),
        ]);
        let items = [
            Item::new(),
            item([("a", AttributeValue::n(1)), ("b", AttributeValue::n(2)), ("l", list(&[]))]),
            item([
                ("a", tags(&["x"])),
                ("b", tags(&["x", "y"])),
                ("l", list(&[tags(&["x"]), tags(&["x", "y"]), tags(&["x"])])),
                ("m", inner(tags(&["x"]))),
            ]),
            item([
                ("l", list(&[list(&[tags(&["x"]), tags(&["x"])]), list(&[tags(&["x", "y"])])])),
                ("m", inner(list(&[tags(&["x"]), tags(&["x"])]))),
            ]),
            item([("l", list(&[inner(tags(&["x"])), inner(tags(&["x", "y"]))])), ("m", inner(AttributeValue::n(1)))]),
            item([("l", list(&[AttributeValue::n(1), AttributeValue::n(2), AttributeValue::n(3)]))]),
        ];
        let paths = ["a", "b", "l", "l[0]", "l[1]", "l[9]", "l[0][0]", "l[0].s", "m.s", "m.s[0]"];
        let mut actions = Vec::new();
        for path in paths {
            actions.push(("REMOVE", path.to_owned()));
            for value in [":n", ":s"] {
                actions.push(("ADD", format!("{path} {value}")));
                actions.push(("SET", format!("{path} = {value}")));
            }
            actions.push(("DELETE", format!("{path} :s")));
            for read in paths {
                actions.push(("SET", format!("{path} = {read}")));
                actions.push(("SET", format!("{path} = {read} + :n")));
                actions.push(("SET", format!("{path} = if_not_exists({read}, :n)")));
                actions.push(("SET", format!("{path} = list_append({read}, :l)")));
            }
        }
        let mut updates: Vec<String> = actions.iter().map(|(clause, action)| format!("{clause} {action}")).collect();
        for (index, (first, left)) in actions.iter().enumerate() {
            for (second, right) in &actions[index + 1..] {
                updates.push(if first == second {
                    format!("{first} {left}, {right}")
                } else {
                    format!("{first} {left} {second} {right}")
                });
            }
        }
        let names = BTreeMap::new();
        let mut applied = 0;
        for expression in updates {
            let mut placeholders = Placeholders::new(&names, &values);
            let update = parse_update(&expression, &mut placeholders).unwrap();
            if !is_idempotent(&update) || validate_update(&update, &[]).is_err() {
                continue;
            }
            for before in &items {
                if let Ok(after) = apply_update(&update, before) {
                    assert_eq!(apply_update(&update, &after).as_ref().ok(), Some(&after), "{expression} on {before:?}");
                    applied += 1;
                }
            }
        }
        assert!(applied > 1000, "{applied}");
    }

    fn run(expression: &str, values: &[(&str, AttributeValue)], before: Item) -> Result<Item> {
        let names = BTreeMap::from([("#n".to_owned(), "name".to_owned())]);
        let values: BTreeMap<String, AttributeValue> =
            values.iter().map(|(key, value)| ((*key).to_owned(), value.clone())).collect();
        let mut placeholders = Placeholders::new(&names, &values);
        let update = parse_update(expression, &mut placeholders)?;
        validate_update(&update, &["pk"])?;
        apply_update(&update, &before)
    }

    #[test]
    fn request_charges_follow_what_dynamodb_charges() {
        // Each rule dynoxide-rs measured against DynamoDB (eu-west-2, 2026-10-09), one at a time.
        let charge = |expression: &str| {
            let names = BTreeMap::from([("#n".to_owned(), "name".to_owned())]);
            let values: BTreeMap<String, AttributeValue> = [
                (":s".to_owned(), AttributeValue::S("abcde".into())),
                (":n".to_owned(), AttributeValue::N(Number::parse("12").unwrap())),
                (":l".to_owned(), AttributeValue::L(vec![AttributeValue::S("x".into())])),
                (":ss".to_owned(), AttributeValue::Ss(vec!["a".into()])),
            ]
            .into_iter()
            .filter(|(key, _)| expression.contains(key.as_str()))
            .collect();
            let mut placeholders = Placeholders::new(&names, &values);
            parse_update(expression, &mut placeholders).unwrap().request_charge()
        };
        let size = |value: AttributeValue| crate::value::value_size(&value);
        let (s, n, ss) = (5, size(AttributeValue::N(Number::parse("12").unwrap())), 1);
        let l = size(AttributeValue::L(vec![AttributeValue::S("x".into())]));
        assert_eq!(charge("SET a = :s"), 3 + 19 + 1 + s, "a statement, a SET, its target and value");
        assert_eq!(charge("SET #n = :s"), 3 + 19 + 4 + s, "a placeholder costs its name");
        assert_eq!(charge("SET a.bc = :s"), 3 + 19 + (1 + 4 + 2) + s, "4 per later target element");
        assert_eq!(charge("SET a[10] = :s"), 3 + 19 + (1 + 4 + 2) + s, "an index costs its digits");
        assert_eq!(charge("SET a = bc"), 3 + 19 + 1 + (1 + 14 + 2), "a path read: 1, then 14 per element");
        assert_eq!(charge("SET a = :n + :n"), 3 + 19 + 1 + 34 + n + n, "a + b");
        assert_eq!(charge("SET a = :n - :n"), 3 + 19 + 1 + 37 + n + n, "a - b");
        assert_eq!(charge("SET a = if_not_exists(b, :s)"), 3 + 19 + 1 + 39 + (1 + 14 + 1) + s, "if_not_exists");
        assert_eq!(charge("SET a = list_append(a, :l)"), 3 + 19 + 1 + 37 + (1 + 14 + 1) + l, "list_append");
        assert_eq!(charge("ADD a :n"), 3 + 19 + 1 + n, "ADD: like SET");
        assert_eq!(charge("REMOVE a.b"), 3 + 1 + (1 + 4 + 1), "REMOVE: 1 and the target");
        assert_eq!(charge("DELETE a :ss"), 3 + 1 + 1, "DELETE: the members removed are free ({ss} bytes)");
        assert_eq!(charge("SET a = :s, b = :s REMOVE c"), 3 + (19 + 1 + s) * 2 + (1 + 1), "clauses add up");
    }

    #[test]
    fn condition_charges_follow_what_dynamodb_counts() {
        // Every form measured against DynamoDB (docs/parity, dynamoxy's probe on AWS): the bytes
        // each condition added to the payload of an update.
        let charge = |expression: &str| {
            let names = BTreeMap::new();
            let values: BTreeMap<String, AttributeValue> = [
                (":w".to_owned(), AttributeValue::S("w".into())),
                (":ww".to_owned(), AttributeValue::S("ww".into())),
                (":t".to_owned(), AttributeValue::S("S".into())),
            ]
            .into_iter()
            .filter(|(key, _)| expression.split(|c: char| !(c.is_alphanumeric() || c == ':')).any(|word| word == key))
            .collect();
            let mut placeholders = Placeholders::new(&names, &values);
            condition_charge(
                &crate::expr::parse_condition(ExpressionKind::Condition, expression, &mut placeholders).unwrap(),
            )
        };
        for (expression, measured) in [
            ("attribute_exists(pk)", 65),
            ("attribute_exists(abcdefghij)", 73),
            ("attribute_exists(ab.cd)", 81),
            ("attribute_not_exists(absent)", 73),
            ("attribute_not_exists(pk)", 69),
            ("note = :w", 62),
            ("note = :ww", 63),
            ("note <> :w", 62),
            ("note = alt", 79),
            ("size(note) > :w", 84),
            ("note BETWEEN :w AND :w", 76),
            ("note IN (:w, :w)", 71),
            ("begins_with(note, :w)", 71),
            ("contains(note, :w)", 68),
            ("attribute_type(note, :t)", 74),
            ("attribute_exists(pk) AND attribute_exists(pk)", 145),
            ("attribute_exists(pk) OR attribute_exists(pk)", 144),
            ("NOT attribute_exists(pk)", 86),
        ] {
            assert_eq!(charge(expression), measured, "{expression}");
        }
    }

    #[test]
    fn set_swap_uses_old_values() {
        let before = item([("a", AttributeValue::n(1)), ("b", AttributeValue::n(2))]);
        let after = run("SET a = b, b = a", &[], before).unwrap();
        assert_eq!(after, item([("a", AttributeValue::n(2)), ("b", AttributeValue::n(1))]));
    }

    #[test]
    fn arithmetic_list_append_and_if_not_exists() {
        let before = item([("n", AttributeValue::n(5)), ("l", AttributeValue::L(vec![AttributeValue::n(1)]))]);
        let after = run(
            "SET n = n + :two, l = list_append(l, :more), c = if_not_exists(c, :zero) - :two",
            &[
                (":two", AttributeValue::n(2)),
                (":more", AttributeValue::L(vec![AttributeValue::n(2)])),
                (":zero", AttributeValue::n(0)),
            ],
            before,
        )
        .unwrap();
        assert_eq!(after["n"], AttributeValue::n(7));
        assert_eq!(after["l"], AttributeValue::L(vec![AttributeValue::n(1), AttributeValue::n(2)]));
        assert_eq!(after["c"], AttributeValue::n(-2));
    }

    #[test]
    fn nested_paths_need_existing_parents() {
        let error = run("SET m.x = :v", &[(":v", AttributeValue::n(1))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("document path provided in the update expression is invalid"));
        let before = item([("m", AttributeValue::M(Item::new()))]);
        let after = run("SET m.x = :v", &[(":v", AttributeValue::n(1))], before).unwrap();
        assert_eq!(after["m"], AttributeValue::M(item([("x", AttributeValue::n(1))])));
    }

    #[test]
    fn list_index_past_the_end_appends_and_remove_uses_original_indexes() {
        let list = |values: &[i64]| AttributeValue::L(values.iter().map(|value| AttributeValue::n(*value)).collect());
        let before = item([("l", list(&[0, 1, 2, 3]))]);
        let after = run("REMOVE l[1], l[2]", &[], before.clone()).unwrap();
        assert_eq!(after["l"], list(&[0, 3]));
        let after = run("SET l[10] = :v", &[(":v", AttributeValue::n(9))], before).unwrap();
        assert_eq!(after["l"], list(&[0, 1, 2, 3, 9]));
    }

    #[test]
    fn list_elements_are_set_in_index_order() {
        // "If you add multiple elements in a single SET operation, the elements are sorted in order
        // by element number" (the update expressions guide), whatever their order in the expression.
        let list = |values: &[&str]| AttributeValue::L(values.iter().copied().map(AttributeValue::s).collect());
        let values = [(":a", AttributeValue::s("a")), (":b", AttributeValue::s("b")), (":c", AttributeValue::s("c"))];
        let before = item([
            ("l", list(&["x", "y", "z"])),
            ("m", AttributeValue::M(item([("l", list(&["x"]))]))),
            ("n", AttributeValue::L(vec![list(&["x"])])),
        ]);
        for (expression, expected) in [
            ("SET l[4] = :b, l[3] = :a", &["x", "y", "z", "a", "b"][..]),
            ("SET l[9] = :b, l[5] = :a", &["x", "y", "z", "a", "b"]),
            ("SET l[5] = :c, l[1] = :a, l[3] = :b", &["x", "a", "z", "b", "c"]),
        ] {
            let after = run(expression, &values, before.clone()).unwrap();
            assert_eq!(after["l"], list(expected), "{expression}");
        }
        // Lists in maps and in lists too.
        let after = run("SET m.l[7] = :b, n[0][7] = :b, m.l[5] = :a, n[0][5] = :a", &values, before.clone()).unwrap();
        assert_eq!(after["m"], AttributeValue::M(item([("l", list(&["x", "a", "b"]))])));
        assert_eq!(after["n"], AttributeValue::L(vec![list(&["x", "a", "b"])]));
        // A path through an element past the end is invalid, even when the update appends one there.
        let values = [(":a", AttributeValue::s("a")), (":m", AttributeValue::M(Item::new()))];
        for expression in ["SET l[4] = :m, l[3].k = :a", "SET l[3].k = :a, l[4] = :m"] {
            let error = run(expression, &values, before.clone()).expect_err(expression);
            assert!(error.to_string().contains("document path provided in the update expression is invalid"));
        }
    }

    #[test]
    fn add_and_delete_on_numbers_and_sets() {
        let before = item([("tags", AttributeValue::Ss(vec!["a".into(), "b".into()]))]);
        let after = run(
            "ADD visits :one, tags :c DELETE tags :ab",
            &[
                (":one", AttributeValue::n(1)),
                (":c", AttributeValue::Ss(vec!["c".into()])),
                (":ab", AttributeValue::Ss(vec!["a".into(), "b".into()])),
            ],
            before,
        );
        // ADD and DELETE on the same path overlap (identical paths overlap: round 6, same-path-update).
        assert!(after.unwrap_err().to_string().contains("Two document paths overlap"));
        let before = item([("tags", AttributeValue::Ss(vec!["a".into()]))]);
        let after = run("DELETE tags :a", &[(":a", AttributeValue::Ss(vec!["a".into()]))], before).unwrap();
        assert!(!after.contains_key("tags"), "deleting every element removes the attribute");
        let after = run("ADD visits :one", &[(":one", AttributeValue::n(1))], Item::new()).unwrap();
        assert_eq!(after["visits"], AttributeValue::n(1));
    }

    #[test]
    fn add_and_delete_of_large_sets() {
        let numbers = |range: std::ops::Range<i64>| AttributeValue::Ns(range.map(Number::from).collect());
        let before = item([("n", numbers(0..50_000))]);
        let after = run("ADD n :more", &[(":more", numbers(49_990..50_010))], before).unwrap();
        assert_eq!(after["n"], numbers(0..50_010));
        let AttributeValue::Ns(added) = &after["n"] else { panic!("a number set") };
        assert_eq!(added.len(), 50_010, "elements already present are not added again");
        let after = run("DELETE n :some", &[(":some", numbers(0..50_000))], after).unwrap();
        assert_eq!(after["n"], numbers(50_000..50_010));
    }

    #[test]
    fn invalid_updates_are_rejected() {
        let error = run("SET pk = :v", &[(":v", AttributeValue::n(1))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("Cannot update attribute pk"));
        let error = run("SET a = :v, a.b = :v", &[(":v", AttributeValue::n(1))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("overlap"));
        let error = run("ADD a :v", &[(":v", AttributeValue::s("x"))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("operator: ADD, operand type: STRING"));
        let error = run("SET a = b + :v", &[(":v", AttributeValue::n(1))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("does not exist in the item"));
        let error = run("SET #n = :v SET b = :v", &[(":v", AttributeValue::n(1))], Item::new()).unwrap_err();
        assert!(error.to_string().contains("\"SET\" section can only be used once"));
    }
}
