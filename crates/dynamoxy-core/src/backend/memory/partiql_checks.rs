//! What DynamoDB refuses of a PartiQL statement before it reads any item: operands of the wrong
//! type, paths that overlap, and `WHERE` clauses it cannot read the keys of.
//!
//! The rules and messages are DynamoDB's, captured by dynoxide-rs 5.0.1 in eu-west-2 and us-east-1
//! between 2026-10-09 and 2026-11-30 (`tests/partiql_*.rs`, `src/partiql/executor.rs`).

use std::cmp::Ordering;
use std::collections::BTreeSet;

use super::partiql::{Returning, Statement, partition_values};
use super::table::{KeyAttribute, KeyInfo, StoredKey};
use crate::error::{Error, Result};
use crate::expr::{
    Comparator, Condition, ExpressionKind, Operand, Path, PathElement, SetValue, UpdateExpression, UpdateOperand,
    condition_paths, validate_condition,
};
use crate::value::{AttributeValue, Item};

/// The most branches a `WHERE` clause is split into. One with more is not checked for keys.
const MAX_BRANCHES: usize = 256;

fn invalid(message: impl Into<String>) -> Error {
    Error::validation_exception(message)
}

/// `error` without the name of the expression it is about, which PartiQL's messages leave out.
fn unnamed(error: Error) -> Error {
    match error {
        Error::Service(mut service) => {
            if let Some(rest) = service.message.strip_prefix("Invalid FilterExpression: ") {
                service.message = rest.to_owned();
            }
            Error::Service(service)
        }
        other => other,
    }
}

/// Refuses a condition that compares what cannot be compared, before its table is looked up.
pub(super) fn check_statement(statement: &Statement) -> Result<()> {
    match statement {
        Statement::Select { condition: Some(condition), .. } | Statement::Update { condition, .. } => {
            validate_condition(ExpressionKind::Filter, condition).map_err(unnamed)
        }
        // The operands come first (measured in eu-north-1 on 2026-12-25, docs/parity, run 6,
        // delete_two_mistakes).
        Statement::Delete { condition, returning, .. } => {
            validate_condition(ExpressionKind::Filter, condition).map_err(unnamed)?;
            let refused = match returning {
                Returning::None | Returning::AllOld => return Ok(()),
                Returning::AllNew => "ALL NEW",
                Returning::ModifiedOld => "MODIFIED OLD",
                Returning::ModifiedNew => "MODIFIED NEW",
            };
            Err(invalid(format!(
                "Invalid returning clause: RETURNING {refused} *. Only RETURNING ALL OLD * is allowed in DELETE statements."
            )))
        }
        Statement::Select { condition: None, .. } | Statement::Insert { .. } => Ok(()),
    }
}

/// Refuses paths of which one leads into another. DynamoDB names the later one first.
fn check_overlapping_paths(paths: &[&Path], refuse_same: bool) -> Result<()> {
    for (index, later) in paths.iter().enumerate().rev() {
        for earlier in paths[..index].iter().rev() {
            if later == earlier && !refuse_same {
                continue;
            }
            if later == earlier || later.is_prefix_of(earlier) || earlier.is_prefix_of(later) {
                return Err(invalid(format!(
                    "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: {}, path two: {}",
                    later.error_notation(),
                    earlier.error_notation()
                )));
            }
        }
    }
    Ok(())
}

/// The name a `SELECT` returns the value of a path under: the last name in it, with the list
/// indexes that follow (`a.b` as `b`, `a.l[0]` as `l[0]`).
pub(super) fn selected_name(path: &Path) -> String {
    let start = path.0.iter().rposition(|element| matches!(element, PathElement::Name(_))).unwrap_or_default();
    path.0[start..]
        .iter()
        .map(|element| match element {
            PathElement::Name(name) => name.clone(),
            PathElement::Index(index) => format!("[{index}]"),
        })
        .collect()
}

/// Refuses the paths a `SELECT` returns when two have one name, or when one leads into another.
pub(super) fn check_projection(paths: &[Path]) -> Result<()> {
    let mut names = BTreeSet::new();
    for name in paths.iter().map(selected_name) {
        if names.contains(&name) {
            return Err(invalid(format!("Duplicate identifiers in select clause: {name}")));
        }
        names.insert(name);
    }
    check_overlapping_paths(&paths.iter().collect::<Vec<_>>(), false)
}

/// Refuses an `UPDATE` that changes a key attribute, or paths that overlap.
pub(super) fn check_update_paths(update: &UpdateExpression, key: &KeyInfo) -> Result<()> {
    let paths: Vec<&Path> = update.paths().collect();
    if let Some(path) = paths.iter().find(|path| key.has(path.root())) {
        return Err(invalid(format!(
            "One or more parameter values were invalid: Cannot update attribute {}. This attribute is part of the key",
            path.root()
        )));
    }
    check_overlapping_paths(&paths, true)
}

/// Refuses a value of another type than arithmetic and `list_append` take, which DynamoDB says of
/// an item that is there and meets the `WHERE` clause.
pub(super) fn check_update_operands(update: &UpdateExpression) -> Result<()> {
    fn check(operand: &UpdateOperand, operator: &str, takes: fn(&AttributeValue) -> bool) -> Result<()> {
        match operand {
            UpdateOperand::Value(value) if !takes(value) => Err(invalid(format!(
                "Incorrect operand type for operator or function; operator or function: {operator}, operand type: {}",
                value.value_type().as_str()
            ))),
            UpdateOperand::ListAppend(first, second) => {
                check(&UpdateOperand::Value(AttributeValue::L(Vec::new())), operator, takes)?;
                let list = |value: &AttributeValue| matches!(value, AttributeValue::L(_));
                check(first, "list_append", list)?;
                check(second, "list_append", list)
            }
            _ => Ok(()),
        }
    }
    let number = |value: &AttributeValue| matches!(value, AttributeValue::N(_));
    for (_, value) in &update.set {
        match value {
            SetValue::Operand(operand) => check(operand, "=", |_| true)?,
            SetValue::Plus(left, right) => {
                check(left, "+", number)?;
                check(right, "+", number)?;
            }
            SetValue::Minus(left, right) => {
                check(left, "-", number)?;
                check(right, "-", number)?;
            }
        }
    }
    Ok(())
}

/// Refuses a value a statement gives a key attribute when it has the wrong type.
pub(super) fn check_key_type(attribute: &KeyAttribute, value: &AttributeValue) -> Result<()> {
    if !value.is_key_scalar() {
        return Err(invalid(format!(
            "Key value must be of type S, N, or B. Key name: {}, Key type: {}",
            attribute.name,
            value.value_type().as_str()
        )));
    }
    if value.value_type() != attribute.kind.value_type() {
        return Err(invalid(format!(
            "Key attribute's data type should match its data type in table's schema: Key {}",
            attribute.name
        )));
    }
    Ok(())
}

/// Refuses an empty value that a `WHERE` clause gives a key attribute (measured in eu-north-1 on
/// 2026-12-25, `docs/parity`, run 6, `empty_key_*`; an empty binary value was not asked).
pub(super) fn check_key_not_empty(value: &AttributeValue) -> Result<()> {
    let kind = match value {
        AttributeValue::S(text) if text.is_empty() => "string",
        AttributeValue::B(bytes) if bytes.is_empty() => "binary",
        _ => return Ok(()),
    };
    Err(invalid(format!(
        "One or more key attribute values are not valid: The AttributeValue for a key attribute cannot contain an empty {kind} value."
    )))
}

/// The key a `SELECT` in a batch or a transaction names. Both read it like `GetItem`, so its
/// `WHERE` clause gives each key attribute one value, with `=` or an `IN` of one, and asks nothing
/// else. `None` for any other clause.
pub(super) fn named_item(key: &KeyInfo, condition: &Condition) -> Option<Item> {
    fn collect(key: &KeyInfo, condition: &Condition, found: &mut Item) -> bool {
        let (path, value) = match condition {
            Condition::And(left, right) => return collect(key, left, found) && collect(key, right, found),
            Condition::Compare(Operand::Path(path), Comparator::Eq, Operand::Value(value))
            | Condition::Compare(Operand::Value(value), Comparator::Eq, Operand::Path(path)) => (path, value),
            Condition::In(Operand::Path(path), candidates) => match candidates.as_slice() {
                [Operand::Value(value)] => (path, value),
                _ => return false,
            },
            _ => return false,
        };
        if !path.is_top_level() || !key.has(path.root()) {
            return false;
        }
        found.insert(path.root().to_owned(), value.clone()).is_none_or(|earlier| earlier == *value)
    }
    let mut found = Item::new();
    (collect(key, condition, &mut found) && found.len() == key.names().len()).then_some(found)
}

/// What a branch of a `WHERE` clause asks of the sort key.
#[derive(Clone, Debug, PartialEq)]
enum SortTest {
    In(Vec<AttributeValue>),
    /// Bounds and whether each is included.
    Range(Option<(AttributeValue, bool)>, Option<(AttributeValue, bool)>),
    Prefix(AttributeValue),
}

impl SortTest {
    fn values(&self) -> Vec<&AttributeValue> {
        match self {
            Self::In(values) => values.iter().collect(),
            Self::Range(low, high) => low.iter().chain(high).map(|(value, _)| value).collect(),
            Self::Prefix(prefix) => vec![prefix],
        }
    }
}

/// What one branch of a `WHERE` clause (a conjunction, once its `OR`s are multiplied out) asks of
/// the keys of what it reads.
#[derive(Clone, Debug, Default)]
struct Branch {
    /// The values each `=` or `IN` gives the partition key.
    partition: Vec<Vec<AttributeValue>>,
    sort: Vec<SortTest>,
    /// Whether `<>` or a `NOT` is asked of the sort key: DynamoDB then checks no ranges.
    filtered: bool,
}

impl Branch {
    fn and(&self, other: &Self) -> Self {
        let mut both = self.clone();
        for values in &other.partition {
            if !both.partition.contains(values) {
                both.partition.push(values.clone());
            }
        }
        for test in &other.sort {
            if !both.sort.contains(test) {
                both.sort.push(test.clone());
            }
        }
        both.filtered |= other.filtered;
        both
    }
}

/// The order of key values: those of one type as DynamoDB orders keys, and of several types (a
/// clause may give a key any) by type, since a sort needs an order of all of them.
fn by_value(left: &AttributeValue, right: &AttributeValue) -> Ordering {
    left.cmp_scalar(right).unwrap_or_else(|| left.value_type().as_str().cmp(right.value_type().as_str()))
}

/// The key attribute `condition` (without `AND`, `OR` or `NOT`) asks something of. A test of whether
/// it is there, of its type or of its size asks nothing that narrows a read.
fn tested_key<'a>(key: &'a KeyInfo, condition: &Condition) -> Option<&'a str> {
    let named = |operands: &[&Operand]| {
        operands.iter().find_map(|operand| match operand {
            Operand::Path(path) => key.names().into_iter().find(|name| *name == path.root()),
            _ => None,
        })
    };
    match condition {
        Condition::AttributeExists(_) | Condition::AttributeNotExists(_) | Condition::AttributeType(..) => None,
        Condition::Compare(left, _, right) => named(&[left, right]),
        Condition::Between(value, low, high) => named(&[value, low, high]),
        Condition::In(value, _) => named(&[value]),
        _ => named_key(key, condition),
    }
}

fn named_key<'a>(key: &'a KeyInfo, condition: &Condition) -> Option<&'a str> {
    let names = key.names();
    condition_paths(condition).into_iter().find_map(|path| names.iter().find(|name| **name == path.root()).copied())
}

fn names_partition(key: &KeyInfo, condition: &Condition) -> bool {
    condition_paths(condition).into_iter().any(|path| path.is_top_level() && path.root() == key.partition.name)
}

/// The conditions joined to the rest of a `WHERE` clause by `AND` alone.
fn joined(condition: &Condition) -> Vec<&Condition> {
    let mut parts = Vec::new();
    let mut open = vec![condition];
    while let Some(condition) = open.pop() {
        match condition {
            Condition::And(left, right) => open.extend([&**right, &**left]),
            other => parts.push(other),
        }
    }
    parts
}

/// Whether DynamoDB reads by the partition key rather than scanning: the conditions joined by `AND`
/// alone name it with one `=` or `IN` and in no other way, or do not name it, and an `OR` outside
/// any `NOT` does. `pk = 'a' AND pk <> 'b'` and `NOT NOT pk = 'a'` are scans.
pub(super) fn reads_by_key(key: &KeyInfo, condition: &Condition) -> bool {
    fn in_an_or(key: &KeyInfo, condition: &Condition, below: bool) -> bool {
        match condition {
            Condition::And(left, right) => in_an_or(key, left, below) || in_an_or(key, right, below),
            Condition::Or(left, right) => in_an_or(key, left, true) || in_an_or(key, right, true),
            Condition::Not(_) => false,
            _ => below && names_partition(key, condition),
        }
    }
    let mut lists: Vec<Vec<AttributeValue>> = Vec::new();
    let mut named = false;
    for part in joined(condition) {
        if matches!(part, Condition::Or(..) | Condition::Not(_)) || !names_partition(key, part) {
            continue;
        }
        named = true;
        let mut values = match part {
            Condition::Compare(Operand::Path(_), Comparator::Eq, Operand::Path(_)) => continue,
            _ => match branch(key, part, false).partition.pop() {
                Some(values) => values,
                None => return false,
            },
        };
        values.sort_by(by_value);
        if !lists.contains(&values) {
            lists.push(values);
        }
    }
    if named { lists.len() == 1 } else { in_an_or(key, condition, false) }
}

/// Refuses, in a read by key, a key attribute compared with another attribute where DynamoDB
/// expects the value of a key.
fn check_key_operands(key: &KeyInfo, condition: &Condition) -> Result<()> {
    let partition = Some(key.partition.name.as_str());
    let sort = key.sort.as_ref().map(|sort| sort.name.as_str());
    let is = |operand: &Operand, name: Option<&str>| matches!(operand, Operand::Path(path) if path.is_top_level() && Some(path.root()) == name);
    let is_path = |operand: &Operand| matches!(operand, Operand::Path(_));
    let against = |left: &Operand, right: &Operand, name: Option<&str>| {
        (is(left, name) && is_path(right)) || (is_path(left) && is(right, name))
    };
    for part in joined(condition) {
        let refused = match part {
            Condition::Compare(left, comparator, right) => match comparator {
                Comparator::Ne => None,
                _ if against(left, right, sort) => sort,
                Comparator::Eq if against(left, right, partition) => partition,
                _ => None,
            },
            Condition::BeginsWith(path, prefix) if against(&Operand::Path(path.clone()), prefix, sort) => sort,
            Condition::Between(value, low, high) if is(value, sort) && (is_path(low) || is_path(high)) => sort,
            _ => None,
        };
        if let Some(name) = refused {
            return Err(key_in_filter(name));
        }
    }
    Ok(())
}

fn key_in_filter(name: &str) -> Error {
    invalid(format!("Filter Expression can only contain non-primary key attributes: Primary key attribute: {name}"))
}

fn tests_a_key(key: &KeyInfo, condition: &Condition) -> bool {
    match condition {
        Condition::And(left, right) | Condition::Or(left, right) => tests_a_key(key, left) || tests_a_key(key, right),
        Condition::Not(inner) => tests_a_key(key, inner),
        _ => tested_key(key, condition).is_some(),
    }
}

/// The branches of a `WHERE` clause, an `OR` that names no key attribute left whole. `None` when
/// there are more than [`MAX_BRANCHES`].
fn branches(key: &KeyInfo, condition: &Condition, negated: bool) -> Option<Vec<Branch>> {
    match condition {
        Condition::Not(inner) => branches(key, inner, !negated),
        Condition::And(left, right) | Condition::Or(left, right) => {
            let either = matches!(condition, Condition::Or(..)) != negated;
            if !tests_a_key(key, condition) {
                return Some(vec![Branch::default()]);
            }
            let (left, right) = (branches(key, left, negated)?, branches(key, right, negated)?);
            let count = if either { left.len() + right.len() } else { left.len() * right.len() };
            if count > MAX_BRANCHES {
                return None;
            }
            Some(if either {
                left.into_iter().chain(right).collect()
            } else {
                left.iter().flat_map(|left| right.iter().map(|right| left.and(right))).collect()
            })
        }
        _ => Some(vec![branch(key, condition, negated)]),
    }
}

/// What a condition without `AND`, `OR` or `NOT` asks of the keys.
fn branch(key: &KeyInfo, condition: &Condition, negated: bool) -> Branch {
    let Some(name) = tested_key(key, condition) else { return Branch::default() };
    // `<>` and a `NOT` on the sort key end the check. Anything else that names a key attribute
    // without giving it a range of its own (`contains(sk, 1)`, `sk = a`) reads all of them.
    let ends = matches!(condition, Condition::Compare(_, Comparator::Ne, _))
        || (negated && !matches!(condition, Condition::Contains(..)));
    let filtered = Branch { filtered: ends && name != key.partition.name, ..Branch::default() };
    if negated {
        return filtered;
    }
    let is_key = |path: &Path| path.is_top_level() && path.root() == name;
    let test = match condition {
        Condition::Compare(Operand::Path(path), comparator, Operand::Value(value)) if is_key(path) => {
            compared(*comparator, value)
        }
        Condition::Compare(Operand::Value(value), comparator, Operand::Path(path)) if is_key(path) => compared(
            match comparator {
                Comparator::Lt => Comparator::Gt,
                Comparator::Le => Comparator::Ge,
                Comparator::Gt => Comparator::Lt,
                Comparator::Ge => Comparator::Le,
                same => *same,
            },
            value,
        ),
        Condition::In(Operand::Path(path), candidates) if is_key(path) => candidates
            .iter()
            .map(|candidate| match candidate {
                Operand::Value(value) => Some(value.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(SortTest::In),
        Condition::Between(Operand::Path(path), Operand::Value(low), Operand::Value(high)) if is_key(path) => {
            Some(SortTest::Range(Some((low.clone(), true)), Some((high.clone(), true))))
        }
        Condition::BeginsWith(path, Operand::Value(prefix)) if is_key(path) => Some(SortTest::Prefix(prefix.clone())),
        _ => None,
    };
    match test {
        Some(SortTest::In(values)) if name == key.partition.name => {
            Branch { partition: vec![values], ..Branch::default() }
        }
        Some(test) if name != key.partition.name => Branch { sort: vec![test], ..Branch::default() },
        _ => filtered,
    }
}

fn compared(comparator: Comparator, value: &AttributeValue) -> Option<SortTest> {
    let value = value.clone();
    match comparator {
        Comparator::Eq => Some(SortTest::In(vec![value])),
        Comparator::Ne => None,
        Comparator::Lt => Some(SortTest::Range(None, Some((value, false)))),
        Comparator::Le => Some(SortTest::Range(None, Some((value, true)))),
        Comparator::Gt => Some(SortTest::Range(Some((value, false)), None)),
        Comparator::Ge => Some(SortTest::Range(Some((value, true)), None)),
    }
}

/// Refuses the `WHERE` clause of a `SELECT` that DynamoDB would read by key and cannot: with values
/// of another type than the key's, with a negated condition on a key attribute as an alternative to
/// a condition on none, or with ranges of keys that overlap (`pk IN ['a', 'a']`,
/// `pk = 'a' OR pk = 'a' AND sk = 1`). `key` is the key of the table or index read.
pub(super) fn check_read_keys(key: &KeyInfo, condition: &Condition) -> Result<()> {
    let branches = branches(key, condition, false);
    if let Some(branches) = &branches {
        check_types(key, branches)?;
    }
    check_negated_keys(key, condition)?;
    let by_key = reads_by_key(key, condition);
    if by_key && joined(condition).into_iter().any(|part| names_partition(key, part)) {
        check_key_operands(key, condition)?;
    }
    branches.filter(|_| by_key).map_or(Ok(()), |branches| check_overlaps(&branches))
}

fn check_types(key: &KeyInfo, branches: &[Branch]) -> Result<()> {
    for branch in branches {
        // A branch with none or several conditions on a key ends the check: it filters.
        let ([partition], [] | [_]) = (branch.partition.as_slice(), branch.sort.as_slice()) else { return Ok(()) };
        for value in partition {
            check_key_type(&key.partition, value)?;
            check_key_not_empty(value)?;
        }
        if let (Some(sort), Some(test)) = (&key.sort, branch.sort.first()) {
            for value in test.values() {
                check_key_type(sort, value)?;
                // The bounds of a range and a prefix were not asked.
                if matches!(test, SortTest::In(_)) {
                    check_key_not_empty(value)?;
                }
            }
        }
    }
    Ok(())
}

/// In a clause that gives the partition key's value, or several with `IN`, refuses an `OR` with a
/// branch that names no key attribute and another with a `NOT` over a condition on one, or with a key
/// attribute as a bound of `BETWEEN` (`IN` and the bound measured in eu-north-1 on 2026-12-25,
/// `docs/parity`, run 6, `negated_key_*` and `key_as_bound`).
fn check_negated_keys(key: &KeyInfo, condition: &Condition) -> Result<()> {
    /// The alternatives of an `OR`, or of an `AND` under a `NOT`, and whether a `NOT` is above them.
    fn alternatives(condition: &Condition) -> (Vec<&Condition>, bool) {
        fn split<'a>(condition: &'a Condition, either: bool, out: &mut Vec<&'a Condition>) {
            match condition {
                Condition::Or(left, right) if either => {
                    split(left, either, out);
                    split(right, either, out);
                }
                Condition::And(left, right) if !either => {
                    split(left, either, out);
                    split(right, either, out);
                }
                _ => out.push(condition),
            }
        }
        let (mut inner, mut under_not) = (condition, false);
        while let Condition::Not(next) = inner {
            (inner, under_not) = (next, true);
        }
        let mut out = Vec::new();
        if matches!(inner, Condition::Or(..)) || (under_not && matches!(inner, Condition::And(..))) {
            split(inner, matches!(inner, Condition::Or(..)), &mut out);
        }
        (out, under_not)
    }
    fn names_a_key(key: &KeyInfo, condition: &Condition) -> bool {
        match condition {
            Condition::And(left, right) | Condition::Or(left, right) => {
                names_a_key(key, left) || names_a_key(key, right)
            }
            Condition::Not(inner) => names_a_key(key, inner),
            _ => named_key(key, condition).is_some(),
        }
    }
    fn negated_key<'a>(key: &'a KeyInfo, condition: &Condition, under_not: bool) -> Option<&'a str> {
        match condition {
            Condition::And(left, right) | Condition::Or(left, right) => {
                negated_key(key, left, under_not).or_else(|| negated_key(key, right, under_not))
            }
            Condition::Not(inner) => negated_key(key, inner, true),
            Condition::Between(_, low, high) if !under_not => {
                let is = |operand: &Operand, name: &str| matches!(operand, Operand::Path(path) if path.is_top_level() && path.root() == name);
                key.names().into_iter().find(|name| is(low, name) || is(high, name))
            }
            _ if under_not => named_key(key, condition),
            _ => None,
        }
    }
    let parts = joined(condition);
    let gives_partition = parts.iter().any(|part| {
        matches!(part, Condition::Compare(Operand::Path(path), Comparator::Eq, Operand::Value(_))
            | Condition::Compare(Operand::Value(_), Comparator::Eq, Operand::Path(path))
            | Condition::In(Operand::Path(path), _)
            if path.is_top_level() && path.root() == key.partition.name)
    });
    if !gives_partition {
        return Ok(());
    }
    for part in parts {
        let (alternatives, under_not) = alternatives(part);
        if alternatives.iter().all(|alternative| names_a_key(key, alternative)) {
            continue;
        }
        if let Some(name) = alternatives.iter().find_map(|alternative| negated_key(key, alternative, under_not)) {
            return Err(key_in_filter(name));
        }
    }
    Ok(())
}

/// The reads that DynamoDB makes of one partition for a `SELECT` by key.
#[derive(Debug)]
struct PartitionReads {
    partition: AttributeValue,
    /// How many reads come before those of this partition.
    first: usize,
    /// What each read asks of the sort key (`None`: it reads the whole partition).
    sort: Vec<Option<SortTest>>,
}

/// The keys a `SELECT` by key reads, which `Limit` and its capacity count: those its `WHERE`
/// clause gives, before anything else in the clause filters them. DynamoDB reads each key and each
/// range of keys by itself, by partition key value, then by sort key.
#[derive(Debug)]
pub(super) struct KeyRanges<'a> {
    key: &'a KeyInfo,
    /// The reads, in the order they are made. `None` when the clause names no partition: a scan.
    reads: Option<Vec<PartitionReads>>,
    /// Whether the page that ends with the last key says so (see [`Self::ends_with_last_key`]).
    exact: bool,
}

impl<'a> KeyRanges<'a> {
    /// The reads of a clause, whose partition and sort keys are read `descending` or not.
    pub(super) fn new(key: &'a KeyInfo, condition: Option<&Condition>, descending: (bool, bool)) -> Self {
        let scan = Self { key, reads: None, exact: false };
        let Some(condition) = condition.filter(|condition| reads_by_key(key, condition)) else { return scan };
        let Some(mut values) = partition_values(condition, &key.partition.name) else { return scan };
        // Empty when the clause does not narrow the read to keys: it reads whole partitions.
        let branches = branches(key, condition, false)
            .filter(|branches| {
                branches.iter().all(|branch| !branch.filtered && branch.partition.len() == 1 && branch.sort.len() <= 1)
            })
            .unwrap_or_default();
        let only_keys = joined(condition).into_iter().all(|part| match part {
            Condition::Or(..) | Condition::Not(_) => false,
            leaf => {
                let branch = branch(key, leaf, false);
                !branch.partition.is_empty() || !branch.sort.is_empty()
            }
        });
        let exact = only_keys
            && key.sort.is_some()
            && matches!(branches.as_slice(), [branch] if branch.partition[0].len() == 1
            && match branch.sort.first() {
                None => true,
                Some(SortTest::In(values)) => values.len() == 1,
                Some(SortTest::Range(_, high)) => high.is_some(),
                Some(SortTest::Prefix(_)) => false,
            });
        let directed = |ordering: Ordering, descending: bool| if descending { ordering.reverse() } else { ordering };
        values.sort_by(|left, right| directed(by_value(left, right), descending.0));
        values.dedup();
        let mut first = 0;
        let reads = values.into_iter().map(|partition| {
            let mut sort = if branches.is_empty() { vec![None] } else { Vec::new() };
            for branch in branches.iter().filter(|branch| branch.partition[0].contains(&partition)) {
                match branch.sort.first() {
                    Some(SortTest::In(values)) => {
                        sort.extend(values.iter().map(|value| Some(SortTest::In(vec![value.clone()]))));
                    }
                    test => sort.push(test.cloned()),
                }
            }
            sort.sort_by(|left, right| {
                let ordering = match (starts_at(left.as_ref()), starts_at(right.as_ref())) {
                    (Some(left), Some(right)) => by_value(left, right),
                    (left, right) => left.is_some().cmp(&right.is_some()),
                };
                // From one value on, the key itself comes before a range without it.
                let without = |test: &Option<SortTest>| matches!(test, Some(SortTest::Range(Some((_, false)), _)));
                directed(ordering.then_with(|| without(left).cmp(&without(right))), descending.1)
            });
            let reads = PartitionReads { partition, first, sort };
            first += reads.sort.len();
            reads
        });
        Self { key, reads: Some(reads.collect()), exact }
    }

    /// The partitions read, in the order they are read (`None`: all of them, in a scan).
    pub(super) fn partitions(&self) -> Option<Vec<StoredKey>> {
        let reads = self.reads.as_ref()?;
        Some(reads.iter().map(|reads| StoredKey::new(reads.partition.clone(), None)).collect())
    }

    /// How many reads there are (`None`: a scan).
    pub(super) fn count(&self) -> Option<usize> {
        self.reads.as_ref().map(|reads| reads.iter().map(|reads| reads.sort.len()).sum())
    }

    /// The number of the read that finds an item, and whether it reads that key alone.
    fn found(&self, item: &Item) -> Option<(usize, bool)> {
        let partition = item.get(&self.key.partition.name)?;
        let sort = self.key.sort.as_ref().and_then(|sort| item.get(&sort.name));
        let reads = self.reads.as_ref()?.iter().find(|reads| reads.partition == *partition)?;
        let read = reads.sort.iter().position(|test| match test {
            None => true,
            Some(test) => sort.is_some_and(|value| passes(test, value)),
        })?;
        let one_key = self.key.sort.is_none() || matches!(reads.sort[read], Some(SortTest::In(_)));
        Some((reads.first + read, one_key))
    }

    /// The number of the read that finds an item (`None` in a scan, or for an item it does not take).
    pub(super) fn read_of(&self, item: &Item) -> Option<usize> {
        self.found(item).map(|(read, _)| read)
    }

    /// The number of the read that goes on after an item. A key is of one item in a table, and of
    /// any number in an index.
    pub(super) fn read_after(&self, item: &Item, of_index: bool) -> Option<usize> {
        self.found(item).map(|(read, one_key)| read + usize::from(one_key && !of_index))
    }

    /// Whether the read takes an item.
    pub(super) fn take(&self, item: &Item) -> bool {
        self.reads.is_none() || self.found(item).is_some()
    }

    /// Whether a page that `Limit` ends at the last key has no `NextToken`, as a `Query` with a
    /// key condition alone. Any other read returns one, for a page that is empty.
    pub(super) fn ends_with_last_key(&self) -> bool {
        self.exact
    }
}

/// Refuses the `WHERE` clause of a `SELECT` whose ranges of keys overlap, which a batch and a
/// transaction ask before whether it names one item.
pub(super) fn check_overlaps_of(key: &KeyInfo, condition: &Condition) -> Result<()> {
    if !reads_by_key(key, condition) {
        return Ok(());
    }
    branches(key, condition, false).map_or(Ok(()), |branches| check_overlaps(&branches))
}

/// Refuses branches that read a key twice. A branch without a partition key value makes the read a
/// scan, and one with several conditions on the sort key is not checked.
fn check_overlaps(branches: &[Branch]) -> Result<()> {
    let overlap = || invalid("Overlapping conditions with range keys are not supported in where clause");
    let repeats =
        |values: &[AttributeValue]| values.iter().enumerate().any(|(index, value)| values[..index].contains(value));
    let mut ranges: Vec<(Vec<&AttributeValue>, Option<&SortTest>)> = Vec::new();
    for branch in branches {
        let lists =
            branch.partition.iter().map(Vec::as_slice).chain(branch.sort.iter().filter_map(|test| match test {
                SortTest::In(values) => Some(values.as_slice()),
                _ => None,
            }));
        if lists.into_iter().any(repeats) {
            return Err(overlap());
        }
        let ([first, others @ ..], [] | [_], false) =
            (branch.partition.as_slice(), branch.sort.as_slice(), branch.filtered)
        else {
            return Ok(());
        };
        let partitions = first.iter().filter(|value| others.iter().all(|other| other.contains(value))).collect();
        ranges.push((partitions, branch.sort.first()));
    }
    for (index, (partitions, test)) in ranges.iter().enumerate() {
        for (earlier, other) in &ranges[..index] {
            if partitions.iter().any(|value| earlier.contains(value)) && meet(*test, *other) {
                return Err(overlap());
            }
        }
    }
    Ok(())
}

/// The smallest sort key a read may take (`None`: any).
fn starts_at(test: Option<&SortTest>) -> Option<&AttributeValue> {
    match test? {
        SortTest::In(values) => values.first(),
        SortTest::Range(low, _) => low.as_ref().map(|(value, _)| value),
        SortTest::Prefix(prefix) => Some(prefix),
    }
}

/// Whether a sort key can pass both tests (`None` passes every key).
fn meet(first: Option<&SortTest>, second: Option<&SortTest>) -> bool {
    let (Some(first), Some(second)) = (first, second) else { return true };
    match (first, second) {
        (SortTest::In(values), test) | (test, SortTest::In(values)) => values.iter().any(|value| passes(test, value)),
        (SortTest::Range(low, high), SortTest::Range(other_low, other_high)) => {
            opens(low.as_ref(), other_high.as_ref()) && opens(other_low.as_ref(), high.as_ref())
        }
        (SortTest::Prefix(prefix), SortTest::Prefix(other)) => starts_with(prefix, other) || starts_with(other, prefix),
        (SortTest::Prefix(prefix), SortTest::Range(low, high))
        | (SortTest::Range(low, high), SortTest::Prefix(prefix)) => {
            // The smallest key with the prefix that passes the lower bound has to pass the upper one.
            let above = low.as_ref().is_none_or(|(low, _)| starts_with(low, prefix) || before(low, prefix));
            let first = match low {
                Some((low, _)) if starts_with(low, prefix) => low,
                _ => prefix,
            };
            above && opens(Some(&(first.clone(), true)), high.as_ref())
        }
    }
}

fn passes(test: &SortTest, value: &AttributeValue) -> bool {
    match test {
        SortTest::In(values) => values.contains(value),
        SortTest::Range(low, high) => {
            let at = Some((value.clone(), true));
            opens(low.as_ref(), at.as_ref()) && opens(at.as_ref(), high.as_ref())
        }
        SortTest::Prefix(prefix) => starts_with(value, prefix),
    }
}

/// Whether there is room between a lower and an upper bound.
fn opens(low: Option<&(AttributeValue, bool)>, high: Option<&(AttributeValue, bool)>) -> bool {
    let (Some((low, low_included)), Some((high, high_included))) = (low, high) else { return true };
    match low.cmp_scalar(high) {
        Some(Ordering::Less) => true,
        Some(Ordering::Equal) => *low_included && *high_included,
        _ => false,
    }
}

fn before(left: &AttributeValue, right: &AttributeValue) -> bool {
    left.cmp_scalar(right) == Some(Ordering::Less)
}

fn starts_with(value: &AttributeValue, prefix: &AttributeValue) -> bool {
    match (value, prefix) {
        (AttributeValue::S(value), AttributeValue::S(prefix)) => value.starts_with(prefix.as_str()),
        (AttributeValue::B(value), AttributeValue::B(prefix)) => value.starts_with(prefix),
        _ => false,
    }
}
