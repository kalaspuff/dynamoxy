//! PartiQL rules of DynamoDB that comparing the backends with generated statements showed missing
//! (`tests/integration/test_partiql_differential.py`). The answers are DynamoDB's, captured by
//! dynoxide-rs 5.0.1 in eu-west-2 and us-east-1 between 2026-10-09 and 2026-11-30
//! (its `tests/partiql_*.rs` and `src/partiql/executor.rs`), unless a test says otherwise.

use std::collections::BTreeMap;

use super::MemoryBackend;
use crate::backend::Backend;
use crate::error::Error;
use crate::types::*;
use crate::value::{AttributeValue, Item, item};

const NOT_WELL_FORMED: &str = "Statement wasn't well formed, can't be processed: ";
const UNKEYED: &str = "must specify the primary key in the where clause.";
const OVERLAPPING: &str = "Overlapping conditions with range keys are not supported in where clause";

fn s(value: &str) -> AttributeValue {
    AttributeValue::s(value)
}

fn n(value: i64) -> AttributeValue {
    AttributeValue::n(value)
}

/// `items` (`pk` S, `sk` N) with an index `by_status` (`status` S, `sk` N), and three items.
async fn backend() -> MemoryBackend {
    let backend = MemoryBackend::default();
    let definition = |name: &str, kind| AttributeDefinition { name: name.into(), attribute_type: kind };
    let key = |partition: &str| KeySchema { partition_key: partition.into(), sort_key: Some("sk".into()) };
    let input = CreateTableInput {
        table_name: "items".into(),
        attribute_definitions: vec![
            definition("pk", ScalarType::S),
            definition("sk", ScalarType::N),
            definition("status", ScalarType::S),
        ],
        key_schema: key("pk"),
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![GlobalSecondaryIndex {
            index_name: "by_status".into(),
            key_schema: key("status"),
            projection: Projection::all(),
            provisioned_throughput: None,
            on_demand_throughput: None,
        }],
        billing_mode: BillingMode::PayPerRequest,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: BTreeMap::new(),
        table_class: None,
        deletion_protection_enabled: false,
    };
    backend.create_table_active(input, None).unwrap();
    let profile = AttributeValue::M(item([("a", n(1)), ("b", n(2))]));
    for stored in [
        item([("pk", s("a")), ("sk", n(1)), ("v", n(1)), ("name", s("Ada")), ("status", s("open"))]),
        item([("pk", s("a")), ("sk", n(2)), ("v", n(5)), ("other", n(5)), ("m", profile)]),
        item([("pk", s("b")), ("sk", n(1)), ("l", AttributeValue::L(vec![n(1), n(2), n(3)]))]),
    ] {
        backend
            .put_item(PutItemInput { table_name: "items".into(), item: stored, ..Default::default() })
            .await
            .unwrap();
    }
    backend
}

fn message(error: &Error) -> String {
    error.as_service().map_or_else(|| error.to_string(), |service| service.message.clone())
}

async fn run(backend: &MemoryBackend, statement: &str, parameters: Vec<AttributeValue>) -> Result<Vec<Item>, String> {
    let input = ExecuteStatementInput { statement: statement.into(), parameters, ..Default::default() };
    backend.execute_statement(input).await.map(|output| output.items).map_err(|error| message(&error))
}

async fn refused(backend: &MemoryBackend, statement: &str) -> String {
    run(backend, statement, vec![]).await.expect_err(statement)
}

/// The keys a WHERE clause selects, as `pk` and `sk`.
async fn found(backend: &MemoryBackend, condition: &str) -> String {
    let items = run(backend, &format!("SELECT * FROM items WHERE {condition}"), vec![]).await.expect(condition);
    let mut keys: Vec<String> = items
        .iter()
        .map(|item| match (&item["pk"], &item["sk"]) {
            (AttributeValue::S(pk), AttributeValue::N(sk)) => format!("{pk}{}", sk.as_str()),
            _ => unreachable!(),
        })
        .collect();
    keys.sort();
    keys.join(" ")
}

fn statements(texts: &[&str]) -> Vec<ParameterizedStatement> {
    texts.iter().map(|text| ParameterizedStatement { statement: (*text).into(), ..Default::default() }).collect()
}

async fn batch(backend: &MemoryBackend, texts: &[&str]) -> BatchExecuteStatementOutput {
    let input = BatchExecuteStatementInput {
        statements: statements(texts),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    backend.batch_execute_statement(input).await.unwrap()
}

/// The error of a batch's only statement: its code, message and table name.
async fn batch_error(backend: &MemoryBackend, text: &str) -> (String, String, Option<String>) {
    let response = batch(backend, &[text]).await.responses.remove(0);
    let error = response.error.expect(text);
    (error.code, error.message.unwrap(), response.table_name)
}

async fn transaction(backend: &MemoryBackend, texts: &[&str]) -> Error {
    let input = ExecuteTransactionInput { transact_statements: statements(texts), ..Default::default() };
    backend.execute_transaction(input).await.unwrap_err()
}

fn reasons(error: &Error) -> Vec<(&str, &str)> {
    error
        .as_service()
        .unwrap()
        .cancellation_reasons
        .iter()
        .map(|reason| (reason.code.as_str(), reason.message.as_deref().unwrap_or_default()))
        .collect()
}

#[tokio::test]
async fn not_may_stand_before_in_and_between() {
    let backend = backend().await;
    // `x NOT IN` is `NOT x IN`: an item without the attribute passes.
    assert_eq!(found(&backend, "v NOT IN [1, 2]").await, "a2 b1");
    assert_eq!(found(&backend, "v NOT BETWEEN 0 AND 3").await, "a2 b1");
    assert_eq!(found(&backend, "pk = 'a' AND v NOT IN (5) AND sk = 1").await, "a1");
    assert!(refused(&backend, "SELECT * FROM items WHERE v NOT = 1").await.starts_with(NOT_WELL_FORMED));
}

#[tokio::test]
async fn is_tests_the_types_of_partiql() {
    let backend = backend().await;
    let types = AttributeValue::M(item([("t", AttributeValue::Bool(true)), ("u", AttributeValue::Null)]));
    let bytes = AttributeValue::B(vec![1]);
    let insert = "INSERT INTO items VALUE {'pk': 't', 'sk': 1, 'x': ?, 'y': ?}";
    run(&backend, insert, vec![types, bytes]).await.unwrap();
    for (condition, expected) in [
        ("name IS STRING", "a1"),
        ("name IS NOT STRING", "a2 b1 t1"),
        ("v IS NUMERIC", "a1 a2"),
        ("l IS LIST", "b1"),
        ("m IS STRUCT", "a2"),
        ("m is tuple", "a2"),
        ("x.t IS BOOL", "t1"),
        ("x.t IS BOOLEAN", "t1"),
        ("x.u IS NULL", "t1"),
        ("y IS BLOB", "t1"),
        ("v IS NOT MISSING", "a1 a2"),
    ] {
        assert_eq!(found(&backend, condition).await, expected, "{condition}");
    }
    for word in ["NUMBER", "MAP", "SET", "BINARY"] {
        assert_eq!(
            refused(&backend, &format!("SELECT * FROM items WHERE v IS {word}")).await,
            format!("{NOT_WELL_FORMED}Expected type name")
        );
    }
}

#[tokio::test]
async fn functions_compare_with_another_attribute() {
    let backend = backend().await;
    run(&backend, "INSERT INTO items VALUE {'pk': 'f', 'sk': 2, 'l': [2, 3], 'x': 'fg'}", vec![]).await.unwrap();
    assert_eq!(found(&backend, "contains(l, sk)").await, "b1 f2");
    assert_eq!(found(&backend, "begins_with(x, pk)").await, "f2");
}

#[tokio::test]
async fn an_update_returns_the_paths_it_changed() {
    let backend = backend().await;
    let update = async |clause: &str, returning: &str| {
        let key = clause.split_once('|').map_or("pk = 'a' AND sk = 2", |(_, key)| key);
        let clause = clause.split('|').next().unwrap();
        run(&backend, &format!("UPDATE items {clause} WHERE {key} RETURNING {returning} *"), vec![]).await.unwrap()
    };
    let changed = |value: i64| vec![item([("m", AttributeValue::M(item([("a", n(value))])))])];
    assert_eq!(update("SET m.a = 7", "MODIFIED NEW").await, changed(7));
    assert_eq!(update("SET m.a = 8", "MODIFIED OLD").await, changed(7));
    assert_eq!(update("REMOVE other", "MODIFIED OLD").await, [item([("other", n(5))])]);
    assert!(update("REMOVE v", "MODIFIED NEW").await.is_empty(), "nothing left to return is no row");
    assert!(update("SET added = 1", "MODIFIED OLD").await.is_empty());
    let list = |values: Vec<AttributeValue>| [item([("l", AttributeValue::L(values))])];
    assert_eq!(update("SET l[2] = 9 SET l[0] = 8|pk = 'b' AND sk = 1", "MODIFIED NEW").await, list(vec![n(8), n(9)]));
    for variant in ["ALL NEW", "MODIFIED OLD", "MODIFIED NEW"] {
        assert_eq!(
            refused(&backend, &format!("DELETE FROM items WHERE pk = 'a' AND sk = 1 RETURNING {variant} *")).await,
            format!(
                "Invalid returning clause: RETURNING {variant} *. Only RETURNING ALL OLD * is allowed in DELETE statements."
            )
        );
    }
}

#[tokio::test]
async fn operands_and_paths_are_checked_before_the_table_is_looked_up() {
    let backend = backend().await;
    let operator = |operator: &str, kind: &str| {
        format!(
            "Incorrect operand type for operator or function; operator or function: {operator}, operand type: {kind}"
        )
    };
    for (condition, expected) in [
        ("v > NULL", operator(">", "NULL")),
        ("v <= [1]", operator("<=", "L")),
        ("v < TRUE", operator("<", "BOOL")),
        ("v BETWEEN NULL AND NULL", operator("BETWEEN", "NULL")),
        ("begins_with(name, 1)", operator("begins_with", "N")),
    ] {
        for table in ["items", "missing"] {
            let statement = format!("SELECT * FROM {table} WHERE pk = 'a' AND {condition}");
            assert_eq!(refused(&backend, &statement).await, expected, "{statement}");
        }
        let statement = format!("DELETE FROM items WHERE pk = 'a' AND sk = 1 AND {condition}");
        assert_eq!(refused(&backend, &statement).await, expected, "{statement}");
    }
    let error = refused(&backend, "SELECT * FROM items WHERE v BETWEEN 5 AND 1").await;
    assert!(
        error.starts_with("The BETWEEN operator requires upper bound to be greater than or equal to lower bound"),
        "{error}"
    );
    let error = refused(&backend, "SELECT * FROM items WHERE attribute_type(v, 'X')").await;
    assert!(error.starts_with("Invalid attribute type name found"), "{error}");
    let error = refused(&backend, "SELECT * FROM items WHERE v BETWEEN 1 AND 'x'").await;
    assert!(error.starts_with("The BETWEEN operator requires same data type for lower and upper bounds"), "{error}");
}

#[tokio::test]
async fn a_select_returns_a_path_under_its_last_name() {
    let backend = backend().await;
    let select =
        async |paths: &str, key: &str| run(&backend, &format!("SELECT {paths} FROM items WHERE {key}"), vec![]).await;
    assert_eq!(
        select("m.a, m.b, sk", "pk = 'a' AND sk = 2").await.unwrap(),
        [item([("a", n(1)), ("b", n(2)), ("sk", n(2))])]
    );
    assert_eq!(select("l[0], l[2]", "pk = 'b'").await.unwrap(), [item([("l[0]", n(1)), ("l[2]", n(3))])]);
    assert_eq!(select("m.a, zz", "pk = 'b'").await.unwrap(), [Item::new()], "a row for each item");
    // So no two paths may have one name.
    assert_eq!(select("m.a, other.a", "pk = 'a'").await.unwrap_err(), "Duplicate identifiers in select clause: a");
    assert_eq!(select("v, v", "pk = 'a'").await.unwrap_err(), "Duplicate identifiers in select clause: v");
}

#[tokio::test]
async fn overlapping_paths_name_the_later_one_first() {
    let backend = backend().await;
    let overlap = "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: ";
    for (statement, paths) in [
        ("SELECT m, m.a FROM items WHERE pk = 'a'", "[m, a], path two: [m]"),
        ("SELECT m.a, m FROM items", "[m], path two: [m, a]"),
        ("UPDATE items SET m = 1 REMOVE m.a WHERE pk = 'a' AND sk = 2 AND v = 9", "[m, a], path two: [m]"),
        ("UPDATE items SET v = 1 SET v = 2 WHERE pk = 'missing' AND sk = 2", "[v], path two: [v]"),
    ] {
        assert_eq!(refused(&backend, statement).await, format!("{overlap}{paths}"), "{statement}");
    }
    // In a transaction it is the statement's reason, and in a batch its error without a table.
    let statement = "UPDATE items SET v = 1 REMOVE v WHERE pk = 'a' AND sk = 2";
    let message = format!("{overlap}[v], path two: [v]");
    assert_eq!(reasons(&transaction(&backend, &[statement]).await), [("ValidationError", message.as_str())]);
    assert_eq!(batch_error(&backend, statement).await, ("ValidationError".into(), message, None));
    // The key comes first.
    assert_eq!(
        refused(&backend, "UPDATE items SET v = 1 REMOVE v WHERE pk = 'a'").await,
        "Where clause does not contain a mandatory equality on all key attributes"
    );
}

#[tokio::test]
async fn update_operands_are_checked_for_an_item_that_meets_the_condition() {
    let backend = backend().await;
    let error = |operator: &str, kind: &str| {
        format!(
            "Incorrect operand type for operator or function; operator or function: {operator}, operand type: {kind}"
        )
    };
    for (set, expected) in [
        ("SET v = v + 's'", error("+", "S")),
        ("SET v = v - TRUE", error("-", "BOOL")),
        ("SET v = list_append(v, 1)", error("list_append", "N")),
    ] {
        let update = async |key: &str| refused(&backend, &format!("UPDATE items {set} WHERE {key}")).await;
        assert_eq!(update("pk = 'a' AND sk = 1").await, expected);
        assert_eq!(update("pk = 'a' AND sk = 1 AND v = 9").await, "The conditional request failed");
        assert_eq!(update("pk = 'missing' AND sk = 1").await, "The conditional request failed");
    }
}

#[tokio::test]
async fn a_read_by_key_compares_no_key_with_an_attribute() {
    let backend = backend().await;
    let error = |name: &str| {
        format!("Filter Expression can only contain non-primary key attributes: Primary key attribute: {name}")
    };
    for (condition, name) in [("sk = v", "sk"), ("v < sk", "sk"), ("sk BETWEEN 0 AND v", "sk"), ("pk = name", "pk")] {
        let statement = format!("SELECT * FROM items WHERE pk = 'a' AND {condition}");
        assert_eq!(refused(&backend, &statement).await, error(name), "{statement}");
    }
    assert_eq!(found(&backend, "pk = 'a' AND NOT sk = v").await, "a2");
    assert_eq!(found(&backend, "sk = v").await, "a1", "a scan");
}

#[tokio::test]
async fn a_select_names_its_keys_with_values_of_their_types() {
    let backend = backend().await;
    let schema =
        |name: &str| format!("Key attribute's data type should match its data type in table's schema: Key {name}");
    for (condition, expected) in [
        ("pk = TRUE", "Key value must be of type S, N, or B. Key name: pk, Key type: BOOL".to_owned()),
        ("pk = 1", schema("pk")),
        ("pk IN ['a', 1]", schema("pk")),
        ("pk = 'a' AND sk = '1'", schema("sk")),
        ("pk = 'a' AND sk > 'x'", schema("sk")),
    ] {
        assert_eq!(refused(&backend, &format!("SELECT * FROM items WHERE {condition}")).await, expected, "{condition}");
    }
    assert_eq!(refused(&backend, "SELECT * FROM items.by_status WHERE status = 1").await, schema("status"));
    // A scan compares, and finds nothing.
    assert_eq!(found(&backend, "sk = '1'").await, "");
}

#[tokio::test]
async fn a_select_reads_no_key_twice() {
    let backend = backend().await;
    for condition in [
        "pk IN ['a', 'a']",
        "pk = 'a' AND sk IN [1, 1.0]",
        "pk = 'a' OR pk = 'a'",
        "pk = 'a' OR (pk = 'a' AND sk = 1)",
        "(pk = 'a' AND sk <= 1) OR (pk = 'a' AND sk >= 1)",
        "pk = 'a' AND (sk = 1 OR sk BETWEEN 0 AND 3)",
        "pk IN ['a', 'b'] OR pk = 'b'",
        // Neither gives the sort key a range of its own.
        "pk = 'a' AND (contains(sk, 1) OR sk = 1)",
        "pk = 'a' AND (sk = v OR sk = 1)",
    ] {
        assert_eq!(
            refused(&backend, &format!("SELECT * FROM items WHERE {condition}")).await,
            OVERLAPPING,
            "{condition}"
        );
    }
    for (condition, expected) in [
        ("(pk = 'a' AND sk < 2) OR (pk = 'a' AND sk >= 2)", "a1 a2"),
        ("pk = 'a' OR pk = 'b'", "a1 a2 b1"),
        ("pk = 'a' AND pk IN ['a', 'b'] OR pk = 'b'", "a1 a2 b1"),
        ("pk = 'a' AND (v = 1 OR v = 5)", "a1 a2"),
        ("pk = 'a' AND sk = 1 AND (size(pk) = 1 OR v = 5)", "a1"),
        // A clause that reads every item, or filters keys, is not checked.
        ("pk = 'a' OR pk = 'a' OR v = 1", "a1 a2"),
        ("pk = 'a' AND sk >= 1 AND sk <= 1 OR pk = 'a' AND sk = 1", "a1"),
        ("pk = 'a' AND sk <> 1 OR pk = 'a'", "a1 a2"),
        ("(pk = 'a' OR pk = 'a') AND pk <> 'b'", "a1 a2"),
    ] {
        assert_eq!(found(&backend, condition).await, expected, "{condition}");
    }
}

#[tokio::test]
async fn a_select_by_key_takes_no_negated_key_beside_a_filter() {
    let backend = backend().await;
    let error = |name: &str| {
        format!("Filter Expression can only contain non-primary key attributes: Primary key attribute: {name}")
    };
    for condition in ["pk = 'a' AND (v = 1 OR sk NOT IN [1])", "pk = 'a' AND (v = 1 OR NOT sk = 2)"] {
        assert_eq!(
            refused(&backend, &format!("SELECT * FROM items WHERE {condition}")).await,
            error("sk"),
            "{condition}"
        );
    }
    assert_eq!(found(&backend, "pk = 'a' AND (v = 1 OR sk <> 1)").await, "a1 a2");
    assert_eq!(found(&backend, "pk = 'a' AND sk NOT IN [1]").await, "a2");
    assert_eq!(found(&backend, "v = 1 OR sk NOT IN [1]").await, "a1 a2", "a scan filters any attribute");
}

#[tokio::test]
async fn a_batch_reads_by_the_primary_key_alone() {
    let backend = backend().await;
    let output = batch(&backend, &["SELECT v FROM items WHERE pk IN ['a'] AND 1 = sk AND sk = 1"]).await;
    assert_eq!(output.responses[0].item, Some(item([("v", n(1))])));
    for text in [
        "SELECT * FROM items WHERE pk = 'a'",
        "SELECT * FROM items WHERE pk = 'a' AND sk = 1 AND v = 1",
        "SELECT * FROM items WHERE pk = 'a' AND sk = 1 AND sk = 2",
        "SELECT * FROM items WHERE pk IN ['a', 'b'] AND sk = 1",
        "SELECT * FROM items.by_status WHERE status = 'open' AND sk = 1",
    ] {
        let unkeyed = format!("Select statements within BatchExecuteStatement {UNKEYED}");
        assert_eq!(batch_error(&backend, text).await, ("ValidationError".into(), unkeyed, None), "{text}");
        let error = message(&transaction(&backend, &["SELECT * FROM items WHERE pk = 'b' AND sk = 1", text]).await);
        let expected = if text.contains("by_status") {
            "Reads on indices are not supported within transactions.".to_owned()
        } else {
            format!("Select statements within ExecuteTransaction {UNKEYED}")
        };
        assert_eq!(error, format!("Validation failed in TransactStatements[1]: {expected}"), "{text}");
    }
}

#[tokio::test]
async fn a_batch_names_the_table_of_what_the_table_refused() {
    let backend = backend().await;
    let table = Some("items".to_owned());
    let mismatch = "Key attribute's data type should match its data type in table's schema: Key pk";
    for (text, code, expected) in [
        ("SELECT * FROM items WHERE pk = 'a' AND", "ValidationError", None),
        ("UPDATE items SET v = 1 WHERE pk = 'a'", "ValidationError", None),
        ("UPDATE items SET v = 1 WHERE pk = 'a' AND sk = 1 AND v > NULL", "ValidationError", None),
        ("UPDATE items SET v = 1 WHERE pk = 'a' AND sk = 1 AND v = 9", "ConditionalCheckFailed", table.clone()),
        ("INSERT INTO items VALUE {'pk': 'a', 'sk': 1}", "DuplicateItem", table.clone()),
        ("UPDATE items SET sk = 2 WHERE pk = 'a' AND sk = 1", "ValidationError", table.clone()),
        ("UPDATE items SET name.given = 2 WHERE pk = 'a' AND sk = 1", "ValidationError", table.clone()),
        ("DELETE FROM missing WHERE pk = 'a'", "ResourceNotFound", Some("missing".to_owned())),
    ] {
        let error = batch_error(&backend, text).await;
        assert_eq!((error.0.as_str(), error.2), (code, expected), "{text}: {}", error.1);
    }
    assert_eq!(batch_error(&backend, "UPDATE items SET v = 1 WHERE pk = 1 AND sk = 1").await.1, mismatch);
    // A failed statement is charged the write it tried, when another one of its batch ran.
    let failing = "UPDATE items SET v = 1 WHERE pk = 'a' AND sk = 1 AND v = 9";
    assert!(batch(&backend, &[failing]).await.consumed_capacity.is_empty());
    let output = batch(&backend, &[failing, "INSERT INTO items VALUE {'pk': 'new', 'sk': 1}"]).await;
    assert_eq!(output.consumed_capacity[0].capacity_units, 2.0);
}

#[tokio::test]
async fn a_transaction_says_which_statement_it_refuses() {
    let backend = backend().await;
    let read = "SELECT * FROM items WHERE pk = 'a' AND sk = 1";
    let error = message(&transaction(&backend, &[read, "SELECT * FORM items"]).await);
    assert!(error.starts_with(&format!("Validation failed in TransactStatements[1]: {NOT_WELL_FORMED}")), "{error}");
    let error = message(&transaction(&backend, &["DELETE FROM items WHERE pk = 'a' AND sk = 1 AND v > NULL"]).await);
    assert_eq!(
        error,
        "Validation failed in TransactStatements[0]: Incorrect operand type for operator or function; operator or function: >, operand type: NULL"
    );
}

#[tokio::test]
async fn a_key_of_another_type_cancels_a_transaction() {
    let backend = backend().await;
    let mismatch = ("ValidationError", "The provided key element does not match the schema");
    for (text, other) in [
        ("SELECT * FROM items WHERE pk = 1 AND sk = 1", "SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
        ("UPDATE items SET v = 1 WHERE pk = 'a' AND sk = 'x'", "DELETE FROM items WHERE pk = 'a' AND sk = 1 AND v = 9"),
        ("DELETE FROM items WHERE pk = 'a' AND sk = 'x'", "DELETE FROM items WHERE pk = 'a' AND sk = 1"),
    ] {
        // The keys are checked before any condition: the other statements have no reason.
        assert_eq!(reasons(&transaction(&backend, &[other, text]).await), [("None", ""), mismatch], "{text}");
    }
}

#[tokio::test]
async fn a_delete_of_a_missing_item_fails_its_condition_when_the_transaction_is_cancelled() {
    let backend = backend().await;
    let missing = "DELETE FROM items WHERE pk = 'zz' AND sk = 1 AND v = 1";
    let input = ExecuteTransactionInput { transact_statements: statements(&[missing]), ..Default::default() };
    backend.execute_transaction(input).await.expect("deletes nothing by itself");
    let failing = "UPDATE items SET v = 1 WHERE pk = 'a' AND sk = 1 AND v = 9";
    let failed = ("ConditionalCheckFailed", "The conditional request failed");
    let without = "DELETE FROM items WHERE pk = 'yy' AND sk = 1";
    assert_eq!(reasons(&transaction(&backend, &[missing, failing, without]).await), [failed, failed, ("None", "")]);
}

#[tokio::test]
async fn a_statement_over_8192_characters_refuses_its_batch_or_transaction() {
    let backend = backend().await;
    let long = format!("SELECT * FROM items WHERE pk = 'a' AND sk = 1{}", " ".repeat(8_192));
    let input = BatchExecuteStatementInput {
        statements: statements(&["SELECT * FROM items WHERE pk = 'b' AND sk = 1", &long]),
        ..Default::default()
    };
    let error = message(&backend.batch_execute_statement(input).await.unwrap_err());
    assert!(error.contains("at 'statements.2.member.statement' failed to satisfy constraint"), "{error}");
    let error = message(&transaction(&backend, &[&long]).await);
    assert!(error.contains("at 'transactStatements.1.member.statement' failed to satisfy constraint"), "{error}");
    assert!(error.ends_with("Member must have length less than or equal to 8192"), "{error}");
}

#[tokio::test]
async fn parameters_stand_for_whole_attributes_only() {
    let backend = backend().await;
    let refused = async |text: &str, count: usize| run(&backend, text, vec![s("x"); count]).await.expect_err(text);
    assert_eq!(
        refused("INSERT INTO items VALUE {'pk': ?, 'sk': 9, 'm': {'a': ?}}", 2).await,
        "Unsupported data type: Parameter under key root.a at 1:55:1"
    );
    let bag = "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags";
    assert_eq!(refused("SELECT * FROM items WHERE tags = <<?>>", 1).await, format!("{bag} at 1:36:1"));
    assert_eq!(
        refused("SELECT * FROM items WHERE tags = <<'a', ?>>", 1).await,
        "Unsupported data type: Parameter under key root at 1:41:1"
    );
    run(&backend, "INSERT INTO items VALUE {'pk': ?, 'sk': 9, 'm': ?}", vec![s("z"), s("m")]).await.unwrap();
}

#[tokio::test]
async fn limit_and_capacity_count_the_keys_a_read_names() {
    let backend = backend().await;
    let large = "x".repeat(8_000);
    let insert = format!("INSERT INTO items VALUE {{'pk': 'a', 'sk': 0, 'z': '{large}'}}");
    run(&backend, &insert, vec![]).await.unwrap();
    let page = async |condition: &str, limit: Option<u32>, next_token: Option<String>| {
        let input = ExecuteStatementInput {
            statement: format!("SELECT sk FROM items {condition}"),
            limit,
            next_token,
            return_consumed_capacity: ReturnConsumedCapacity::Total,
            ..Default::default()
        };
        backend.execute_statement(input).await.unwrap()
    };
    // The 8 KB item before it is neither charged nor counted by Limit.
    let output = page("WHERE pk = 'a' AND sk = 1", Some(1), None).await;
    assert_eq!((output.items.as_slice(), output.next_token), ([item([("sk", n(1))])].as_slice(), None));
    assert_eq!(output.consumed_capacity.unwrap().capacity_units, 0.5);
    let output = batch(&backend, &["SELECT sk FROM items WHERE pk = 'a' AND sk = 1"]).await;
    assert_eq!(output.consumed_capacity[0].capacity_units, 0.5);
    // Limit ends a page of any other read with a token, for an empty last page.
    for (condition, more) in [
        ("WHERE pk = 'a' AND sk BETWEEN 1 AND 2", false),
        ("WHERE pk = 'a' AND sk <= 1", false),
        ("WHERE pk = 'a' AND sk > 0", true),
        ("WHERE pk = 'a' AND sk IN [1, 2]", true),
        ("WHERE pk = 'a' AND sk IN [1, 2] ORDER BY sk DESC", true),
        ("WHERE pk = 'b' OR (pk = 'a' AND sk = 1)", true),
    ] {
        let first = page(condition, Some(2), None).await;
        assert_eq!((first.items.len(), first.next_token.is_some()), (2, more), "{condition}");
        if more {
            let last = page(condition, Some(2), first.next_token).await;
            assert_eq!((last.items.len(), last.next_token), (0, None), "{condition}");
        }
    }
    // A DELETE of a missing item costs a write, in a transaction too.
    let input = ExecuteTransactionInput {
        transact_statements: statements(&["DELETE FROM items WHERE pk = 'zz' AND sk = 1"]),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    assert_eq!(backend.execute_transaction(input).await.unwrap().consumed_capacity[0].capacity_units, 2.0);
}

#[tokio::test]
async fn a_comma_separates_two_members_and_ends_no_list() {
    // `[1,]`, `FOO(1,)`, `REMOVE a, b` and the semicolons: tests/partiql_number_literals.rs and
    // src/partiql/parser.rs of dynoxide-rs. The other lists are read by the same rule.
    let backend = backend().await;
    let stored = run(&backend, "SELECT * FROM items", vec![]).await.unwrap();
    for (statement, near) in [
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1, 'l': [1,]}", "]"),
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1, 'l': [,1]}", ","),
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1, 'l': [1,,2]}", ","),
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1, 'l': [1 2]}", "2"),
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1,}", "}"),
        ("INSERT INTO items VALUE {'pk': 'c', 'sk': 1, 't': <<1,>>}", ">>"),
        ("SELECT * FROM items WHERE pk IN ('a',)", ")"),
        ("SELECT * FROM items WHERE pk IN ,'a')", ","),
        ("SELECT * FROM items WHERE pk IN 'a')", "a"),
        ("UPDATE items SET v = set_add(v, <<1>>,) WHERE pk = 'a' AND sk = 1", ")"),
        ("UPDATE items SET v = 2,, name = 'x' WHERE pk = 'a' AND sk = 1", ","),
        // REMOVE takes one path.
        ("UPDATE items REMOVE v, name WHERE pk = 'a' AND sk = 1", ","),
        ("UPDATE items REMOVE v, name = 'x' WHERE pk = 'a' AND sk = 1", ","),
        ("SELECT * FROM items; SELECT * FROM items", "SELECT"),
        ("SELECT * FROM items;;", ";"),
    ] {
        assert_eq!(
            refused(&backend, statement).await,
            format!("{NOT_WELL_FORMED}unexpected token near '{near}'"),
            "{statement}"
        );
    }
    // After the comma of a SET comes a path, which none of these words starts.
    for rest in ["WHERE", "SET name = 'x' WHERE", "REMOVE name WHERE"] {
        assert_eq!(
            refused(&backend, &format!("UPDATE items SET v = 2, {rest} pk = 'a' AND sk = 1")).await,
            format!("{NOT_WELL_FORMED}Expected identifier for simple path"),
            "{rest}"
        );
    }
    assert_eq!(run(&backend, "SELECT * FROM items;", vec![]).await.unwrap(), stored, "nothing was written");

    let update = "UPDATE items SET v = 2, name = 'x' REMOVE status SET w = 3 REMOVE other \
                  WHERE pk = 'a' AND sk = 1 RETURNING ALL NEW *;";
    let updated = item([("pk", s("a")), ("sk", n(1)), ("v", n(2)), ("name", s("x")), ("w", n(3))]);
    assert_eq!(run(&backend, update, vec![]).await.unwrap(), [updated]);
}

#[tokio::test]
async fn in_takes_at_most_100_operands() {
    let backend = backend().await;
    let members = |count: usize| vec!["1"; count].join(", ");
    assert_eq!(found(&backend, &format!("v IN ({})", members(100))).await, "a1");
    for condition in [format!("v IN ({})", members(101)), format!("v NOT IN [{}]", members(101))] {
        assert_eq!(
            refused(&backend, &format!("SELECT * FROM items WHERE {condition}")).await,
            "The IN operator is provided with too many operands; number of operands: 101"
        );
    }
}

#[tokio::test]
async fn a_reserved_word_in_a_path_needs_quotes() {
    let backend = backend().await;
    let refusal = format!("{NOT_WELL_FORMED}Invalid path dot component");
    for word in ["absolute", "count", "date", "Inner", "key", "VALUE", "zone"] {
        for statement in [
            format!("SELECT m.{word} FROM items"),
            format!("SELECT * FROM items WHERE m.{word} = 1"),
            format!("UPDATE items SET m.{word} = 1 WHERE pk = 'a' AND sk = 1"),
            format!("UPDATE items REMOVE m.{word} WHERE pk = 'a' AND sk = 1"),
        ] {
            assert_eq!(refused(&backend, &statement).await, refusal, "{statement}");
        }
    }
    let insert = "INSERT INTO items VALUE {'pk': 'r', 'sk': 1, 'm': {'date': 1, 'year': 2}}";
    run(&backend, insert, vec![]).await.unwrap();
    // The parts of a date are not reserved, and neither is a word that begins as a reserved one.
    let read = "SELECT m.\"date\", m.year, m.dates FROM items WHERE pk = 'r' AND m.\"date\" = 1 AND m.year = 2";
    assert_eq!(run(&backend, read, vec![]).await.unwrap(), [item([("date", n(1)), ("year", n(2))])]);
}

#[tokio::test]
async fn a_word_of_the_statement_is_no_operand() {
    let backend = backend().await;
    for (condition, message) in [
        ("pk = AND", "Unexpected operator"),
        ("pk = like", "Unexpected operator"),
        ("IS NULL", "Unexpected operator"),
        ("pk = 'a' AND BETWEEN 1 AND 2", "Unexpected operator"),
        ("pk = WHERE", "Unexpected keyword"),
        ("ORDER BY pk", "Unexpected keyword"),
        ("v IN (1, select)", "Unexpected keyword"),
    ] {
        let statement = format!("SELECT * FROM items WHERE {condition}");
        assert_eq!(refused(&backend, &statement).await, format!("{NOT_WELL_FORMED}{message}"), "{statement}");
    }
    for condition in ["name = missing", "MISSING <> name", "name IN [MISSING]", "name BETWEEN missing AND 'z'"] {
        assert_eq!(
            refused(&backend, &format!("SELECT * FROM items WHERE {condition}")).await,
            "MISSING must be compared using IS operator",
            "{condition}"
        );
    }
}

#[tokio::test]
async fn the_keys_of_an_item_are_strings_with_a_character_or_more() {
    let backend = backend().await;
    for (statement, at) in [
        ("INSERT INTO items VALUE {\"pk\": 'q', 'sk': 1}", "1:26:4"),
        ("INSERT INTO items VALUE {'pk': 'q', 'sk': 1, 'm': {\"a\": 1}}", "1:52:3"),
        ("INSERT INTO items VALUE {'pk': 'q', 'sk': 1, 'l': [{\"a\": 1}]}", "1:53:3"),
        ("INSERT INTO items VALUE {'pk': 'q', 'sk': 1, 'm': {'l': [[], {'b': {\"a\": 1}}]}}", "1:69:3"),
    ] {
        assert_eq!(
            refused(&backend, statement).await,
            format!("Tuple keys must be of type String. Actual type: Id under root at {at}"),
            "{statement}"
        );
    }
    for statement in [
        "INSERT INTO items VALUE {'pk': 'q', 'sk': 1, '': 1}",
        "INSERT INTO items VALUE {'pk': 'q', 'sk': 1, 'm': {'x': {'': 1}}}",
        "UPDATE items SET v = {'': 1} WHERE pk = 'a' AND sk = 1",
        "SELECT * FROM items WHERE v = [{'': 1}]",
    ] {
        assert_eq!(refused(&backend, statement).await, "Path component cannot be an empty string", "{statement}");
    }
}

#[tokio::test]
async fn a_sign_belongs_to_a_number_only_where_a_value_may_stand() {
    let backend = backend().await;
    let update =
        "UPDATE items SET v = v -1, other = -7, l = [-1, - 2] WHERE pk = 'a' AND sk = 2 RETURNING MODIFIED NEW *";
    let error = refused(&backend, update).await;
    assert!(error.contains("unexpected token near '-'"), "{error}");
    let update = "UPDATE items SET v = v -1, other = -7, l = [-1] WHERE pk = 'a' AND sk = 2 RETURNING MODIFIED NEW *";
    let l = AttributeValue::L(vec![n(-1)]);
    assert_eq!(run(&backend, update, vec![]).await.unwrap(), [item([("v", n(4)), ("other", n(-7)), ("l", l)])]);
    let update = "UPDATE items SET v = \"v\"-1 WHERE pk = 'a' AND sk = 2 RETURNING MODIFIED NEW *";
    assert_eq!(run(&backend, update, vec![]).await.unwrap(), [item([("v", n(3))])]);
    for (condition, keys) in [
        ("other = -7", "a2"),
        ("other BETWEEN -8 AND -6", "a2"),
        ("v = 1 OR -7 = other", "a1 a2"),
        ("other IN (-1, -7)", "a2"),
        ("NOT -7 < v", "b1"),
        ("v = 3e0 AND other <= -0.7E+1", "a2"),
    ] {
        assert_eq!(found(&backend, condition).await, keys, "{condition}");
    }
}

#[tokio::test]
async fn groups_and_lists_beside_each_other_do_not_nest() {
    let backend = backend().await;
    let groups = vec!["(v = 1)"; 150].join(" OR ");
    assert_eq!(found(&backend, &groups).await, "a1");
    let lists = vec!["[]"; 150].join(", ");
    let statement = format!("INSERT INTO items VALUE {{'pk': 'n', 'sk': 1, 'l': [{lists}]}}");
    run(&backend, &statement, vec![]).await.unwrap();
}

#[tokio::test]
async fn every_literal_is_stored_as_what_it_says() {
    let backend = backend().await;
    let statement = "INSERT INTO items VALUE {'pk': 'it''s', 'sk': 1, 't': TRUE, 'f': False, 'n': null, 'size': 3, \
                     'ss': <<'x', 'y'>>, 'ns': <<1, 2>>, 'm': {'a b': 1}}";
    run(&backend, statement, vec![]).await.unwrap();
    let stored = run(&backend, "SELECT * FROM items WHERE pk = 'it''s'", vec![]).await.unwrap();
    let expected = item([
        ("pk", s("it's")),
        ("sk", n(1)),
        ("t", AttributeValue::Bool(true)),
        ("f", AttributeValue::Bool(false)),
        ("n", AttributeValue::Null),
        ("size", n(3)),
        ("ss", AttributeValue::Ss(vec!["x".into(), "y".into()])),
        ("ns", AttributeValue::Ns(vec![1.into(), 2.into()])),
        ("m", AttributeValue::M(item([("a b", n(1))]))),
    ]);
    assert_eq!(stored, [expected]);
    // `size` is an attribute's name in quotes only, and a path may name a key in brackets.
    for condition in ["\"size\" = 3", "size(ss) = 2", "m['a b'] = 1", "f = FALSE AND t = true AND n = NULL"] {
        assert_eq!(found(&backend, condition).await, "it's1", "{condition}");
    }
    // A binary value has no literal: a parameter gives it, also in a set.
    let bytes = |byte: u8| AttributeValue::B(vec![byte, 0xff]);
    let set = AttributeValue::Bs(vec![vec![1], vec![2]]);
    let insert = "INSERT INTO items VALUE {'pk': 'b', 'sk': 9, 'b': ?, 'bs': ?}";
    run(&backend, insert, vec![bytes(1), set.clone()]).await.unwrap();
    let read = "SELECT b, bs FROM items WHERE pk = 'b' AND sk = 9 AND b = ?";
    assert_eq!(run(&backend, read, vec![bytes(1)]).await.unwrap(), [item([("b", bytes(1)), ("bs", set)])]);
    assert_eq!(run(&backend, read, vec![bytes(2)]).await.unwrap(), [] as [Item; 0]);
}

#[tokio::test]
async fn if_not_exists_gives_a_value_where_there_is_none() {
    let backend = backend().await;
    let update = "UPDATE items SET v = if_not_exists(v, 9), fresh = if_not_exists(fresh, 9) \
                  WHERE pk = 'a' AND sk = 2 RETURNING MODIFIED NEW *";
    let updated = item([("v", n(5)), ("fresh", n(9))]);
    assert_eq!(run(&backend, update, vec![]).await.unwrap(), [updated]);
}

#[tokio::test]
async fn if_not_exists_and_list_append_stand_wherever_an_operand_may() {
    // Each result as DynamoDB gave it to dynoxide-rs (`tests/partiql_small_differences.rs`), or as
    // dynoxide-rs 5.0.1 answers.
    let backend = backend().await;
    let list = |values: &[i64]| AttributeValue::L(values.iter().copied().map(n).collect());
    let set = async |value: &str| {
        let update = format!("UPDATE items SET z = {value} WHERE pk = 'b' AND sk = 1 RETURNING MODIFIED NEW *");
        run(&backend, &update, vec![]).await.map(|items| items[0]["z"].clone())
    };
    for (value, expected) in [
        ("if_not_exists(q, 0) + 1", n(1)),
        ("1 + if_not_exists(q, 1)", n(2)),
        ("if_not_exists(sk, 5) - if_not_exists(q, 3)", n(-2)),
        ("list_append(if_not_exists(q, []), [4])", list(&[4])),
        ("list_append(if_not_exists(l, []), [4])", list(&[1, 2, 3, 4])),
        ("list_append(l, list_append([8], [9]))", list(&[1, 2, 3, 8, 9])),
        ("if_not_exists(q, if_not_exists(sk, 7))", n(1)),
    ] {
        assert_eq!(set(value).await, Ok(expected), "{value}");
    }
    let operand = |operator: &str, kind: &str| {
        let function = "Incorrect operand type for operator or function; operator or function";
        format!("{function}: {operator}, operand type: {kind}")
    };
    let incorrect = "An operand in the update expression has an incorrect data type";
    for (value, expected) in [
        ("1 + if_not_exists(q, 'a')", incorrect.to_owned()),
        ("list_append(if_not_exists(q, 1), [1])", incorrect.to_owned()),
        ("list_append(l, [1]) + 1", operand("+", "L")),
        ("list_append(l, 1)", operand("list_append", "N")),
        ("if_not_exists(1, 2)", format!("{NOT_WELL_FORMED}unexpected token near 'WHERE'")),
    ] {
        assert_eq!(set(value).await, Err(expected), "{value}");
    }
    let deep = format!("{}q{}", "if_not_exists(q, ".repeat(300), ")".repeat(300));
    assert!(set(&deep).await.unwrap_err().contains("levels deep"));
}

#[tokio::test]
async fn pages_of_a_table_with_binary_keys_continue() {
    let backend = MemoryBackend::default();
    let definition = |name: &str, kind| AttributeDefinition { name: name.into(), attribute_type: kind };
    let input = CreateTableInput {
        table_name: "bytes".into(),
        attribute_definitions: vec![definition("pk", ScalarType::B), definition("sk", ScalarType::B)],
        key_schema: KeySchema { partition_key: "pk".into(), sort_key: Some("sk".into()) },
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![],
        billing_mode: BillingMode::PayPerRequest,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: BTreeMap::new(),
        table_class: None,
        deletion_protection_enabled: false,
    };
    backend.create_table_active(input, None).unwrap();
    let key = |sort: u8| item([("pk", AttributeValue::B(vec![0, 0xff])), ("sk", AttributeValue::B(vec![sort, 0x0a]))]);
    for sort in [0, 1, 0x10, 0xff] {
        let input = PutItemInput { table_name: "bytes".into(), item: key(sort), ..Default::default() };
        backend.put_item(input).await.unwrap();
    }
    let mut input =
        ExecuteStatementInput { statement: "SELECT * FROM bytes".into(), limit: Some(1), ..Default::default() };
    let mut read = Vec::new();
    for _ in 0..10 {
        let page = backend.execute_statement(input.clone()).await.unwrap();
        read.extend(page.items);
        input.next_token = page.next_token;
        if input.next_token.is_none() {
            break;
        }
    }
    assert_eq!(read, [key(0), key(1), key(0x10), key(0xff)]);
}

#[tokio::test]
async fn batches_take_25_statements_and_transactions_100() {
    let backend = backend().await;
    let insert = |count: usize| -> Vec<ParameterizedStatement> {
        let texts = (0..count).map(|at| format!("INSERT INTO items VALUE {{'pk': 'many', 'sk': {at}}}"));
        texts.map(|statement| ParameterizedStatement { statement, ..Default::default() }).collect()
    };
    for count in [0, 26, 40] {
        let input = BatchExecuteStatementInput { statements: insert(count), ..Default::default() };
        let error = message(&backend.batch_execute_statement(input).await.unwrap_err());
        assert!(error.contains("less than or equal to 25"), "{count}: {error}");
    }
    let input = BatchExecuteStatementInput { statements: insert(25), ..Default::default() };
    let output = backend.batch_execute_statement(input).await.unwrap();
    assert!(output.responses.iter().all(|response| response.error.is_none()));
    run(&backend, "DELETE FROM items WHERE pk = 'many' AND sk = 0", vec![]).await.unwrap();
    for count in [0, 101, 150] {
        let input = ExecuteTransactionInput { transact_statements: insert(count), ..Default::default() };
        let error = message(&backend.execute_transaction(input).await.unwrap_err());
        assert!(error.contains("less than or equal to 100"), "{count}: {error}");
    }
    let read = (0..100).map(|at| format!("SELECT * FROM items WHERE pk = 'many' AND sk = {at}"));
    let transact_statements =
        read.map(|statement| ParameterizedStatement { statement, ..Default::default() }).collect();
    let input = ExecuteTransactionInput {
        transact_statements,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    let output = backend.execute_transaction(input).await.unwrap();
    assert_eq!(output.responses.iter().flatten().count(), 24);
    assert_eq!(output.consumed_capacity[0].capacity_units, 200.0, "two units for each, found or not");
}

#[tokio::test]
async fn the_token_of_a_transaction_has_1_to_36_characters() {
    let backend = backend().await;
    let input = |token: &str| ExecuteTransactionInput {
        transact_statements: statements(&["UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 1"]),
        client_request_token: Some(token.into()),
        ..Default::default()
    };
    for token in ["", &"t".repeat(37)] {
        let error = message(&backend.execute_transaction(input(token)).await.unwrap_err());
        assert!(error.contains("at 'clientRequestToken' failed to satisfy constraint"), "{error}");
    }
    backend.execute_transaction(input(&"t".repeat(36))).await.unwrap();
}

#[tokio::test]
async fn a_token_tells_transactions_apart_by_every_parameter() {
    let backend = backend().await;
    let input = |token: &str, value: &AttributeValue| ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement {
            statement: "UPDATE items SET v = ? WHERE pk = 'a' AND sk = 1".into(),
            parameters: vec![value.clone()],
            ..Default::default()
        }],
        client_request_token: Some(token.into()),
        ..Default::default()
    };
    let b = |bytes: &'static [u8]| AttributeValue::B(bytes.into());
    let map = |value: AttributeValue| AttributeValue::M(item([("x", value)]));
    for (number, (one, other)) in [
        (b(b"one"), b(b"two")), // as long as each other
        (AttributeValue::L(vec![b(b"one")]), AttributeValue::L(vec![b(b"two")])),
        (map(b(b"one")), map(b(b"two"))),
        (AttributeValue::Bs(vec![b"one"[..].into()]), AttributeValue::Bs(vec![b"two"[..].into()])),
        (s("1"), n(1)),
        (s("one"), b(b"one")),
    ]
    .into_iter()
    .enumerate()
    {
        let token = format!("token-{number}");
        backend.execute_transaction(input(&token, &one)).await.unwrap();
        backend.execute_transaction(input(&token, &one)).await.unwrap();
        let error = backend.execute_transaction(input(&token, &other)).await.unwrap_err();
        assert_eq!(error.as_service().unwrap().code, "IdempotentParameterMismatchException", "{one:?} {other:?}");
    }
}

#[tokio::test]
async fn a_failed_insert_costs_its_item_when_its_batch_wrote() {
    let backend = backend().await;
    let blob = "x".repeat(2500);
    let insert = format!("INSERT INTO items VALUE {{'pk': 'a', 'sk': 1, 'blob': '{blob}'}}");
    let output = batch(&backend, &["UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 2", &insert]).await;
    assert_eq!(output.responses[1].error.as_ref().unwrap().code, "DuplicateItem");
    assert_eq!(output.consumed_capacity[0].capacity_units, 4.0, "one unit, and the three of the item");
}

/// A table `texts` (`pk` S, `sk` S) beside `items`, with four items of the partition `a`.
async fn backend_with_texts() -> MemoryBackend {
    let backend = backend().await;
    let definition = |name: &str| AttributeDefinition { name: name.into(), attribute_type: ScalarType::S };
    let input = CreateTableInput {
        table_name: "texts".into(),
        attribute_definitions: vec![definition("pk"), definition("sk")],
        key_schema: KeySchema { partition_key: "pk".into(), sort_key: Some("sk".into()) },
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![],
        billing_mode: BillingMode::PayPerRequest,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: BTreeMap::new(),
        table_class: None,
        deletion_protection_enabled: false,
    };
    backend.create_table_active(input, None).unwrap();
    for (sk, v) in [("w", 1), ("x1", 3), ("x2", 5), ("y", 1)] {
        run(&backend, &format!("INSERT INTO texts VALUE {{'pk': 'a', 'sk': '{sk}', 'v': {v}}}"), vec![]).await.unwrap();
    }
    backend
}

/// The sort keys that a WHERE clause selects from `texts`, or why it is refused.
async fn texts(backend: &MemoryBackend, condition: &str) -> String {
    match run(backend, &format!("SELECT sk FROM texts WHERE {condition}"), vec![]).await {
        Ok(items) => items.iter().filter_map(|item| item["sk"].as_s()).collect::<Vec<_>>().join(" "),
        Err(message) => message,
    }
}

// The clauses of the next four tests were compared with dynoxide-rs 5.0.1, whose answers follow
// captures of DynamoDB: it answers each the same way.

#[tokio::test]
async fn prefixes_and_ranges_of_a_sort_key_overlap_where_they_share_a_key() {
    let backend = backend_with_texts().await;
    for (other, overlaps) in [
        ("begins_with(sk, 'x1')", true),
        ("begins_with(sk, 'y')", false),
        ("sk = 'x1'", true),
        ("sk = 'y'", false),
        ("sk >= 'x1'", true),
        ("sk > 'x1'", true),
        ("sk > 'a'", true),
        ("sk > 'y'", false),
        ("sk < 'x'", false),
        ("sk <= 'x'", true),
        ("sk < 'x1'", true),
        ("sk BETWEEN 'a' AND 'w'", false),
        ("sk BETWEEN 'a' AND 'x1'", true),
        ("sk BETWEEN 'x1' AND 'x2'", true),
    ] {
        for either in [format!("begins_with(sk, 'x') OR {other}"), format!("{other} OR begins_with(sk, 'x')")] {
            let answer = texts(&backend, &format!("pk = 'a' AND ({either})")).await;
            assert_eq!(answer == OVERLAPPING, overlaps, "{either}: {answer}");
        }
    }
    assert_eq!(texts(&backend, "pk = 'a' AND (begins_with(sk, 'x') OR sk = 'y')").await, "x1 x2 y");
}

#[tokio::test]
async fn a_condition_that_reads_no_range_of_keys_overlaps_with_none() {
    let backend = backend_with_texts().await;
    for (condition, expected) in [
        // Whether a key is there, its type and a list it stands in are no ranges of it.
        ("pk = 'a' AND (sk IS NOT MISSING OR v = 5)", "w x1 x2 y"),
        ("pk = 'a' AND (sk IS STRING OR v = 5)", "w x1 x2 y"),
        ("pk = 'a' AND (v IN [sk] OR v = 5)", "x2"),
        // Nor is a path under it, which a key never has.
        ("pk = 'a' AND sk.x IN ['w', 'w']", ""),
        ("pk = 'a' AND begins_with(sk.x, 'x')", ""),
        // Another partition key than the one named: a scan that filters.
        ("pk = 'a' AND pk > 'a'", ""),
        ("sk IN ['x2', 'x2'] OR v = 5", "x2"),
        ("(sk IN ['x2', 'x2'] OR v = 5) AND NOT pk = v", "x2"),
        ("pk = name", ""),
        ("pk = 'a' AND NOT (sk = 'w' OR pk = 'b')", "x1 x2 y"),
        ("pk = 'a' AND NOT (pk = 'a' AND sk < 'x')", "x1 x2 y"),
        ("pk = 'a' AND sk <> v", "w x1 x2 y"),
    ] {
        assert_eq!(texts(&backend, condition).await, expected, "{condition}");
    }
    for condition in [
        "pk = 'a' AND (sk.x BETWEEN 'x2' AND 'x2' OR sk = 'x1')",
        "pk = 'a' AND (v > 1 OR (v > 3 OR sk = 'x1'))",
        "pk = 'a' AND (('a' = pk AND v = 1) OR NOT (pk = 'a'))",
    ] {
        assert_eq!(texts(&backend, condition).await, OVERLAPPING, "{condition}");
    }
}

#[tokio::test]
async fn a_key_is_checked_wherever_the_clause_names_it() {
    let backend = backend_with_texts().await;
    let filter = |name: &str| {
        format!("Filter Expression can only contain non-primary key attributes: Primary key attribute: {name}")
    };
    let schema = "Key attribute's data type should match its data type in table's schema: Key pk";
    for (condition, expected) in [
        ("v = 1 AND pk = 1", schema.to_owned()),
        ("pk = 1 AND v > 3", schema.to_owned()),
        ("sk < v AND pk = 1", schema.to_owned()),
        ("pk = 'a' AND begins_with(sk, name)", filter("sk")),
        ("pk = 'a' AND NOT (pk = 'a' AND v = 5)", filter("pk")),
        ("pk = 'a' AND NOT (v > 5 AND pk = 1)", filter("pk")),
        ("pk = 'a' AND ((sk IS STRING AND NOT contains(sk, 'x')) OR v = 5)", filter("sk")),
    ] {
        assert_eq!(texts(&backend, condition).await, expected, "{condition}");
    }
    let ordered = "SELECT * FROM items WHERE (pk = 'a' OR pk = 'b') AND sk > 0 ORDER BY pk";
    assert_eq!(run(&backend, ordered, vec![]).await.unwrap().len(), 3, "each alternative names a partition");
    let unkeyed = "SELECT * FROM texts WHERE pk = 'a' OR sk.x IN ['w'] ORDER BY sk";
    assert!(refused(&backend, unkeyed).await.contains("at least one non-optional hash key condition"));
}

#[tokio::test]
async fn a_batch_and_a_transaction_check_the_ranges_before_the_key() {
    let backend = backend_with_texts().await;
    for (condition, expected) in [
        ("pk = 'a' AND (sk = 'w' OR v = 3)", OVERLAPPING.to_owned()),
        // Neither a condition on another attribute nor a list of a scan is a range.
        ("sk IN ['w', 'w']", UNKEYED.to_owned()),
        ("pk = 'a' AND v = 1", UNKEYED.to_owned()),
        ("pk = 'a' AND (sk IS STRING OR v = 3)", UNKEYED.to_owned()),
        ("pk = 'a' AND (NOT sk = 'w' OR v > 1)", UNKEYED.to_owned()),
        ("pk = 'a' AND sk.x = 'w'", UNKEYED.to_owned()),
    ] {
        let text = format!("SELECT * FROM texts WHERE {condition}");
        let (code, error, _) = batch_error(&backend, &text).await;
        assert!(code == "ValidationError" && error.ends_with(&expected), "{condition}: {error}");
        let error = message(&transaction(&backend, &[&text]).await);
        assert!(error.ends_with(&expected), "{condition}: {error}");
    }
}

#[tokio::test]
async fn limit_counts_what_a_key_condition_reads() {
    let backend = backend_with_texts().await;
    let first = async |condition: &str| {
        let input = ExecuteStatementInput {
            statement: format!("SELECT sk FROM texts WHERE {condition}"),
            limit: Some(1),
            ..Default::default()
        };
        let output = backend.execute_statement(input).await.unwrap();
        (output.items.first().and_then(|item| item["sk"].as_s().map(str::to_owned)), output.next_token.is_some())
    };
    // The first key with the prefix, not the first of the partition, in either order of the operands.
    assert_eq!(first("pk = 'a' AND begins_with(sk, 'x')").await, (Some("x1".into()), true));
    assert_eq!(first("'a' = pk AND 'x2' = sk").await, (Some("x2".into()), false));
    assert_eq!(first("'a' = pk AND 'x1' <= sk").await, (Some("x1".into()), true));
    // A path under a key gives no range: the partition's first item is read, and filtered.
    assert_eq!(first("pk = 'a' AND sk.x = 'w'").await, (None, true));
    assert_eq!(first("pk = 'a' AND 'w' = sk.x").await, (None, true));
}

#[tokio::test]
async fn a_statement_may_have_8192_characters_on_several_lines() {
    let backend = backend().await;
    let statement = |length: usize| {
        let mut text = "SELECT * FROM items\nWHERE pk = 'a' AND sk = 1".to_owned();
        text.push_str(&" ".repeat(length - text.len()));
        text
    };
    assert_eq!(run(&backend, &statement(8192), vec![]).await.unwrap().len(), 1);
    assert!(refused(&backend, &statement(8193)).await.contains("less than or equal to 8192"));
    // The place of an error counts the lines, and the characters of its own line.
    let error = refused(&backend, "INSERT INTO items VALUE\n{'sk': 1,\n  \"pk\": 'q'}").await;
    assert!(error.contains("3:3:4"), "{error}");
}

#[tokio::test]
async fn an_insert_with_a_key_of_another_type_is_refused() {
    let backend = backend().await;
    let insert = "INSERT INTO items VALUE {'pk': 1, 'sk': 1}";
    let schema = "Key attribute's data type should match its data type in table's schema: Key pk";
    assert_eq!(refused(&backend, insert).await, schema);
    assert_eq!(batch_error(&backend, insert).await.1, schema);
    let error = transaction(&backend, &[insert]).await;
    let reasons = reasons(&error);
    assert_eq!(reasons[0].0, "ValidationError");
    assert!(reasons[0].1.contains("Type mismatch for key pk expected: S actual: N"), "{reasons:?}");
}

#[test]
fn the_effect_of_a_statement_says_whether_it_may_be_sent_again() {
    use super::partiql::{Effect, effect};
    let resendable = |returns_old, delete, removes| Effect::Resendable { returns_old, delete, removes };
    let update = |change: &str| format!("UPDATE items {change} WHERE pk = 'a' AND sk = 1 RETURNING MODIFIED OLD *");
    for (statement, expected) in [
        ("SELECT * FROM items".to_owned(), Effect::Read),
        ("select a surprise from items".to_owned(), Effect::Read),
        ("MERGE INTO items".to_owned(), Effect::Once),
        ("INSERT INTO items VALUE {'pk': 'a'}".to_owned(), resendable(false, false, false)),
        ("DELETE FROM items WHERE pk = 'a' AND sk = 1".to_owned(), resendable(false, true, false)),
        // A second attempt finds nothing left of what the first removed, unless it also sets.
        (update("REMOVE v"), resendable(true, false, true)),
        (update("SET v = 1 REMOVE w"), resendable(true, false, false)),
        (update("SET tags = set_add(tags, <<'x'>>) REMOVE w"), resendable(true, false, false)),
        (update("REMOVE v").replace("MODIFIED", "ALL"), resendable(true, false, false)),
        (update("REMOVE v").replace("RETURNING MODIFIED OLD *", ""), resendable(false, false, false)),
        // Twice adds twice.
        (update("SET v = v + 1"), Effect::Once),
        (update("REMOVE l[0]"), Effect::Once),
        (update("SET v = if_not_exists(v, 0) + 1"), Effect::Once),
        (update("SET l = list_append(if_not_exists(l, []), [1])"), Effect::Once),
        (update("SET v = if_not_exists(w, 0) + 1"), resendable(true, false, false)),
    ] {
        assert_eq!(effect(&statement, &[]), expected, "{statement}");
    }
}

// What DynamoDB answered in eu-north-1 on 2026-12-25 (docs/parity, run 6: the `partiql_rules` facts
// the tests name).

/// `keys` (`pk` S, `sk` S) with the items a1, a2, a3, b1 and b2 of some 700 bytes, as the probe has them.
async fn backend_of_the_probe(billing_mode: BillingMode, capacity: Option<(i64, i64)>) -> MemoryBackend {
    let backend = MemoryBackend::default();
    let definition = |name: &str| AttributeDefinition { name: name.into(), attribute_type: ScalarType::S };
    let input = CreateTableInput {
        table_name: "keys".into(),
        attribute_definitions: vec![definition("pk"), definition("sk")],
        key_schema: KeySchema { partition_key: "pk".into(), sort_key: Some("sk".into()) },
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![],
        billing_mode,
        provisioned_throughput: capacity.map(|(read_capacity_units, write_capacity_units)| ProvisionedThroughput {
            read_capacity_units,
            write_capacity_units,
        }),
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: BTreeMap::new(),
        table_class: None,
        deletion_protection_enabled: false,
    };
    backend.create_table_active(input, None).unwrap();
    for (pk, sk) in [("a", "1"), ("a", "2"), ("a", "3"), ("b", "1"), ("b", "2")] {
        let stored = item([("pk", s(pk)), ("sk", s(sk)), ("n", n(1)), ("z", s(&"z".repeat(700)))]);
        let put = PutItemInput { table_name: "keys".into(), item: stored, ..Default::default() };
        backend.put_item(put).await.unwrap();
    }
    backend
}

/// A page of `SELECT * FROM keys` with the rest of the statement: its keys in order, units and token.
async fn page(
    backend: &MemoryBackend,
    rest: &str,
    limit: Option<u32>,
    next_token: Option<String>,
) -> Result<(String, f64, Option<String>), String> {
    let input = ExecuteStatementInput {
        statement: format!("SELECT * FROM keys {rest}"),
        limit,
        next_token,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    let output = backend.execute_statement(input).await.map_err(|error| message(&error))?;
    let keys = output.items.iter().map(|item| match (&item["pk"], &item["sk"]) {
        (AttributeValue::S(pk), AttributeValue::S(sk)) => format!("{pk}{sk}"),
        _ => unreachable!(),
    });
    Ok((keys.collect::<Vec<_>>().join(" "), output.consumed_capacity.unwrap().capacity_units, output.next_token))
}

/// The keys and units of every page.
async fn pages(backend: &MemoryBackend, rest: &str, limit: Option<u32>) -> Vec<(String, f64)> {
    let (mut found, mut token) = (Vec::new(), None);
    loop {
        let (keys, units, next) = page(backend, rest, limit, token).await.expect(rest);
        found.push((keys, units));
        token = next;
        if token.is_none() {
            return found;
        }
    }
}

#[tokio::test]
async fn a_select_costs_a_read_for_each_key_and_partition_it_names() {
    // units_keys, units_partitions, order_by_partitions.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    for (rest, keys, units) in [
        ("WHERE pk = 'a'", "a1 a2 a3", 0.5),
        ("WHERE pk = 'a' AND sk IN ['1', '2', '3', '9']", "a1 a2 a3", 2.0),
        ("WHERE pk = 'a' AND sk IN ['3', '1']", "a1 a3", 1.0),
        ("WHERE pk IN ['a', 'b', 'none']", "a1 a2 a3 b1 b2", 1.5),
        // By partition key value, not in the order of the statement or of a scan.
        ("WHERE pk IN ['b', 'a']", "a1 a2 a3 b1 b2", 1.0),
        ("WHERE pk = 'b' OR (pk = 'a' AND sk IN ['3', '2'])", "a2 a3 b1 b2", 1.5),
        ("WHERE pk = 'a' AND (sk = '3' OR sk < '2')", "a1 a3", 1.0),
        ("WHERE pk IN ['a', 'b'] ORDER BY pk ASC", "a3 a2 a1 b2 b1", 1.0),
        ("WHERE pk IN ['a', 'b'] ORDER BY pk DESC, sk ASC", "b1 b2 a1 a2 a3", 1.0),
        ("WHERE pk IN ['a', 'b'] AND n = 5", "", 1.0),
    ] {
        assert_eq!(pages(&backend, rest, None).await, [(keys.to_owned(), units)], "{rest}");
    }
}

#[tokio::test]
async fn a_page_costs_the_reads_it_made() {
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let expected =
        |pages: &[(&str, f64)]| pages.iter().map(|(keys, units)| ((*keys).to_owned(), *units)).collect::<Vec<_>>();
    for (rest, limit, read) in [
        // A key that is not there costs its read with the page that comes to it.
        ("WHERE pk = 'a' AND sk IN ['0', '1', '2', '9']", 1, vec![("a1", 1.0), ("a2", 0.5), ("", 0.5)]),
        ("WHERE pk = 'a' AND sk IN ['1', '2']  ORDER BY sk DESC", 1, vec![("a2", 0.5), ("a1", 0.5), ("", 0.5)]),
        // The key a range starts after is read before the range, and after it in descending order.
        ("WHERE pk = 'a' AND (sk > '1' OR sk = '1')", 1, vec![("a1", 0.5), ("a2", 0.5), ("a3", 0.5), ("", 0.5)]),
        (
            "WHERE pk = 'a' AND (sk = '1' OR sk > '1') ORDER BY pk, sk DESC",
            1,
            vec![("a3", 0.5), ("a2", 0.5), ("a1", 1.0), ("", 0.5)],
        ),
        ("WHERE pk IN ['b', 'a']", 2, vec![("a1 a2", 0.5), ("a3 b1", 1.0), ("b2", 0.5)]),
        ("WHERE pk IN ['b', 'a'] ORDER BY pk DESC", 4, vec![("b2 b1 a3 a2", 1.0), ("a1", 0.5)]),
    ] {
        assert_eq!(pages(&backend, rest, Some(limit)).await, expected(&read), "{rest}");
    }
}

#[tokio::test]
async fn a_select_of_a_whole_table_costs_a_read_of_each_partition() {
    // units_scan, units_scan_filter, negated_key_scan: an on-demand table has four partitions, and
    // three with nothing to read cost as much as one with 4 KB. How many a provisioned table has,
    // and what later pages cost, dynoxide-rs captured (its src/actions/partitions.rs).
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    for rest in ["", "WHERE n = 5", "WHERE size(pk) > 0 AND (n = 5 OR NOT sk = '1')"] {
        let read = pages(&backend, rest, None).await;
        assert_eq!((read.len(), read[0].1), (1, 2.0), "{rest}");
    }
    let by_page: Vec<f64> = pages(&backend, "", Some(2)).await.into_iter().map(|(_, units)| units).collect();
    assert_eq!(by_page, [2.0, 0.5, 0.5]);
    for (capacity, units) in [((5, 5), 0.5), ((3000, 1000), 1.0), ((3001, 1000), 1.5)] {
        let backend = backend_of_the_probe(BillingMode::Provisioned, Some(capacity)).await;
        assert_eq!(pages(&backend, "", None).await[0].1, units, "{capacity:?}");
    }
}

#[tokio::test]
async fn a_token_belongs_to_its_statement_and_parameters() {
    // token_same_statement, token_other_limit, token_other_statement.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let (keys, _, token) = page(&backend, "WHERE pk = 'a'", Some(1), None).await.unwrap();
    assert_eq!(keys, "a1");
    let (keys, _, next) = page(&backend, "WHERE pk = 'a'", None, token.clone()).await.unwrap();
    assert_eq!((keys.as_str(), next), ("a2 a3", None));
    // Another Limit is fine. One that a later page ends with leaves a token, as no first page does.
    let (keys, _, next) = page(&backend, "WHERE pk = 'a'", Some(2), token.clone()).await.unwrap();
    assert_eq!((keys.as_str(), next.is_some()), ("a2 a3", true));
    let mismatch = "NextToken does not match request".to_owned();
    for other in ["WHERE pk = 'b'", "WHERE  pk = 'a'", "WHERE pk = 'a' AND n = 1"] {
        assert_eq!(page(&backend, other, None, token.clone()).await, Err(mismatch.clone()), "{other}");
    }
    for unknown in ["", "key", "key00", "nonsense"] {
        let answer = page(&backend, "WHERE pk = 'a'", None, Some(unknown.into())).await;
        assert!(answer.unwrap_err().contains("NextToken"), "{unknown}");
    }

    // The parameters are part of the request too, a set in any order.
    let select = async |parameters: [AttributeValue; 2], next_token: Option<String>| {
        let input = ExecuteStatementInput {
            statement: "SELECT * FROM keys WHERE pk = ? AND tags <> ?".into(),
            parameters: parameters.into(),
            limit: Some(1),
            next_token,
            ..Default::default()
        };
        backend.execute_statement(input).await.map_err(|error| message(&error))
    };
    let set = |members: [&str; 2]| AttributeValue::Ss(members.map(str::to_owned).into());
    let bytes = |byte: u8| AttributeValue::B(vec![byte]);
    let token = select([s("a"), set(["x", "y"])], None).await.unwrap().next_token;
    assert!(token.is_some());
    assert_eq!(select([s("a"), set(["y", "x"])], token.clone()).await.unwrap().items[0]["sk"], s("2"));
    assert_eq!(select([s("a"), set(["x", "z"])], token.clone()).await, Err(mismatch.clone()));
    assert_eq!(select([s("b"), set(["x", "y"])], token).await, Err(mismatch.clone()));
    let token = select([s("a"), bytes(1)], None).await.unwrap().next_token;
    assert_eq!(select([s("a"), bytes(2)], token).await, Err(mismatch));
}

#[tokio::test]
async fn partition_key_values_of_several_types_are_sorted() {
    // Two conditions on the sort key leave the types unchecked, and a sort panics when it is given an
    // order that contradicts itself (a text equal to every number).
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    for seed in 0..100 {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut values: Vec<AttributeValue> =
            (0..25).flat_map(|index| [n(index), s(&format!("k{index}"))]).chain([s("a")]).skip(1).collect();
        rng.shuffle(&mut values);
        let either = vec!["pk = ?"; values.len()].join(" OR ");
        let within = vec!["?"; values.len()].join(", ");
        for named in [format!("({either})"), format!("pk IN [{within}]")] {
            let statement = format!("SELECT sk FROM keys WHERE {named} AND sk > '1' AND sk < '3'");
            assert_eq!(run(&backend, &statement, values.clone()).await.unwrap(), [item([("sk", s("2"))])]);
        }
    }
}

#[tokio::test]
async fn a_select_names_at_most_50_partitions() {
    // in_51_partitions.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let values = |count: usize| (0..count).map(|index| format!("'k{index}'")).collect::<Vec<_>>().join(", ");
    assert_eq!(pages(&backend, &format!("WHERE pk IN [{}]", values(50)), None).await, [(String::new(), 25.0)]);
    let refusal = Err("Too many decomposed read operations for a given query.".to_owned());
    assert_eq!(page(&backend, &format!("WHERE pk IN [{}]", values(51)), None, None).await, refusal);
    // Values of another attribute may be more.
    page(&backend, &format!("WHERE pk = 'a' AND z IN [{}]", values(51)), None, None).await.unwrap();
}

#[tokio::test]
async fn an_empty_key_in_a_where_clause_is_refused() {
    // empty_key_update, empty_key_delete, empty_key_select, empty_key_batch, empty_key_transaction.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let refusal = "One or more key attribute values are not valid: The AttributeValue for a key attribute cannot contain an empty string value.";
    for statement in [
        "UPDATE keys SET n = 2 WHERE pk = 'a' AND sk = ''",
        "DELETE FROM keys WHERE pk = 'a' AND sk = ''",
        "DELETE FROM keys WHERE pk = '' AND sk = '1'",
        "SELECT * FROM keys WHERE pk = 'a' AND sk = ''",
        "SELECT * FROM keys WHERE pk IN ['a', '']",
    ] {
        assert_eq!(refused(&backend, statement).await, refusal, "{statement}");
    }
    let delete = "DELETE FROM keys WHERE pk = 'a' AND sk = ''";
    let (code, message, _) = batch_error(&backend, delete).await;
    assert_eq!((code.as_str(), message.as_str()), ("ValidationError", refusal));
    let in_transaction = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: sk";
    for statement in [delete, "SELECT * FROM keys WHERE pk = 'a' AND sk = ''"] {
        let error = transaction(&backend, &[statement]).await;
        assert_eq!(reasons(&error), [("ValidationError", in_transaction)], "{statement}");
    }
}

#[tokio::test]
async fn an_insert_takes_a_literal_item_that_names_each_attribute_once() {
    // insert_value_parameter, insert_key_twice, insert_key_twice_stored.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let whole = AttributeValue::M(item([("pk", s("i")), ("sk", s("1"))]));
    assert_eq!(
        run(&backend, "INSERT INTO keys VALUE ?", vec![whole]).await.unwrap_err(),
        "Unsupported format in item expression. Please use struct format {...} to express item values for insert statement. at 1:24:1"
    );
    assert_eq!(
        refused(&backend, "INSERT INTO keys VALUE {'pk': 'i2', 'sk': '1', 'n': 1, 'n': 2}").await,
        "Duplicate keys in tuple. Key: n under root at 1:56:3"
    );
    assert_eq!(
        refused(&backend, "INSERT INTO keys VALUE {'pk': 'i2', 'sk': '1', 'm': {'n': 1, 'n': 2}}").await,
        "Duplicate keys in tuple. Key: n under root at 1:62:3"
    );
    assert_eq!(page(&backend, "WHERE pk = 'i2'", None, None).await.unwrap().0, "");
    run(&backend, "INSERT INTO keys VALUE {'pk': 'i2', 'sk': '1', 'm': {'n': 1}, 'n': 2}", vec![]).await.unwrap();
}

#[tokio::test]
async fn a_list_or_map_that_set_gives_holds_no_parameter() {
    // set_list_of_parameters, set_map_of_parameters.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    for (value, path, column) in [
        ("[?]", "root[0]", 22),
        ("[1, ?]", "root[1]", 25),
        ("[[1], [2, ?]]", "root[1][1]", 31),
        ("{'x': ?}", "root.x", 27),
        ("{'x': [{'y': ?}]}", "root.x[0].y", 34),
    ] {
        let statement = format!("UPDATE keys SET l = {value} WHERE pk = 'a' AND sk = '1'");
        assert_eq!(
            run(&backend, &statement, vec![n(1)]).await.unwrap_err(),
            format!("Unsupported data type: Parameter under key {path} at 1:{column}:1"),
            "{value}"
        );
    }
    // Lists elsewhere were not asked: they take parameters here, and so do an INSERT's.
    for (statement, parameters) in [
        ("UPDATE keys SET l = ? WHERE pk = 'a' AND sk = '1'", vec![AttributeValue::L(vec![n(1)])]),
        ("UPDATE keys SET l = list_append(l, [?]) WHERE pk = 'a' AND sk = '1'", vec![n(2)]),
        ("UPDATE keys SET m = {'x': [1]}, o = ? WHERE pk = 'a' AND sk = '1' AND l = [?, 2]", vec![n(3), n(1)]),
        ("INSERT INTO keys VALUE {'pk': 'l', 'sk': '1', 'l': [?]}", vec![n(4)]),
    ] {
        run(&backend, statement, parameters).await.expect(statement);
    }
}

#[tokio::test]
async fn a_reserved_word_is_no_attribute_without_quotes() {
    // reserved_*_selected, reserved_*_compared, reserved_*_set.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let date = "Expected date string followed by the keyword DATE, found SYMBOL";
    for (word, selected, compared) in [
        ("size", "Unexpected keyword", "Unexpected keyword"),
        ("value", "Expected data manipulation", "Unexpected keyword"),
        ("group", "Unexpected keyword", "Unexpected keyword"),
        ("date", date, date),
        ("Count", "Unexpected keyword", "Unexpected keyword"),
    ] {
        let simple = "Expected identifier for simple path";
        let key = "pk = 'a' AND sk = '1'";
        for (statement, why) in [
            (format!("SELECT {word} FROM keys WHERE pk = 'a'"), selected),
            (format!("SELECT * FROM keys WHERE pk = 'a' AND {word} = 1"), compared),
            (format!("SELECT * FROM keys WHERE pk = 'a' AND contains({word}, 1)"), compared),
            (format!("UPDATE keys SET {word} = 1 WHERE {key}"), simple),
            (format!("UPDATE keys SET n = 1, {word} = 1 WHERE {key}"), simple),
            (format!("UPDATE keys REMOVE {word} WHERE {key}"), simple),
            (format!("UPDATE keys SET n = {word} + 1 WHERE {key}"), compared),
        ] {
            assert_eq!(refused(&backend, &statement).await, format!("{NOT_WELL_FORMED}{why}"), "{statement}");
        }
        run(&backend, &format!("UPDATE keys SET \"{word}\" = 7 WHERE {key}"), vec![]).await.unwrap();
        let read = format!("SELECT \"{word}\" FROM keys WHERE pk = 'a' AND \"{word}\" = 7");
        assert_eq!(run(&backend, &read, vec![]).await.unwrap(), [item([(word, n(7))])]);
    }
    assert_eq!(page(&backend, "WHERE pk = 'a' AND size(sk) = 1", None, None).await.unwrap().0, "a1 a2 a3");
}

#[tokio::test]
async fn a_key_is_no_filter_beside_an_alternative_without_one() {
    // negated_key_in_one, negated_key_in_two, key_as_bound.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let refusal = "Filter Expression can only contain non-primary key attributes: Primary key attribute: sk";
    for condition in [
        "pk = 'a' AND (n = 5 OR NOT sk = '1')",
        "pk IN ['a'] AND (n = 5 OR NOT sk = '1')",
        "pk IN ['a', 'b'] AND (n = 5 OR NOT sk = '1')",
        "pk = 'a' AND (z BETWEEN sk AND 'zz' OR n = 5)",
        "pk = 'a' AND (n = 5 OR z BETWEEN 'a' AND sk)",
    ] {
        let statement = format!("SELECT * FROM keys WHERE {condition}");
        assert_eq!(refused(&backend, &statement).await, refusal, "{condition}");
    }
    let (keys, ..) = page(&backend, "WHERE size(pk) > 0 AND (n = 5 OR NOT sk = '1')", None, None).await.unwrap();
    assert_eq!(keys, "b2 a2 a3");
}

#[tokio::test]
async fn an_in_without_values_is_refused() {
    // in_none.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    let refusal = "IN operator must have a left hand argument of type Variable Reference and right hand argument of type Seq with at least one member";
    for condition in ["pk = 'a' AND n IN []", "pk IN ()", "pk = 'a' AND n NOT IN []"] {
        assert_eq!(refused(&backend, &format!("SELECT * FROM keys WHERE {condition}")).await, refusal, "{condition}");
    }
}

#[tokio::test]
async fn the_operands_of_a_delete_are_checked_before_what_it_returns() {
    // delete_two_mistakes.
    let backend = backend_of_the_probe(BillingMode::PayPerRequest, None).await;
    assert_eq!(
        refused(&backend, "DELETE FROM keys WHERE pk = 'a' AND sk = '1' AND begins_with(n, 1) RETURNING ALL NEW *")
            .await,
        "Incorrect operand type for operator or function; operator or function: begins_with, operand type: N"
    );
    assert_eq!(
        refused(&backend, "DELETE FROM keys WHERE pk = 'a' AND sk = '1' RETURNING ALL NEW *").await,
        "Invalid returning clause: RETURNING ALL NEW *. Only RETURNING ALL OLD * is allowed in DELETE statements."
    );
}
