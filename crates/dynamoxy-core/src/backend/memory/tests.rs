//! Behaviour of the in-memory backend. Each test documents a DynamoDB rule the backend models.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::time::Duration;

use super::{Fault, FaultKind, MemoryBackend};
use crate::backend::Backend;
use crate::error::{Error, ErrorKind};
use crate::expr::{Names, Values};
use crate::types::*;
use crate::value::{AttributeValue, Item, item};

fn s(value: &str) -> AttributeValue {
    AttributeValue::s(value)
}

fn n(value: i64) -> AttributeValue {
    AttributeValue::n(value)
}

fn values(pairs: &[(&str, AttributeValue)]) -> Values {
    pairs.iter().map(|(key, value)| ((*key).to_owned(), value.clone())).collect()
}

fn names(pairs: &[(&str, &str)]) -> Names {
    pairs.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

fn definition(name: &str, kind: ScalarType) -> AttributeDefinition {
    AttributeDefinition { name: name.into(), attribute_type: kind }
}

fn keys(partition: &str, sort: Option<&str>) -> KeySchema {
    KeySchema { partition_key: partition.into(), sort_key: sort.map(str::to_owned) }
}

fn table_input(name: &str) -> CreateTableInput {
    CreateTableInput {
        table_name: name.into(),
        attribute_definitions: vec![
            definition("pk", ScalarType::S),
            definition("sk", ScalarType::N),
            definition("status", ScalarType::S),
            definition("rank", ScalarType::N),
        ],
        key_schema: keys("pk", Some("sk")),
        local_secondary_indexes: vec![LocalSecondaryIndex {
            index_name: "by_rank".into(),
            key_schema: keys("pk", Some("rank")),
            projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: vec![] },
        }],
        global_secondary_indexes: vec![GlobalSecondaryIndex {
            index_name: "by_status".into(),
            key_schema: keys("status", Some("sk")),
            projection: Projection {
                projection_type: ProjectionType::Include,
                non_key_attributes: vec!["name".into()],
            },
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
    }
}

async fn backend_with_table() -> MemoryBackend {
    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    wait_until_active(&backend, "items").await;
    backend
}

/// Creates a table that takes reads and writes at once.
fn create_active(backend: &MemoryBackend, input: CreateTableInput) {
    backend.create_table_active(input, None).unwrap();
}

/// Polls `DescribeTable` until the table and its global indexes are active, like a waiter: a
/// table or index being created is `CREATING` in the first describe after it.
async fn wait_until_active(backend: &MemoryBackend, table: &str) -> TableDescription {
    for _ in 0..10 {
        let description = backend.describe_table(table).await.unwrap();
        let indexes_ready =
            description.global_secondary_indexes.iter().all(|index| index.index_status == Some(IndexStatus::Active));
        if description.table_status == TableStatus::Active && indexes_ready {
            return description;
        }
    }
    panic!("{table} did not become ACTIVE");
}

async fn put(backend: &MemoryBackend, item: Item) {
    backend.put_item(PutItemInput { table_name: "items".into(), item, ..Default::default() }).await.unwrap();
}

fn code(error: &Error) -> &str {
    error.as_service().map_or("", |service| service.code.as_str())
}

fn message(error: &Error) -> String {
    error.as_service().map_or_else(|| error.to_string(), |service| service.message.clone())
}

#[tokio::test]
async fn tables_are_created_described_listed_and_deleted() {
    let backend = MemoryBackend::default();
    let created = backend.create_table(table_input("items")).await.unwrap();
    assert_eq!(created.table_status, TableStatus::Creating, "CreateTable reports CREATING, like DynamoDB");
    assert_eq!(backend.describe_table("items").await.unwrap().table_status, TableStatus::Creating, "a first poll");
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!(described.table_status, TableStatus::Active);
    assert_eq!(described.global_secondary_indexes[0].index_status, Some(IndexStatus::Active));
    assert!(described.table_arn.unwrap().ends_with(":table/items"));
    let error = backend.create_table(table_input("items")).await.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ResourceInUse));
    backend.create_table(table_input("other")).await.unwrap();
    let page = backend.list_tables(ListTablesInput { limit: Some(1), ..Default::default() }).await.unwrap();
    assert_eq!(page.table_names, ["items"]);
    assert_eq!(page.last_evaluated_table_name.as_deref(), Some("items"));
    let deleted = backend.delete_table("items").await.unwrap();
    assert_eq!(deleted.table_status, TableStatus::Deleting);
    let error = backend.describe_table("items").await.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ResourceNotFound));
    assert!(message(&error).contains("Table: items not found"));
}

#[tokio::test]
async fn create_table_validates_like_dynamodb() {
    let backend = MemoryBackend::default();
    let mut input = table_input("ok-name");
    input.attribute_definitions.push(definition("unused", ScalarType::S));
    let error = backend.create_table(input).await.unwrap_err();
    assert!(message(&error).contains("Some AttributeDefinitions are not used"), "{error}");

    let mut input = table_input("ok-name");
    input.billing_mode = BillingMode::Provisioned;
    let error = backend.create_table(input).await.unwrap_err();
    assert!(message(&error).contains("ReadCapacityUnits and WriteCapacityUnits must both be specified"));

    let error = backend.create_table(table_input("x")).await.unwrap_err();
    assert!(message(&error).contains("Member must have length greater than or equal to 3"));

    let mut input = table_input("ok-name");
    input.key_schema.sort_key = None;
    input.attribute_definitions.retain(|definition| definition.name != "sk");
    input.global_secondary_indexes.clear();
    let error = backend.create_table(input).await.unwrap_err();
    assert!(message(&error).contains("does not have a range key"), "{error}");

    let mut input = table_input("protected");
    input.deletion_protection_enabled = true;
    backend.create_table(input).await.unwrap();
    let error = backend.delete_table("protected").await.unwrap_err();
    assert!(message(&error).contains("protected against deletion"));
}

#[tokio::test]
async fn keys_are_validated() {
    let backend = backend_with_table().await;
    let put_error = |item: Item| {
        let backend = backend.clone();
        async move {
            backend.put_item(PutItemInput { table_name: "items".into(), item, ..Default::default() }).await.unwrap_err()
        }
    };
    let error = put_error(item([("pk", s("a"))])).await;
    assert!(message(&error).contains("Missing the key sk in the item"));
    let error = put_error(item([("pk", n(1)), ("sk", n(1))])).await;
    assert!(message(&error).contains("Type mismatch for key pk expected: S actual: N"));
    let error = put_error(item([("pk", s("")), ("sk", n(1))])).await;
    assert!(message(&error).contains("cannot contain an empty string value"));
    let error = put_error(item([("pk", s("a")), ("sk", n(1)), ("status", n(5))])).await;
    assert!(message(&error).contains("Type mismatch for Index Key status"), "{error}");
    let error = put_error(item([("pk", s("a")), ("sk", n(1)), ("tags", AttributeValue::Ss(vec![]))])).await;
    assert!(message(&error).contains("may not be empty"));
    let error = backend
        .get_item(GetItemInput { table_name: "items".into(), key: item([("pk", s("a"))]), ..Default::default() })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "The provided key element does not match the schema");
    let error = backend
        .get_item(GetItemInput { table_name: "missing".into(), key: item([("pk", s("a"))]), ..Default::default() })
        .await
        .unwrap_err();
    assert_eq!(code(&error), "ResourceNotFoundException");
}

#[tokio::test]
async fn conditional_writes_and_return_values() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("count", n(1))])).await;
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1))]),
            condition_expression: Some("attribute_not_exists(pk)".into()),
            return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
            ..Default::default()
        })
        .await
        .unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.kind, ErrorKind::ConditionalCheckFailed);
    assert_eq!(service.operation, "PutItem");
    assert_eq!(service.item.as_ref().unwrap()["count"], n(1), "ALL_OLD returns the item that failed the condition");

    let output = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1)), ("count", n(2))]),
            return_values: ReturnValues::AllOld,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(output.attributes.unwrap()["count"], n(1));

    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1))]),
            return_values: ReturnValues::AllNew,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(message(&error).contains("ReturnValues can only be ALL_OLD or NONE"));

    let deleted = backend
        .delete_item(DeleteItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            condition_expression: Some("#c = :two".into()),
            expression_attribute_names: names(&[("#c", "count")]),
            expression_attribute_values: values(&[(":two", n(2))]),
            return_values: ReturnValues::AllOld,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(deleted.attributes.unwrap()["count"], n(2));
}

#[tokio::test]
async fn updates_upsert_and_return_updated_attributes() {
    let backend = backend_with_table().await;
    let key = item([("pk", s("u")), ("sk", n(1))]);
    let update = |expression: &str, return_values: ReturnValues, vals: Values| UpdateItemInput {
        table_name: "items".into(),
        key: key.clone(),
        update_expression: Some(expression.into()),
        expression_attribute_values: vals,
        return_values,
        ..Default::default()
    };
    let output = backend
        .update_item(update(
            "SET visits = :one, tags = :tags",
            ReturnValues::AllNew,
            values(&[(":one", n(1)), (":tags", AttributeValue::Ss(vec!["x".into()]))]),
        ))
        .await
        .unwrap();
    let new = output.attributes.unwrap();
    assert_eq!(new["pk"], s("u"), "an update of a missing item creates it");
    assert_eq!(new["visits"], n(1));
    let output = backend
        .update_item(update("ADD visits :one", ReturnValues::UpdatedOld, values(&[(":one", n(1))])))
        .await
        .unwrap();
    assert_eq!(output.attributes.unwrap(), item([("visits", n(1))]));
    let output = backend
        .update_item(update("ADD visits :one", ReturnValues::UpdatedNew, values(&[(":one", n(1))])))
        .await
        .unwrap();
    assert_eq!(output.attributes.unwrap(), item([("visits", n(3))]));
    let error = backend
        .update_item(update("SET profile.city = :one", ReturnValues::None, values(&[(":one", n(1))])))
        .await
        .unwrap_err();
    assert!(message(&error).contains("document path provided in the update expression is invalid"), "{error}");
    let error =
        backend.update_item(update("SET sk = :one", ReturnValues::None, values(&[(":one", n(1))]))).await.unwrap_err();
    assert!(message(&error).contains("Cannot update attribute sk. This attribute is part of the key"));
    let error = backend
        .update_item(UpdateItemInput {
            condition_expression: Some("visits > :ten".into()),
            ..update("REMOVE tags", ReturnValues::None, values(&[(":ten", n(10))]))
        })
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ConditionalCheckFailed));
}

async fn seed_query_data(backend: &MemoryBackend) {
    for sort in 1..=10 {
        let status = if sort % 2 == 0 { "even" } else { "odd" };
        put(
            backend,
            item([
                ("pk", s("p")),
                ("sk", n(sort)),
                ("status", s(status)),
                ("rank", n(100 - sort)),
                ("name", s(&format!("item {sort}"))),
                ("secret", s("not projected")),
            ]),
        )
        .await;
    }
    put(backend, item([("pk", s("q")), ("sk", n(1)), ("name", s("other partition, no index keys"))])).await;
}

fn query(expression: &str, vals: Values) -> QueryInput {
    QueryInput {
        table_name: "items".into(),
        key_condition_expression: Some(expression.into()),
        expression_attribute_values: vals,
        scan_index_forward: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn query_orders_filters_and_pages() {
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let all = backend.query(query("pk = :p", values(&[(":p", s("p"))]))).await.unwrap();
    let sorts: Vec<&AttributeValue> = all.items.iter().map(|item| &item["sk"]).collect();
    assert_eq!(sorts, (1..=10).map(n).collect::<Vec<_>>().iter().collect::<Vec<_>>(), "numeric sort key order");
    assert!(all.last_evaluated_key.is_none());

    let descending = backend
        .query(QueryInput {
            scan_index_forward: false,
            ..query("pk = :p AND sk BETWEEN :lo AND :hi", values(&[(":p", s("p")), (":lo", n(3)), (":hi", n(5))]))
        })
        .await
        .unwrap();
    assert_eq!(descending.items.iter().map(|item| item["sk"].clone()).collect::<Vec<_>>(), [n(5), n(4), n(3)]);

    // Limit counts evaluated items, before the filter; a full page reports LastEvaluatedKey.
    let mut input = QueryInput {
        limit: Some(4),
        filter_expression: Some("#s = :even".into()),
        expression_attribute_names: names(&[("#s", "status")]),
        ..query("pk = :p", values(&[(":p", s("p")), (":even", s("even"))]))
    };
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let page = backend.query(input.clone()).await.unwrap();
        pages += 1;
        assert!(page.scanned_count <= 4);
        seen.extend(page.items.iter().map(|item| item["sk"].clone()));
        match page.last_evaluated_key {
            Some(key) => input.exclusive_start_key = Some(key),
            None => break,
        }
    }
    assert_eq!(seen, [n(2), n(4), n(6), n(8), n(10)]);
    assert_eq!(
        pages, 3,
        "10 items with Limit 4: two full pages and a final one (the last full page may be followed by an empty page)"
    );

    let count = backend
        .query(QueryInput { select: Some(Select::Count), ..query("pk = :p", values(&[(":p", s("p"))])) })
        .await
        .unwrap();
    assert_eq!((count.count, count.items.len()), (10, 0));

    let projected = backend
        .query(QueryInput {
            projection_expression: Some("#n".into()),
            expression_attribute_names: names(&[("#n", "name")]),
            ..query("pk = :p AND sk = :one", values(&[(":p", s("p")), (":one", n(1))]))
        })
        .await
        .unwrap();
    assert_eq!(projected.items, [item([("name", s("item 1"))])]);

    let error = backend
        .query(QueryInput {
            filter_expression: Some("sk > :one".into()),
            ..query("pk = :p", values(&[(":p", s("p")), (":one", n(1))]))
        })
        .await
        .unwrap_err();
    assert!(message(&error).contains("Filter Expression can only contain non-primary key attributes"));
}

#[tokio::test]
async fn global_indexes_are_sparse_projected_and_eventually_consistent_only() {
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let input = QueryInput {
        index_name: Some("by_status".into()),
        expression_attribute_names: names(&[("#s", "status")]),
        ..query("#s = :odd", values(&[(":odd", s("odd"))]))
    };
    let odd = backend.query(input.clone()).await.unwrap();
    assert_eq!(odd.count, 5, "the item without a status is not in the index");
    let first = &odd.items[0];
    assert!(first.contains_key("name"), "INCLUDE projects name");
    assert!(!first.contains_key("secret"), "non-projected attributes are not returned");
    assert!(first.contains_key("pk") && first.contains_key("sk") && first.contains_key("status"));

    let page = backend.query(QueryInput { limit: Some(2), ..input.clone() }).await.unwrap();
    let last = page.last_evaluated_key.unwrap();
    assert_eq!(
        last.keys().cloned().collect::<Vec<_>>(),
        ["pk", "sk", "status"],
        "index pages carry table and index keys"
    );
    let next =
        backend.query(QueryInput { limit: Some(2), exclusive_start_key: Some(last), ..input.clone() }).await.unwrap();
    assert_eq!(next.items[0]["sk"], n(5));

    let error = backend.query(QueryInput { consistent_read: true, ..input.clone() }).await.unwrap_err();
    assert!(message(&error).contains("Consistent reads are not supported on global secondary indexes"));
    let error = backend.query(QueryInput { select: Some(Select::AllAttributes), ..input }).await.unwrap_err();
    assert!(message(&error).contains("Select type ALL_ATTRIBUTES is not supported"));
}

#[tokio::test]
async fn local_indexes_sort_by_their_own_key_and_fetch_from_the_table() {
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let input = QueryInput {
        index_name: Some("by_rank".into()),
        expression_attribute_names: names(&[("#r", "rank")]),
        ..query("pk = :p AND #r < :limit", values(&[(":p", s("p")), (":limit", n(93))]))
    };
    let keys_only = backend.query(input.clone()).await.unwrap();
    assert_eq!(keys_only.items.iter().map(|item| item["rank"].clone()).collect::<Vec<_>>(), [n(90), n(91), n(92)]);
    assert!(!keys_only.items[0].contains_key("name"));
    let full = backend
        .query(QueryInput { select: Some(Select::AllAttributes), consistent_read: true, ..input })
        .await
        .unwrap();
    assert!(full.items[0].contains_key("secret"), "local indexes fetch every attribute from the table");
}

#[tokio::test]
async fn local_index_projections_fetch_what_the_index_does_not_hold() {
    // A projection that names an attribute a local index does not hold reads each item from the
    // table, and the reads of the items are charged to the table; a projection of what the index
    // holds reads the index alone.
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let input = QueryInput {
        index_name: Some("by_rank".into()),
        projection_expression: Some("secret, #r".into()),
        expression_attribute_names: names(&[("#r", "rank")]),
        return_consumed_capacity: ReturnConsumedCapacity::Indexes,
        ..query("pk = :p AND #r < :limit", values(&[(":p", s("p")), (":limit", n(93))]))
    };
    let fetched = backend.query(input.clone()).await.unwrap();
    assert_eq!(fetched.items, [90, 91, 92].map(|rank| item([("secret", s("not projected")), ("rank", n(rank))])));
    let capacity = fetched.consumed_capacity.unwrap();
    assert_eq!(capacity.local_secondary_indexes["by_rank"].read_capacity_units, 0.5, "the index entries");
    assert_eq!(capacity.table.unwrap().read_capacity_units, 1.5, "a read of each item, rounded up on its own");
    assert_eq!(capacity.capacity_units, 2.0);

    let held = backend.query(QueryInput { projection_expression: Some("sk, #r".into()), ..input }).await.unwrap();
    assert_eq!(held.items[0], item([("sk", n(10)), ("rank", n(90))]));
    let capacity = held.consumed_capacity.unwrap();
    assert_eq!((capacity.capacity_units, capacity.table.unwrap().read_capacity_units), (0.5, 0.0));

    let scanned = backend
        .scan(ScanInput {
            table_name: "items".into(),
            index_name: Some("by_rank".into()),
            projection_expression: Some("#n".into()),
            expression_attribute_names: names(&[("#n", "name")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(scanned.count, 10, "the item without a rank is not in the index");
    assert!(scanned.items.iter().all(|item| item.contains_key("name")), "scans fetch too: {:?}", scanned.items);
}

#[tokio::test]
async fn index_reads_refuse_or_never_match_attributes_the_index_does_not_hold() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity): a query filter on
    // attributes the index does not hold is refused, for local indexes too and whatever the query
    // returns, naming each place the filter reads one; a projection of a global index naming them
    // is refused in queries and scans. A scan's filter sees what the scan returns: the index
    // entries, where it matches nothing on them, or the items it fetches from the table.
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let local = QueryInput {
        index_name: Some("by_rank".into()),
        filter_expression: Some("secret = :s OR attribute_not_exists(secret)".into()),
        ..query("pk = :p", values(&[(":p", s("p")), (":s", s("not projected"))]))
    };
    for (select, projection) in
        [(None, None), (Some(Select::AllAttributes), None), (Some(Select::Count), None), (None, Some("pk, secret"))]
    {
        let input = QueryInput { select, projection_expression: projection.map(Into::into), ..local.clone() };
        let error = backend.query(input).await.unwrap_err();
        assert_eq!(
            message(&error),
            "One or more parameter values were invalid: Secondary index by_rank does not project one or more filter attributes: [secret, secret]",
            "{select:?} {projection:?}"
        );
    }
    let global = QueryInput {
        index_name: Some("by_status".into()),
        expression_attribute_names: names(&[("#s", "status")]),
        ..query("#s = :odd", values(&[(":odd", s("odd"))]))
    };
    let error = backend
        .query(QueryInput {
            filter_expression: Some("secret = :v AND #n = :v".into()),
            expression_attribute_values: values(&[(":odd", s("odd")), (":v", s("x"))]),
            expression_attribute_names: names(&[("#s", "status"), ("#n", "name")]),
            ..global.clone()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Secondary index by_status does not project one or more filter attributes: [secret]"
    );
    let error = backend
        .query(QueryInput {
            projection_expression: Some("secret, #s, #r".into()),
            expression_attribute_names: names(&[("#s", "status"), ("#r", "rank")]),
            ..global.clone()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Global secondary index by_status does not project [secret, rank]"
    );
    // Top-level names, in the order of the expression; held ones left out (round 2).
    let error = backend
        .query(QueryInput {
            index_name: Some("by_rank".into()),
            filter_expression: Some("size(secret) > :n AND m.x = :n AND sk = :n".into()),
            ..query("pk = :p", values(&[(":p", s("p")), (":n", n(0))]))
        })
        .await
        .unwrap_err();
    assert!(message(&error).ends_with("does not project one or more filter attributes: [secret, m]"), "{error}");
    let scan = |index: &str, filter: Option<&str>, projection: Option<&str>, select: Option<Select>| ScanInput {
        table_name: "items".into(),
        index_name: Some(index.into()),
        filter_expression: filter.map(Into::into),
        projection_expression: projection.map(Into::into),
        select,
        expression_attribute_values: if filter.is_some() {
            values(&[(":s", s("not projected"))])
        } else {
            Values::new()
        },
        ..Default::default()
    };
    let error = backend.scan(scan("by_status", None, Some("secret"), None)).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Global secondary index by_status does not project [secret]"
    );
    for (index, projection, select, matched) in [
        ("by_status", None, None, 0),
        ("by_rank", None, None, 0),
        ("by_rank", None, Some(Select::AllAttributes), 10),
        ("by_rank", Some("pk, secret"), None, 10),
    ] {
        let scanned = backend.scan(scan(index, Some("secret = :s"), projection, select)).await.unwrap();
        assert_eq!((scanned.count, scanned.scanned_count), (matched, 10), "{index} {projection:?} {select:?}");
    }
    let fetched = backend.scan(scan("by_rank", None, Some("pk, secret"), None)).await.unwrap();
    assert!(fetched.items.iter().all(|item| item.contains_key("secret")), "a local index fetches its projection");
}

#[tokio::test]
async fn scans_split_into_segments_and_page() {
    let backend = MemoryBackend::default();
    let mut input = table_input("items");
    input.local_secondary_indexes.clear();
    input.attribute_definitions.retain(|definition| definition.name != "rank");
    create_active(&backend, input);
    for partition in 0..50 {
        put(&backend, item([("pk", s(&format!("p{partition}"))), ("sk", n(0))])).await;
    }
    let mut seen = std::collections::BTreeSet::new();
    for segment in 0..4 {
        let mut input = ScanInput {
            table_name: "items".into(),
            segment: Some(segment),
            total_segments: Some(4),
            limit: Some(7),
            ..Default::default()
        };
        loop {
            let page = backend.scan(input.clone()).await.unwrap();
            for item in page.items {
                assert!(seen.insert(item["pk"].as_s().unwrap().to_owned()), "an item appears in exactly one segment");
            }
            match page.last_evaluated_key {
                Some(key) => input.exclusive_start_key = Some(key),
                None => break,
            }
        }
    }
    assert_eq!(seen.len(), 50);
    let error = backend
        .scan(ScanInput { table_name: "items".into(), segment: Some(4), total_segments: Some(4), ..Default::default() })
        .await
        .unwrap_err();
    assert!(message(&error).contains("must be less than parameter TotalSegments"));
}

#[tokio::test]
async fn pages_stop_after_one_megabyte() {
    let backend = backend_with_table().await;
    let big = "x".repeat(300 * 1024);
    for sort in 0..8 {
        put(&backend, item([("pk", s("big")), ("sk", n(sort)), ("blob", s(&big))])).await;
    }
    let page = backend.query(query("pk = :p", values(&[(":p", s("big"))]))).await.unwrap();
    assert_eq!(page.count, 4, "a page reads at most 1 MB (4 items of 300 KB reach it)");
    assert!(page.last_evaluated_key.is_some());
}

#[tokio::test]
async fn local_index_pages_count_the_items_they_fetch() {
    // A read of a local index that fetches the items from the table stops at 1 MB of the entries
    // (rounded up to 4 KB) and the fetched items (each rounded up to 4 KB), and is charged a read
    // of each fetched item on the table besides the read of the entries on the index.
    let backend = backend_with_table().await;
    let blob = "x".repeat(255 * 1024);
    for sort in 0..10 {
        put(&backend, item([("pk", s("big")), ("sk", n(sort)), ("rank", n(sort)), ("blob", s(&blob))])).await;
    }
    let table = backend.query(query("pk = :p", values(&[(":p", s("big"))]))).await.unwrap();
    assert_eq!(table.count, 5, "4 items of 255 KB stay below 1 MB");
    let input = QueryInput {
        index_name: Some("by_rank".into()),
        select: Some(Select::AllAttributes),
        consistent_read: true,
        return_consumed_capacity: ReturnConsumedCapacity::Indexes,
        ..query("pk = :p", values(&[(":p", s("big"))]))
    };
    let page = backend.query(input.clone()).await.unwrap();
    assert_eq!(page.count, 4, "4 entries (4 KB) and 4 items of 256 KB reach 1 MB");
    assert!(page.items.iter().all(|item| item.contains_key("blob")));
    let capacity = page.consumed_capacity.unwrap();
    assert_eq!(capacity.table.unwrap().read_capacity_units, 4.0 * 64.0, "a read of each item");
    assert_eq!(capacity.local_secondary_indexes["by_rank"].read_capacity_units, 1.0, "the index entries");
    let next = backend.query(QueryInput { exclusive_start_key: page.last_evaluated_key, ..input }).await.unwrap();
    assert_eq!(next.items.first().map(|item| &item["rank"]), Some(&n(4)));

    let projected = backend
        .scan(ScanInput {
            table_name: "items".into(),
            index_name: Some("by_rank".into()),
            projection_expression: Some("#b".into()),
            expression_attribute_names: names(&[("#b", "blob")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(projected.count, 4, "scans and projections that fetch count the items too");
}

#[tokio::test]
async fn item_size_is_limited_to_400_kb() {
    let backend = backend_with_table().await;
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1)), ("blob", s(&"x".repeat(401 * 1024)))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "Item size has exceeded the maximum allowed size");
}

#[tokio::test]
async fn batches_validate_limits_and_duplicates() {
    let backend = backend_with_table().await;
    let writes: Vec<WriteRequest> =
        (0..25).map(|sort| WriteRequest::Put(item([("pk", s("b")), ("sk", n(sort))]))).collect();
    backend
        .batch_write_item(BatchWriteItemInput {
            request_items: BTreeMap::from([("items".into(), writes.clone())]),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut too_many = writes.clone();
    too_many.push(WriteRequest::Put(item([("pk", s("b")), ("sk", n(99))])));
    let error = backend
        .batch_write_item(BatchWriteItemInput {
            request_items: BTreeMap::from([("items".into(), too_many)]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(message(&error).contains("Too many items requested for the BatchWriteItem call"));
    let duplicates = vec![
        WriteRequest::Put(item([("pk", s("b")), ("sk", n(1))])),
        WriteRequest::Delete(item([("pk", s("b")), ("sk", n(1))])),
    ];
    let error = backend
        .batch_write_item(BatchWriteItemInput {
            request_items: BTreeMap::from([("items".into(), duplicates)]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(message(&error).contains("Provided list of item keys contains duplicates"));

    let keys: Vec<Item> = (0..5)
        .map(|sort| item([("pk", s("b")), ("sk", n(sort))]))
        .chain([item([("pk", s("missing")), ("sk", n(0))])])
        .collect();
    let output = backend
        .batch_get_item(BatchGetItemInput {
            request_items: BTreeMap::from([("items".into(), KeysAndAttributes { keys, ..Default::default() })]),
            return_consumed_capacity: ReturnConsumedCapacity::Total,
        })
        .await
        .unwrap();
    assert_eq!(output.responses["items"].len(), 5, "missing keys are simply absent");
    assert_eq!(output.consumed_capacity[0].capacity_units, 3.0, "6 eventually consistent reads of 0.5 units");
}

#[tokio::test]
async fn transactions_are_all_or_nothing_with_reasons() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("acct")), ("sk", n(1)), ("balance", n(10))])).await;
    let target = |condition: Option<&str>, vals: Values| TransactTarget {
        table_name: "items".into(),
        condition_expression: condition.map(str::to_owned),
        expression_attribute_values: vals,
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..Default::default()
    };
    let transfer = |amount: i64| TransactWriteItemsInput {
        transact_items: vec![
            TransactWriteItem::Update {
                target: target(Some("balance >= :amount"), values(&[(":amount", n(amount))])),
                key: item([("pk", s("acct")), ("sk", n(1))]),
                update_expression: "SET balance = balance - :amount".into(),
            },
            TransactWriteItem::Put {
                target: target(None, Values::new()),
                item: item([("pk", s("ledger")), ("sk", n(amount))]),
            },
        ],
        ..Default::default()
    };
    backend.transact_write_items(transfer(7)).await.unwrap();
    let error = backend.transact_write_items(transfer(5)).await.unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.kind, ErrorKind::TransactionCanceled);
    assert_eq!(service.cancellation_reasons[0].code, "ConditionalCheckFailed");
    assert_eq!(service.cancellation_reasons[0].item.as_ref().unwrap()["balance"], n(3));
    assert_eq!(service.cancellation_reasons[1].code, "None");
    assert!(service.message.contains("[ConditionalCheckFailed, None]"));
    let ledger = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("ledger")), ("sk", n(5))]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(ledger.item.is_none(), "nothing of a canceled transaction is written");

    let mut same_item = transfer(1);
    same_item.transact_items[1] = TransactWriteItem::ConditionCheck {
        target: target(Some("attribute_exists(pk)"), Values::new()),
        key: item([("pk", s("acct")), ("sk", n(1))]),
    };
    let error = backend.transact_write_items(same_item).await.unwrap_err();
    assert!(message(&error).contains("cannot include multiple operations on one item"));
}

#[tokio::test]
async fn transaction_tokens_are_idempotent() {
    let backend = backend_with_table().await;
    let input = |value: i64| TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Update {
            target: TransactTarget {
                table_name: "items".into(),
                expression_attribute_values: values(&[(":one", n(value))]),
                ..Default::default()
            },
            key: item([("pk", s("counter")), ("sk", n(0))]),
            update_expression: "ADD hits :one".into(),
        }],
        client_request_token: Some("token-1".into()),
        ..Default::default()
    };
    backend.transact_write_items(input(1)).await.unwrap();
    backend.transact_write_items(input(1)).await.unwrap();
    let item = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("counter")), ("sk", n(0))]),
            ..Default::default()
        })
        .await
        .unwrap()
        .item
        .unwrap();
    assert_eq!(item["hits"], n(1), "a replay with the same token is not applied twice");
    // A replay is billed as a transactional read of the item the first call wrote.
    let capacity = |output: TransactWriteItemsOutput| {
        output
            .consumed_capacity
            .iter()
            .map(|report| (report.capacity_units, report.read_capacity_units))
            .collect::<Vec<_>>()
    };
    let replay = TransactWriteItemsInput { return_consumed_capacity: ReturnConsumedCapacity::Total, ..input(1) };
    assert_eq!(capacity(backend.transact_write_items(replay.clone()).await.unwrap()), [(2.0, 2.0)]);
    assert_eq!(backend.transact_write_items(input(1)).await.unwrap().consumed_capacity, [], "unless not asked for");
    let error = backend.transact_write_items(input(2)).await.unwrap_err();
    assert_eq!(code(&error), "IdempotentParameterMismatchException");
}

#[tokio::test]
async fn the_clock_a_test_sets_is_the_clock_of_every_time_the_backend_reads() {
    let backend = backend_with_table().await;
    assert!(!backend.time_controlled());
    let at = 1_900_000_000.0;
    backend.set_time(Some(at));
    assert!(backend.time_controlled());
    assert_eq!(backend.time(), at, "a set clock stands still");

    // Idempotency tokens last ten minutes of the backend's clock.
    let input = TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Update {
            target: TransactTarget {
                table_name: "items".into(),
                expression_attribute_values: values(&[(":one", n(1))]),
                ..Default::default()
            },
            key: item([("pk", s("counter")), ("sk", n(0))]),
            update_expression: "ADD hits :one".into(),
        }],
        client_request_token: Some("token-1".into()),
        ..Default::default()
    };
    let hits = || async {
        let key = item([("pk", s("counter")), ("sk", n(0))]);
        backend
            .get_item(GetItemInput { table_name: "items".into(), key, ..Default::default() })
            .await
            .unwrap()
            .item
            .unwrap()["hits"]
            .clone()
    };
    backend.transact_write_items(input.clone()).await.unwrap();
    backend.advance_time(599.0);
    backend.transact_write_items(input.clone()).await.unwrap();
    assert_eq!(hits().await, n(1), "a replay within ten minutes");
    backend.advance_time(1.0);
    backend.transact_write_items(input).await.unwrap();
    assert_eq!(hits().await, n(2), "after ten minutes the token is a new transaction");

    // Time to Live: purge_expired() deletes what expired by the backend's clock.
    let ttl = UpdateTimeToLiveInput { table_name: "items".into(), enabled: true, attribute_name: "expires".into() };
    backend.update_time_to_live(ttl).await.unwrap();
    let now = backend.time() as i64;
    put(&backend, item([("pk", s("soon")), ("sk", n(1)), ("expires", n(now + 60))])).await;
    assert_eq!(backend.purge_expired(None), 0);
    backend.advance_time(60.0);
    assert_eq!(backend.purge_expired(None), 1);

    // Creation times; and back to the system clock.
    let description = backend.create_table(table_input("later")).await.unwrap();
    assert_eq!(description.creation_date_time, Some(at + 660.0));
    backend.set_time(None);
    assert!(!backend.time_controlled());
    assert!((backend.time() - super::system_now()).abs() < 5.0);
    // A running clock moved forward keeps running.
    backend.advance_time(3600.0);
    assert!((backend.time() - super::system_now() - 3600.0).abs() < 5.0);
    // clear() and reset() return the next test to the system clock, and forget what a clock in
    // the future stamped: the next test can change Time to Live and restore at once.
    backend.set_time(Some(at));
    backend.update_continuous_backups("items", true, None).await.unwrap();
    backend.clear();
    assert!(!backend.time_controlled());
    // Time to Live was enabled above, at the set clock's time.
    let disable =
        UpdateTimeToLiveInput { table_name: "items".into(), enabled: false, attribute_name: "expires".into() };
    backend.update_time_to_live(disable).await.unwrap();
    let backups = backend.describe_continuous_backups("items").await.unwrap();
    assert!(backups.earliest_restorable_date_time.unwrap() <= super::system_now());
    backend.advance_time(60.0);
    backend.reset();
    assert!(!backend.time_controlled());
}

#[tokio::test]
async fn transaction_tokens_compare_binary_values() {
    let backend = backend_with_table().await;
    let input = |bytes: &[u8]| TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put {
            target: TransactTarget { table_name: "items".into(), ..Default::default() },
            item: item([("pk", s("blob")), ("sk", n(0)), ("data", AttributeValue::b(bytes.to_vec()))]),
        }],
        client_request_token: Some("token-binary".into()),
        ..Default::default()
    };
    backend.transact_write_items(input(b"one")).await.unwrap();
    backend.transact_write_items(input(b"one")).await.unwrap();
    let error = backend.transact_write_items(input(b"two")).await.unwrap_err();
    assert_eq!(code(&error), "IdempotentParameterMismatchException", "same length, other bytes");
}

#[tokio::test]
async fn transact_get_returns_items_in_order() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("v", n(1))])).await;
    let output = backend
        .transact_get_items(TransactGetItemsInput {
            transact_items: vec![
                TransactGet {
                    table_name: "items".into(),
                    key: item([("pk", s("missing")), ("sk", n(1))]),
                    ..Default::default()
                },
                TransactGet {
                    table_name: "items".into(),
                    key: item([("pk", s("a")), ("sk", n(1))]),
                    projection_expression: Some("v".into()),
                    ..Default::default()
                },
            ],
            return_consumed_capacity: ReturnConsumedCapacity::Total,
        })
        .await
        .unwrap();
    assert_eq!(output.responses, [None, Some(item([("v", n(1))]))]);
    assert_eq!(output.consumed_capacity[0].capacity_units, 4.0, "transactional reads cost 2 units each");
}

#[tokio::test]
async fn time_to_live_settings_and_purging() {
    let backend = backend_with_table().await;
    assert_eq!(backend.describe_time_to_live("items").await.unwrap().status, TimeToLiveStatus::Disabled);
    let input = UpdateTimeToLiveInput { table_name: "items".into(), enabled: true, attribute_name: "expires".into() };
    backend.update_time_to_live(input.clone()).await.unwrap();
    let error = backend.update_time_to_live(input).await.unwrap_err();
    assert!(message(&error).contains("TimeToLive is already enabled"));
    let at: i64 = 1_800_000_000;
    let year = 365 * 86_400;
    put(&backend, item([("pk", s("old")), ("sk", n(1)), ("expires", n(at - 4 * year))])).await;
    put(&backend, item([("pk", s("now")), ("sk", n(1)), ("expires", n(at))])).await;
    put(&backend, item([("pk", s("new")), ("sk", n(1)), ("expires", n(at + 1))])).await;
    put(&backend, item([("pk", s("none")), ("sk", n(1))])).await;
    // "To be considered for expiry and deletion, the TTL can't be more than five years in the
    // past": a TTL of 0 or of ten years ago is never deleted.
    put(&backend, item([("pk", s("zero")), ("sk", n(1)), ("expires", n(0))])).await;
    put(&backend, item([("pk", s("ancient")), ("sk", n(1)), ("expires", n(at - 10 * year))])).await;
    assert_eq!(backend.purge_expired(Some(at as f64)), 2, "old and now");
    let left = backend.scan(ScanInput { table_name: "items".into(), ..Default::default() }).await.unwrap();
    let mut keys: Vec<_> = left.items.iter().map(|item| item["pk"].clone()).collect();
    keys.sort_by_key(|key| format!("{key:?}"));
    assert_eq!(keys, [s("ancient"), s("new"), s("none"), s("zero")]);
}

#[tokio::test]
async fn tags_backups_restores_and_point_in_time_recovery() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;
    let arn = backend.describe_table("items").await.unwrap().table_arn.unwrap();
    backend
        .tag_resource(&arn, BTreeMap::from([("team".into(), "core".into()), ("env".into(), "test".into())]))
        .await
        .unwrap();
    backend.untag_resource(&arn, vec!["env".into()]).await.unwrap();
    assert_eq!(
        backend.list_tags_of_resource(&arn, None).await.unwrap().tags,
        BTreeMap::from([("team".into(), "core".into())])
    );

    let details = backend.create_backup("items", "nightly").await.unwrap();
    assert_eq!(details.backup_status, BackupStatus::Available);
    put(&backend, item([("pk", s("after-backup")), ("sk", n(1))])).await;
    let restored = backend
        .restore_table_from_backup(RestoreTableFromBackupInput {
            target_table_name: "items-restored".into(),
            backup_arn: details.backup_arn.clone(),
            overrides: RestoreOverrides::default(),
        })
        .await
        .unwrap();
    assert_eq!(restored.item_count, 1, "the restore has the items of the backup");
    assert_eq!(
        backend
            .list_backups(ListBackupsInput { table_name: Some("items".into()), ..Default::default() })
            .await
            .unwrap()
            .backups
            .len(),
        1
    );
    backend.delete_backup(&details.backup_arn).await.unwrap();
    assert_eq!(code(&backend.describe_backup(&details.backup_arn).await.unwrap_err()), "BackupNotFoundException");

    let pitr = |target: &str| RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: target.into(),
        use_latest_restorable_time: true,
        restore_date_time: None,
        overrides: RestoreOverrides::default(),
    };
    let error = backend.restore_table_to_point_in_time(pitr("items-pitr")).await.unwrap_err();
    assert_eq!(code(&error), "PointInTimeRecoveryUnavailableException");
    let status = backend.update_continuous_backups("items", true, Some(7)).await.unwrap();
    assert_eq!(
        (status.point_in_time_recovery_status, status.recovery_period_in_days),
        (ContinuousBackupsStatus::Enabled, Some(7))
    );
    assert_eq!(backend.restore_table_to_point_in_time(pitr("items-pitr")).await.unwrap().item_count, 2);
}

#[tokio::test]
async fn update_table_adds_and_backfills_global_indexes() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("email", s("a@example.com"))])).await;
    put(&backend, item([("pk", s("b")), ("sk", n(1)), ("email", n(5))])).await;
    let description = backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("email", ScalarType::S)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_email".into(),
                key_schema: keys("email", None),
                projection: Projection::all(),
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(description.table_status, TableStatus::Updating);
    let found = backend
        .query(QueryInput {
            index_name: Some("by_email".into()),
            ..query("email = :e", values(&[(":e", s("a@example.com"))]))
        })
        .await
        .unwrap();
    assert_eq!(found.count, 1, "existing items are backfilled; items with a wrongly typed key are skipped");
    wait_until_active(&backend, "items").await; // waits for the index
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Delete { index_name: "by_email".into() }],
            ..Default::default()
        })
        .await
        .unwrap();
    let description = backend.describe_table("items").await.unwrap();
    assert!(description.attribute_definitions.iter().all(|definition| definition.name != "email"));
}

#[tokio::test]
async fn tables_and_indexes_being_created_refuse_changes_like_dynamodb() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity): a table DynamoDB is
    // still creating refuses UpdateTable and answers UpdateTimeToLive as if it did not exist, and
    // a second index cannot be added while one is being created. Its items cannot be read or
    // written (round 4, 2026-12-23, creating-*). The in-memory backend creates them at once, and
    // they stay CREATING until a DescribeTable sees them, as a caller that waits.
    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    let ttl = UpdateTimeToLiveInput { table_name: "items".into(), enabled: true, attribute_name: "expires".into() };
    let error = backend.update_time_to_live(ttl.clone()).await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        ("ResourceNotFoundException", "Requested resource not found: Table: items not found".into())
    );
    let index = |name: &str, attribute: &str| UpdateTableInput {
        table_name: "items".into(),
        attribute_definitions: vec![definition(attribute, ScalarType::S)],
        global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
            index_name: name.into(),
            key_schema: keys(attribute, None),
            projection: Projection::all(),
            provisioned_throughput: None,
            on_demand_throughput: None,
        })],
        ..Default::default()
    };
    let error = backend.update_table(index("by_email", "email")).await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        (
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Table is being created: items".into()
        )
    );
    // A describe that sees it CREATING does not end it (a caller that looked once and did not
    // wait); the next poll sees it ACTIVE.
    let creating = backend.describe_table("items").await.unwrap();
    assert_eq!(creating.table_status, TableStatus::Creating);
    assert_eq!(creating.global_secondary_indexes[0].index_status, Some(IndexStatus::Creating));
    assert!(!creating.global_secondary_indexes[0].backfilling);
    assert_eq!(backend.update_time_to_live(ttl.clone()).await.unwrap_err().kind(), Some(ErrorKind::ResourceNotFound));
    assert_eq!(backend.describe_table("items").await.unwrap().table_status, TableStatus::Active);
    backend.update_time_to_live(ttl).await.unwrap();

    let updating = backend.update_table(index("by_email", "email")).await.unwrap();
    let status = |description: &TableDescription, name: &str| {
        description
            .global_secondary_indexes
            .iter()
            .find(|index| index.index_name == name)
            .and_then(|index| index.index_status)
    };
    assert_eq!(status(&updating, "by_email"), Some(IndexStatus::Creating));
    let error = backend.update_table(index("by_name", "name")).await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        (
            "LimitExceededException",
            "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table".into()
        )
    );
    // While DynamoDB allocates the index, not even the index itself can be deleted (round 4,
    // del-index-itself-creating); no other index can until it is ACTIVE (del-other-index-creating).
    let delete = |name: &str| UpdateTableInput {
        table_name: "items".into(),
        global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Delete { index_name: name.into() }],
        ..Default::default()
    };
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!(described.table_status, TableStatus::Updating);
    assert_eq!(status(&described, "by_email"), Some(IndexStatus::Creating));
    let error = backend.update_table(delete("by_email")).await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        (
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Index creation is in resource allocation phase. Retry deletion during backfilling phase or when the index is active. Table: items Index: by_email".into()
        )
    );
    assert_eq!(code(&backend.update_table(delete("by_status")).await.unwrap_err()), "LimitExceededException");
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!(described.table_status, TableStatus::Active, "the table is ACTIVE again during the backfill");
    assert_eq!(status(&described, "by_email"), Some(IndexStatus::Creating));
    assert!(described.global_secondary_indexes.iter().any(|index| index.backfilling));
    assert!(backend.update_table(index("by_name", "name")).await.is_err(), "still one index at a time");
    assert_eq!(code(&backend.update_table(delete("by_status")).await.unwrap_err()), "LimitExceededException");
    assert_eq!(status(&backend.describe_table("items").await.unwrap(), "by_email"), Some(IndexStatus::Active));
    backend.update_table(index("by_name", "name")).await.unwrap();
    // The index being created can be deleted while it backfills (del-index-itself-backfilling).
    backend.describe_table("items").await.unwrap();
    backend.describe_table("items").await.unwrap();
    backend.update_table(delete("by_name")).await.unwrap();
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!((described.table_status, status(&described, "by_name")), (TableStatus::Active, None));
    backend.update_table(index("by_name", "name")).await.unwrap();
}

#[tokio::test]
async fn a_table_being_created_takes_no_reads_or_writes() {
    // Measured in eu-north-1 on 2026-12-23, round 4: creating-put, creating-get, creating-query and
    // creating-scan answer as if the table did not exist. A caller that tries its call again
    // without looking at the table gets there too.
    let refused = |error: Error| {
        assert_eq!(
            (code(&error), message(&error)),
            ("ResourceNotFoundException", "Requested resource not found".into())
        );
    };
    let key = item([("pk", s("a")), ("sk", n(1))]);
    let write = PutItemInput { table_name: "items".into(), item: key.clone(), ..Default::default() };
    let read = GetItemInput { table_name: "items".into(), key, ..Default::default() };
    let scan = ScanInput { table_name: "items".into(), ..Default::default() };
    let query = query("pk = :p", values(&[(":p", s("a"))]));

    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    refused(backend.put_item(write.clone()).await.unwrap_err());
    refused(backend.put_item(write.clone()).await.unwrap_err());
    backend.put_item(write.clone()).await.unwrap();

    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    refused(backend.get_item(read.clone()).await.unwrap_err());
    refused(backend.scan(scan.clone()).await.unwrap_err());
    assert_eq!(backend.get_item(read.clone()).await.unwrap().item, None);

    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    assert_eq!(backend.describe_table("items").await.unwrap().table_status, TableStatus::Creating);
    refused(backend.query(query.clone()).await.unwrap_err());
    assert_eq!(backend.describe_table("items").await.unwrap().table_status, TableStatus::Active);
    assert_eq!(backend.query(query).await.unwrap().count, 0);
}

#[tokio::test]
async fn every_statement_of_a_call_gets_the_same_answer_from_a_table_being_created() {
    // The refused call counts once towards the table's becoming active, whatever it holds.
    let statements = |texts: [&str; 4]| -> Vec<ParameterizedStatement> {
        texts.map(|text| ParameterizedStatement { statement: text.into(), ..Default::default() }).into()
    };
    let inserts = || {
        statements([
            "INSERT INTO items VALUE {'pk': 'x', 'sk': 1}",
            "INSERT INTO items VALUE {'pk': 'x', 'sk': 2}",
            "INSERT INTO items VALUE {'pk': 'x', 'sk': 3}",
            "INSERT INTO items VALUE {'pk': 'x', 'sk': 4}",
        ])
    };
    let selects = || {
        statements([
            "SELECT * FROM items WHERE pk = 'x' AND sk = 1",
            "SELECT * FROM items WHERE pk = 'x' AND sk = 2",
            "SELECT * FROM items WHERE pk = 'x' AND sk = 3",
            "SELECT * FROM items WHERE pk = 'x' AND sk = 4",
        ])
    };
    for list in [inserts(), selects()] {
        let backend = MemoryBackend::default();
        backend.create_table(table_input("items")).await.unwrap();
        let batch = BatchExecuteStatementInput { statements: list.clone(), ..Default::default() };
        for _ in 0..2 {
            let responses = backend.batch_execute_statement(batch.clone()).await.unwrap().responses;
            assert_eq!(responses.len(), 4);
            for response in responses {
                assert_eq!(response.error.map(|error| error.code).as_deref(), Some("ResourceNotFound"));
            }
        }
        let responses = backend.batch_execute_statement(batch).await.unwrap().responses;
        assert!(responses.iter().all(|response| response.error.is_none()));

        let backend = MemoryBackend::default();
        backend.create_table(table_input("items")).await.unwrap();
        let transaction = ExecuteTransactionInput { transact_statements: list, ..Default::default() };
        for _ in 0..2 {
            let error = backend.execute_transaction(transaction.clone()).await.unwrap_err();
            let codes: Vec<String> = reasons(&error).into_iter().map(|(code, _)| code).collect();
            assert_eq!(codes, ["ResourceNotFound"; 4]);
        }
        backend.execute_transaction(transaction).await.unwrap();
    }
}

#[tokio::test]
async fn a_table_restored_while_its_source_was_creating_an_index_becomes_active() {
    let backend = backend_with_table().await;
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("email", ScalarType::S)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_email".into(),
                key_schema: keys("email", None),
                projection: Projection::all(),
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            ..Default::default()
        })
        .await
        .unwrap();
    let backup = backend.create_backup("items", "while-creating").await.unwrap();
    backend
        .restore_table_from_backup(RestoreTableFromBackupInput {
            target_table_name: "restored".into(),
            backup_arn: backup.backup_arn,
            overrides: RestoreOverrides::default(),
        })
        .await
        .unwrap();
    let restored = wait_until_active(&backend, "restored").await;
    assert!(restored.global_secondary_indexes.iter().all(|index| index.index_status == Some(IndexStatus::Active)));
}

#[tokio::test]
async fn a_restored_table_becomes_active_with_its_indexes_when_reads_are_tried_until_it_takes_them() {
    let backend = backend_with_table().await;
    let backup = backend.create_backup("items", "backup").await.unwrap();
    let restored = backend
        .restore_table_from_backup(RestoreTableFromBackupInput {
            target_table_name: "restored".into(),
            backup_arn: backup.backup_arn,
            overrides: RestoreOverrides::default(),
        })
        .await
        .unwrap();
    assert!(!restored.global_secondary_indexes.is_empty());
    assert!(restored.global_secondary_indexes.iter().all(|index| index.index_status == Some(IndexStatus::Creating)));
    let scan = ScanInput { table_name: "restored".into(), ..Default::default() };
    for _ in 0..2 {
        assert_eq!(code(&backend.scan(scan.clone()).await.unwrap_err()), "ResourceNotFoundException");
    }
    backend.scan(scan).await.unwrap();
    let active = backend.describe_table("restored").await.unwrap();
    assert_eq!(active.table_status, TableStatus::Active);
    assert!(active.global_secondary_indexes.iter().all(|index| index.index_status == Some(IndexStatus::Active)));
    backend.delete_table("restored").await.unwrap();
}

#[tokio::test]
async fn a_provisioned_table_restored_as_on_demand_has_no_capacity() {
    let backend = MemoryBackend::default();
    let capacity = Some(ProvisionedThroughput { read_capacity_units: 5, write_capacity_units: 5 });
    let mut input = table_input("items");
    input.billing_mode = BillingMode::Provisioned;
    input.provisioned_throughput = capacity;
    input.global_secondary_indexes[0].provisioned_throughput = capacity;
    backend.create_table_active(input, None).unwrap();
    let backup = backend.create_backup("items", "provisioned").await.unwrap();
    let restore = |target: &str, billing_mode| RestoreTableFromBackupInput {
        target_table_name: target.into(),
        backup_arn: backup.backup_arn.clone(),
        overrides: RestoreOverrides { billing_mode, ..RestoreOverrides::default() },
    };
    let of = |description: &TableDescription| {
        let index = description.global_secondary_indexes[0].provisioned_throughput;
        (description.billing_mode, description.provisioned_throughput, index)
    };
    let same = backend.restore_table_from_backup(restore("same", None)).await.unwrap();
    assert_eq!(of(&same), (BillingMode::Provisioned, capacity, capacity));
    let on_demand =
        backend.restore_table_from_backup(restore("on-demand", Some(BillingMode::PayPerRequest))).await.unwrap();
    assert_eq!(of(&on_demand), (BillingMode::PayPerRequest, None, None));
}

#[tokio::test]
async fn an_on_demand_table_restored_as_provisioned_needs_capacity_for_all_of_it() {
    // Measured in eu-north-1 on 2026-12-25 (restore_provisioned in docs/parity).
    let backend = backend_with_table().await;
    let mut plain = table_input("plain");
    plain.global_secondary_indexes.clear();
    plain.attribute_definitions.retain(|definition| definition.name != "status");
    backend.create_table_active(plain, None).unwrap();
    let with_index = backend.create_backup("items", "with-index").await.unwrap().backup_arn;
    let plain = backend.create_backup("plain", "plain").await.unwrap().backup_arn;
    let capacity = Some(ProvisionedThroughput { read_capacity_units: 1, write_capacity_units: 1 });
    let restore = |backup_arn: &str, provisioned_throughput| {
        backend.restore_table_from_backup(RestoreTableFromBackupInput {
            target_table_name: "restored".into(),
            backup_arn: backup_arn.to_owned(),
            overrides: RestoreOverrides {
                billing_mode: Some(BillingMode::Provisioned),
                provisioned_throughput,
                ..RestoreOverrides::default()
            },
        })
    };
    let missing = "Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED";
    assert_eq!(message(&restore(&plain, None).await.unwrap_err()), missing);
    assert_eq!(message(&restore(&with_index, None).await.unwrap_err()), missing);
    let error = restore(&with_index, capacity).await.unwrap_err();
    assert_eq!(message(&error), format!("{missing} for index by_status"));
    let restored = restore(&plain, capacity).await.unwrap();
    assert_eq!((restored.billing_mode, restored.provisioned_throughput), (BillingMode::Provisioned, capacity));

    // With a capacity for the index it is restored, items and entries included.
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("status", s("open"))])).await;
    let with_index = backend.create_backup("items", "with-item").await.unwrap().backup_arn;
    let described = backend.describe_backup(&with_index).await.unwrap();
    assert_eq!(described.billing_mode, Some(BillingMode::PayPerRequest));
    let [index] = described.global_secondary_indexes.as_slice() else { panic!("one global index") };
    assert_eq!((index.index_name.as_str(), index.provisioned_throughput), ("by_status", None));
    let restore = |target: &str, indexes: Vec<GlobalSecondaryIndex>, billing_mode| {
        backend.restore_table_from_backup(RestoreTableFromBackupInput {
            target_table_name: target.to_owned(),
            backup_arn: with_index.clone(),
            overrides: RestoreOverrides {
                billing_mode: Some(billing_mode),
                provisioned_throughput: capacity.filter(|_| billing_mode == BillingMode::Provisioned),
                global_secondary_indexes: Some(indexes),
                ..RestoreOverrides::default()
            },
        })
    };
    let own = Some(ProvisionedThroughput { read_capacity_units: 7, write_capacity_units: 3 });
    let given = GlobalSecondaryIndex { provisioned_throughput: own, ..index.clone() };
    let copy = restore("copy", vec![given.clone()], BillingMode::Provisioned).await.unwrap();
    assert_eq!(copy.provisioned_throughput, capacity);
    assert_eq!(copy.global_secondary_indexes[0].provisioned_throughput, own);
    assert_eq!(copy.global_secondary_indexes[0].item_count, 1);
    let error = restore("bare", vec![index.clone()], BillingMode::Provisioned).await.unwrap_err();
    assert_eq!(message(&error), format!("{missing} for index by_status"));

    // An index that is not named is left out, and one that the source lacks is refused.
    let without = restore("without", vec![], BillingMode::PayPerRequest).await.unwrap();
    assert!(without.global_secondary_indexes.is_empty());
    assert!(!without.attribute_definitions.iter().any(|definition| definition.name == "status"));
    for other in [
        GlobalSecondaryIndex { index_name: "other".into(), ..given.clone() },
        GlobalSecondaryIndex { key_schema: keys("pk", None), ..given.clone() },
        GlobalSecondaryIndex {
            projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: vec![] },
            ..given
        },
    ] {
        let error = restore("other", vec![other], BillingMode::Provisioned).await.unwrap_err();
        assert!(message(&error).starts_with("GlobalSecondaryIndexOverride does not match"), "{error}");
    }
}

#[tokio::test]
async fn global_indexes_have_capacity_on_provisioned_tables_only() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity).
    let backend = backend_with_table().await;
    let capacity = ProvisionedThroughput { read_capacity_units: 1, write_capacity_units: 1 };
    let provisioned = UpdateTableInput {
        table_name: "items".into(),
        billing_mode: Some(BillingMode::Provisioned),
        provisioned_throughput: Some(capacity),
        ..Default::default()
    };
    let error = backend.update_table(provisioned.clone()).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: ProvisionedThroughput must be specified for index: by_status"
    );
    let index_capacity = GlobalSecondaryIndexUpdate::Update {
        index_name: "by_status".into(),
        provisioned_throughput: Some(capacity),
        on_demand_throughput: None,
    };
    backend
        .update_table(UpdateTableInput { global_secondary_index_updates: vec![index_capacity.clone()], ..provisioned })
        .await
        .unwrap();
    wait_until_active(&backend, "items").await;
    let error = backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("email", ScalarType::S)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_email".into(),
                key_schema: keys("email", None),
                projection: Projection::all(),
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: by_email"
    );
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            billing_mode: Some(BillingMode::PayPerRequest),
            ..Default::default()
        })
        .await
        .unwrap();
    let described = backend.describe_table("items").await.unwrap();
    let throughput = described.global_secondary_indexes[0].provisioned_throughput;
    assert!(
        throughput.is_none_or(|capacity| (capacity.read_capacity_units, capacity.write_capacity_units) == (0, 0)),
        "on-demand indexes keep no capacity: {throughput:?}"
    );
    let error = backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            global_secondary_index_updates: vec![index_capacity],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: The only Updates for index: by_status when TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
    );
}

#[tokio::test]
async fn refused_table_updates_change_nothing() {
    // DynamoDB validates the whole request before it applies any of it.
    let backend = backend_with_table().await;
    let stream = || StreamSpecification { enabled: true, view_type: Some(StreamViewType::NewImage) };
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            stream_specification: Some(stream()),
            ..Default::default()
        })
        .await
        .unwrap();
    let before = backend.describe_table("items").await.unwrap();
    let refused = [
        // Provisioned billing, then a stream that is already enabled.
        UpdateTableInput {
            table_name: "items".into(),
            billing_mode: Some(BillingMode::Provisioned),
            provisioned_throughput: Some(ProvisionedThroughput { read_capacity_units: 5, write_capacity_units: 5 }),
            stream_specification: Some(stream()),
            ..Default::default()
        },
        // A new index, then the same stream error.
        UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("email", ScalarType::S)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_email".into(),
                key_schema: keys("email", None),
                projection: Projection::all(),
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            stream_specification: Some(stream()),
            deletion_protection_enabled: Some(true),
            ..Default::default()
        },
        // Provisioned billing without throughput.
        UpdateTableInput {
            table_name: "items".into(),
            billing_mode: Some(BillingMode::Provisioned),
            ..Default::default()
        },
        // Throughput for an index that does not exist.
        UpdateTableInput {
            table_name: "items".into(),
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Update {
                index_name: "missing".into(),
                provisioned_throughput: Some(ProvisionedThroughput { read_capacity_units: 1, write_capacity_units: 1 }),
                on_demand_throughput: None,
            }],
            deletion_protection_enabled: Some(true),
            ..Default::default()
        },
    ];
    for input in refused {
        backend.update_table(input).await.unwrap_err();
        assert_eq!(backend.describe_table("items").await.unwrap(), before);
    }
    // The table was left as it was, so later updates work.
    let description = backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            deletion_protection_enabled: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(description.deletion_protection_enabled);
    assert_eq!(description.billing_mode, BillingMode::PayPerRequest);
}

#[tokio::test]
async fn refused_tag_requests_add_no_tags() {
    let backend = backend_with_table().await;
    let arn = backend.describe_table("items").await.unwrap().table_arn.unwrap();
    let tags = |range: std::ops::Range<usize>| range.map(|index| (format!("k{index}"), "v".to_owned())).collect();
    backend.tag_resource(&arn, tags(0..45)).await.unwrap();
    let error = backend.tag_resource(&arn, tags(40..51)).await.unwrap_err(); // 6 new keys
    assert_eq!(code(&error), "LimitExceededException");
    assert_eq!(backend.list_tags_of_resource(&arn, None).await.unwrap().tags.len(), 45);
    // Tags that replace the values of existing keys count once.
    backend.tag_resource(&arn, tags(40..50)).await.unwrap();
    assert_eq!(backend.list_tags_of_resource(&arn, None).await.unwrap().tags.len(), 50);
}

#[tokio::test]
async fn tags_are_checked_like_dynamodb() {
    // Measured in eu-north-1 on 2026-12-25 (table_settings.tag_* in docs/parity).
    let backend = backend_with_table().await;
    let arn = backend.describe_table("items").await.unwrap().table_arn.unwrap();
    let tag = |key: &str, value: &str| BTreeMap::from([(key.to_owned(), value.to_owned())]);
    let (long_key, long_value) = ("k".repeat(129), "v".repeat(257));
    for (tags, refusal) in [
        (tag("aws:team", "a"), "Tag Key cannot be prefixed with aws:, Key: aws:team".to_owned()),
        (tag("", "a"), "The Tag Key provided is invalid, Key: ".to_owned()),
        (tag("team#1", "a"), "The Tag Key provided is invalid, Key: team#1".to_owned()),
        (tag(&long_key, "a"), format!("The Tag Key provided is invalid, Key: {long_key}")),
        (tag("team", &long_value), format!("The Tag Value provided is invalid, Value: {long_value}")),
        (BTreeMap::new(), "Atleast one Tag needs to be provided as Input.".to_owned()),
    ] {
        assert_eq!(message(&backend.tag_resource(&arn, tags).await.unwrap_err()), refusal);
    }
    assert!(backend.list_tags_of_resource(&arn, None).await.unwrap().tags.is_empty());
    for (key, value) in [("team", ""), (&long_key[1..], &long_value[1..]), ("Équipe a_b.c:d/e=f+g-h@i", "å")] {
        backend.tag_resource(&arn, tag(key, value)).await.unwrap();
    }
    // A table is created with tags of the same rules.
    let created = CreateTableInput { tags: tag("aws:team", "a"), ..table_input("tagged") };
    let error = backend.create_table(created).await.unwrap_err();
    assert_eq!(message(&error), "Tag Key cannot be prefixed with aws:, Key: aws:team");
}

#[tokio::test]
async fn a_condition_check_costs_what_a_write_of_its_item_would() {
    // Measured in eu-north-1 on 2026-12-25 (partiql_rules.units_condition_check in docs/parity): 40 write
    // units of an item of 20 KB, and no read units.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("z", s(&"z".repeat(20_000)))])).await;
    for (partition, units) in [("a", 40.0), ("missing", 2.0)] {
        let check = TransactWriteItem::ConditionCheck {
            target: tx_target(Some("attribute_not_exists(nothing)"), Values::new()),
            key: item([("pk", s(partition)), ("sk", n(1))]),
        };
        let input =
            TransactWriteItemsInput { return_consumed_capacity: ReturnConsumedCapacity::Total, ..tx(vec![check]) };
        let capacity = &backend.transact_write_items(input).await.unwrap().consumed_capacity[0];
        assert_eq!(
            (capacity.capacity_units, capacity.read_capacity_units, capacity.write_capacity_units),
            (units, 0.0, units),
            "{partition}"
        );
    }
}

#[tokio::test]
async fn an_index_entry_made_smaller_costs_what_it_was() {
    // Measured in eu-north-1 on 2026-12-25 (partiql_rules.units_shrunk in docs/parity): a transaction's put of 60
    // units, 40 of the table and 20 of the entry it overwrites. dynoxide-rs captured the same outside of one.
    let backend = MemoryBackend::default();
    let mut input = table_input("items");
    input.global_secondary_indexes[0].projection = Projection::all();
    backend.create_table_active(input, None).unwrap();
    let sized = |size: usize| item([("pk", s("s")), ("sk", n(1)), ("status", s("l")), ("z", s(&"z".repeat(size)))]);
    put(&backend, sized(20_000)).await;
    let shrink = TransactWriteItem::Put { target: tx_target(None, Values::new()), item: sized(0) };
    let input = TransactWriteItemsInput { return_consumed_capacity: ReturnConsumedCapacity::Total, ..tx(vec![shrink]) };
    assert_eq!(backend.transact_write_items(input).await.unwrap().consumed_capacity[0].capacity_units, 60.0);
    put(&backend, sized(20_000)).await;
    let input = PutItemInput {
        table_name: "items".into(),
        item: sized(0),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    assert_eq!(backend.put_item(input).await.unwrap().consumed_capacity.unwrap().capacity_units, 40.0);
}

/// Statements are parsed on the threads of the runtime (2 MiB stacks), for every backend
/// (`partiql::effect`): nesting is bounded, so that a deep recursion cannot kill the process.
#[tokio::test]
async fn deeply_nested_partiql_statements_are_refused() {
    let backend = backend_with_table().await;
    let run = |text: String| {
        let input = ExecuteStatementInput { statement: text, ..Default::default() };
        backend.execute_statement(input)
    };
    let condition =
        |levels: usize| format!("SELECT * FROM items WHERE {}pk = 'a'{}", "(".repeat(levels), ")".repeat(levels));
    run(condition(100)).await.unwrap();
    let value = |levels: usize| {
        format!("INSERT INTO items VALUE {{'pk': 'a', 'sk': 1, 'v': {}1{}}}", "[".repeat(levels), "]".repeat(levels))
    };
    for text in [
        condition(101),
        condition(4000),
        value(4000),
        format!("SELECT * FROM items WHERE {}pk = 'a'", "NOT ".repeat(2000)),
    ] {
        let error = run(text).await.unwrap_err();
        assert_eq!(
            message(&error),
            "Statement wasn't well formed, can't be processed: it nests more than 100 levels deep"
        );
    }
    let deep = format!("UPDATE items SET v = 1 WHERE {}pk = 'a'{}", "(".repeat(4000), ")".repeat(4000));
    assert_eq!(super::partiql::effect(&deep, &[]), super::partiql::Effect::Once, "not known: sent once");

    // DynamoDB's 8,192 characters per statement also bound AND and OR chains, which form nested
    // trees without any parentheses: the longest one runs, and longer statements are refused.
    let chain = |statement: &str, terms: usize| format!("{statement} WHERE pk = 'a'{}", " AND sk = 1".repeat(terms));
    let longest = chain("SELECT * FROM items", 740);
    assert!(longest.len() <= 8192);
    run(longest).await.unwrap();
    let error = run(chain("SELECT * FROM items", 20_000)).await.unwrap_err();
    assert_eq!(
        message(&error),
        "1 validation error detected: Value at 'statement' failed to satisfy constraint: Member must have length less \
         than or equal to 8192"
    );
    let update = chain("UPDATE items SET v = 1", 20_000);
    assert_eq!(
        super::partiql::effect(&update, &[]),
        super::partiql::Effect::Once,
        "sent to DynamoDB, which refuses it"
    );
}

#[tokio::test]
async fn partiql_statements() {
    let backend = backend_with_table().await;
    let statement = |text: &str, parameters: Vec<AttributeValue>| ExecuteStatementInput {
        statement: text.into(),
        parameters,
        ..Default::default()
    };
    backend
        .execute_statement(statement(
            "INSERT INTO \"items\" VALUE {'pk': ?, 'sk': 1, 'name': 'Ada', 'tags': <<'a', 'b'>>}",
            vec![s("p1")],
        ))
        .await
        .unwrap();
    let error = backend
        .execute_statement(statement("INSERT INTO items VALUE {'pk': 'p1', 'sk': 1}", vec![]))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "DuplicateItemException");
    let found = backend
        .execute_statement(statement("SELECT name, tags FROM items WHERE pk = ? AND sk = 1", vec![s("p1")]))
        .await
        .unwrap();
    assert_eq!(found.items, [item([("name", s("Ada")), ("tags", AttributeValue::Ss(vec!["a".into(), "b".into()]))])]);
    let updated = backend
        .execute_statement(statement(
            "UPDATE items SET visits = 1 SET name = ? WHERE pk = 'p1' AND sk = 1 RETURNING ALL NEW *",
            vec![s("Grace")],
        ))
        .await
        .unwrap();
    assert_eq!(updated.items[0]["name"], s("Grace"));
    let error = backend
        .execute_statement(statement("UPDATE items SET visits = 2 WHERE pk = 'nope' AND sk = 1", vec![]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ConditionalCheckFailed), "UPDATE needs an existing item");
    let error =
        backend.execute_statement(statement("UPDATE items SET visits = 2 WHERE pk = 'p1'", vec![])).await.unwrap_err();
    assert!(message(&error).contains("mandatory equality on all key attributes"));
    let scanned = backend
        .execute_statement(statement("SELECT * FROM items WHERE visits >= 1 AND tags IS NOT MISSING", vec![]))
        .await
        .unwrap();
    assert_eq!(scanned.items.len(), 1);
    backend.execute_statement(statement("DELETE FROM items WHERE pk = 'p1' AND sk = 1", vec![])).await.unwrap();
    assert!(backend.execute_statement(statement("SELECT * FROM items", vec![])).await.unwrap().items.is_empty());

    let batch = backend
        .batch_execute_statement(BatchExecuteStatementInput {
            statements: vec![
                ParameterizedStatement {
                    statement: "INSERT INTO items VALUE {'pk': 'x', 'sk': 1}".into(),
                    ..Default::default()
                },
                ParameterizedStatement {
                    statement: "INSERT INTO items VALUE {'pk': 'x', 'sk': 1}".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap_err();
    // DynamoDB refuses a batch that names one item twice before running any statement.
    assert_eq!(message(&batch), "Provided list of item keys contains duplicates");
    put(&backend, item([("pk", s("x")), ("sk", n(1))])).await;

    let error = backend
        .execute_transaction(ExecuteTransactionInput {
            transact_statements: vec![
                ParameterizedStatement {
                    statement: "INSERT INTO items VALUE {'pk': 'y', 'sk': 1}".into(),
                    ..Default::default()
                },
                ParameterizedStatement {
                    statement: "INSERT INTO items VALUE {'pk': 'x', 'sk': 1}".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap_err();
    let reasons: Vec<&str> =
        error.as_service().unwrap().cancellation_reasons.iter().map(|reason| reason.code.as_str()).collect();
    assert_eq!(reasons, ["None", "DuplicateItem"]);
}

#[tokio::test]
async fn partiql_transactions_refuse_two_statements_on_one_item() {
    // Like TransactWriteItems and TransactGetItems, DynamoDB refuses a transaction that names an
    // item twice (whatever the key's order, number form or parameters) before it runs any of it.
    let backend = backend_with_table().await;
    create_active(&backend, table_input("other"));
    put(&backend, item([("pk", s("x")), ("sk", n(1)), ("a", n(0)), ("b", n(0))])).await;
    let transaction = |statements: &[(&str, Vec<AttributeValue>)]| ExecuteTransactionInput {
        transact_statements: statements
            .iter()
            .map(|(statement, parameters)| ParameterizedStatement {
                statement: (*statement).into(),
                parameters: parameters.clone(),
                ..Default::default()
            })
            .collect(),
        client_request_token: Some("token-1".into()),
        ..Default::default()
    };
    let set_a = ("UPDATE items SET a = 1 WHERE pk = 'x' AND sk = 1", vec![]);
    for statements in [
        vec![set_a.clone(), ("UPDATE items SET b = 2 WHERE pk = 'x' AND sk = 1", vec![])],
        vec![
            ("INSERT INTO items VALUE {'pk': 'y', 'sk': 1}", vec![]),
            ("DELETE FROM items WHERE pk = 'y' AND sk = 1", vec![]),
        ],
        vec![set_a.clone(), ("DELETE FROM items WHERE sk = 1.0 AND pk = ?", vec![s("x")])],
        vec![
            ("SELECT * FROM items WHERE pk = 'x' AND sk = 1", vec![]),
            ("SELECT a FROM items WHERE pk = ? AND sk = ?", vec![s("x"), n(1)]),
        ],
    ] {
        let error = backend.execute_transaction(transaction(&statements)).await.unwrap_err();
        assert_eq!(code(&error), "ValidationException", "{statements:?}");
        assert_eq!(message(&error), "Transaction request cannot include multiple operations on one item");
    }
    let key = |pk: &str, sk: i64| GetItemInput {
        table_name: "items".into(),
        key: item([("pk", s(pk)), ("sk", n(sk))]),
        ..Default::default()
    };
    let stored = backend.get_item(key("x", 1)).await.unwrap().item;
    assert_eq!(stored, Some(item([("pk", s("x")), ("sk", n(1)), ("a", n(0)), ("b", n(0))])), "nothing is written");
    assert!(backend.get_item(key("y", 1)).await.unwrap().item.is_none());

    // Other items of the partition, and the key in another table, are other items; the refused
    // transactions did not take the token.
    backend
        .execute_transaction(transaction(&[
            set_a,
            ("INSERT INTO items VALUE {'pk': 'x', 'sk': 2}", vec![]),
            ("INSERT INTO other VALUE {'pk': 'x', 'sk': 1}", vec![]),
        ]))
        .await
        .unwrap();
    assert_eq!(backend.get_item(key("x", 1)).await.unwrap().item.unwrap()["a"], n(1));
    assert!(backend.get_item(key("x", 2)).await.unwrap().item.is_some());
}

#[tokio::test]
async fn partiql_order_by_runs_one_query_per_partition_key_value() {
    // The rules and messages of DynamoDB, captured by dynoxide-rs in eu-west-2 and us-east-1 on
    // 2026-10-09 (tests/partiql_number_literals.rs): the WHERE clause names the partition key
    // values, ORDER BY names key attributes of the table or index.
    let backend = backend_with_table().await;
    for pk in ["a", "b", "c"] {
        for sk in 1..=3 {
            let x = n(sk % 2);
            put(&backend, item([("pk", s(pk)), ("sk", n(sk)), ("status", s("open")), ("rank", n(10 - sk)), ("x", x)]))
                .await;
        }
    }
    let input = |text: &str, limit: Option<u32>, next_token: Option<String>| ExecuteStatementInput {
        statement: text.into(),
        limit,
        next_token,
        ..Default::default()
    };
    let rows = |output: &ExecuteStatementOutput| -> Vec<String> {
        output
            .items
            .iter()
            .map(|item| match (&item["pk"], &item["sk"]) {
                (AttributeValue::S(pk), AttributeValue::N(sk)) => format!("{pk}{}", sk.as_str()),
                other => panic!("unexpected key {other:?}"),
            })
            .collect()
    };
    for (statement, expected) in [
        ("SELECT * FROM items WHERE pk = 'a' ORDER BY sk DESC", vec!["a3", "a2", "a1"]),
        ("SELECT * FROM items WHERE pk = 'a' order by sk asc", vec!["a1", "a2", "a3"]),
        ("SELECT * FROM items WHERE pk = 'a' AND x = 1 ORDER BY sk DESC", vec!["a3", "a1"]),
        ("SELECT * FROM items WHERE pk IN ['c', 'a'] ORDER BY pk DESC, sk", vec!["c1", "c2", "c3", "a1", "a2", "a3"]),
        (
            "SELECT * FROM items WHERE pk = 'b' OR pk = 'a' ORDER BY pk, sk DESC",
            vec!["a3", "a2", "a1", "b3", "b2", "b1"],
        ),
        ("SELECT * FROM items WHERE pk IN ['a'] ORDER BY sk DESC", vec!["a3", "a2", "a1"]),
        // Without the sort key, each partition is read descending, whichever way it is written.
        ("SELECT * FROM items WHERE pk = 'a' ORDER BY pk", vec!["a3", "a2", "a1"]),
        ("SELECT * FROM items WHERE pk IN ['b', 'a'] ORDER BY pk ASC", vec!["a3", "a2", "a1", "b3", "b2", "b1"]),
        ("SELECT * FROM items WHERE pk IN ['a', 'b'] ORDER BY pk DESC", vec!["b3", "b2", "b1", "a3", "a2", "a1"]),
        ("SELECT * FROM items.\"by_rank\" WHERE pk = 'a' ORDER BY rank", vec!["a3", "a2", "a1"]),
    ] {
        let output = backend.execute_statement(input(statement, None, None)).await.unwrap();
        assert_eq!(rows(&output), expected, "{statement}");
    }
    let by_status = backend
        .execute_statement(input(
            "SELECT * FROM items.\"by_status\" WHERE status = 'open' ORDER BY sk DESC",
            None,
            None,
        ))
        .await
        .unwrap();
    let sort_keys: Vec<String> = rows(&by_status).iter().map(|row| row[1..].to_owned()).collect();
    assert_eq!(sort_keys, ["3", "3", "3", "2", "2", "2", "1", "1", "1"], "the index's own sort key");

    // Without ORDER BY too, only the named partitions are read: `Limit` counts their items.
    let named =
        backend.execute_statement(input("SELECT * FROM items WHERE pk IN ['a', 'b']", Some(4), None)).await.unwrap();
    assert_eq!(named.items.len(), 4);
    assert!(rows(&named).iter().all(|row| !row.starts_with('c')));

    // Pages continue in the order.
    let ordered = "SELECT * FROM items WHERE pk IN ['a', 'b'] ORDER BY pk DESC, sk DESC";
    let first = backend.execute_statement(input(ordered, Some(4), None)).await.unwrap();
    assert_eq!(rows(&first), ["b3", "b2", "b1", "a3"]);
    let second = backend.execute_statement(input(ordered, Some(4), first.next_token.clone())).await.unwrap();
    assert_eq!(rows(&second), ["a2", "a1"]);
    assert!(second.next_token.is_none());

    for (statement, expected) in [
        ("SELECT * FROM items ORDER BY sk", "Must have WHERE clause in the statement when using ORDER BY clause."),
        (
            "SELECT * FROM items WHERE x = 1 ORDER BY sk",
            "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
        ),
        (
            "SELECT * FROM items WHERE pk = 'a' OR x = 1 ORDER BY sk",
            "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
        ),
        // Another condition on the partition key, or a NOT around it, makes the read a scan.
        (
            "SELECT * FROM items WHERE pk = 'a' AND pk <> 'b' ORDER BY sk",
            "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
        ),
        (
            "SELECT * FROM items WHERE NOT NOT pk = 'a' ORDER BY sk",
            "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
        ),
        (
            "SELECT * FROM items WHERE pk BETWEEN 'a' AND 'b' ORDER BY pk",
            "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
        ),
        (
            "SELECT * FROM items WHERE pk = 'a' ORDER BY x",
            "Attribute x in ORDER BY clause must be part of the primary key",
        ),
        (
            "SELECT * FROM items.\"by_rank\" WHERE pk = 'a' ORDER BY sk",
            "Attribute sk in ORDER BY clause must be part of the primary key",
        ),
        (
            "SELECT * FROM items WHERE pk = 'a' OR pk = 'b' ORDER BY sk",
            "Must have hash key in ORDER BY clause when more than one hash key condition specified in WHERE clause.",
        ),
        (
            "SELECT * FROM items WHERE pk = 'a' ORDER BY a.b",
            "Argument to ORDER BY must be of type VariableReference. Type: PATH",
        ),
    ] {
        let error = backend.execute_statement(input(statement, None, None)).await.unwrap_err();
        assert_eq!((code(&error), message(&error)), ("ValidationException", expected.to_owned()), "{statement}");
    }
    let error = backend
        .execute_statement(input("SELECT * FROM items WHERE pk = 'a' ORDER BY sk DESC ASC", None, None))
        .await
        .unwrap_err();
    assert!(message(&error).starts_with("Statement wasn't well formed"), "{}", message(&error));
}

#[tokio::test]
async fn partiql_pages_continue_after_the_last_evaluated_key() {
    // A NextToken stands for the last item a page evaluated (its LastEvaluatedKey), as a query's
    // ExclusiveStartKey does: rows deleted or inserted before it do not shift the next page.
    let backend = backend_with_table().await;
    for sk in 0..8 {
        put(&backend, item([("pk", s("p")), ("sk", n(sk)), ("status", s("open")), ("rank", n(100 - sk))])).await;
    }
    let select = |text: &str, next_token: Option<String>| {
        let input = ExecuteStatementInput { statement: text.into(), limit: Some(2), next_token, ..Default::default() };
        backend.execute_statement(input)
    };
    let sort_keys = |output: &ExecuteStatementOutput| -> Vec<String> {
        output
            .items
            .iter()
            .map(|item| match &item["sk"] {
                AttributeValue::N(sk) => sk.as_str().to_owned(),
                other => panic!("unexpected sort key {other:?}"),
            })
            .collect()
    };
    let delete = |sk: i64| {
        let key = item([("pk", s("p")), ("sk", n(sk))]);
        backend.delete_item(DeleteItemInput { table_name: "items".into(), key, ..Default::default() })
    };
    for (statement, pages) in [
        ("SELECT * FROM items WHERE pk = 'p'", [["0", "1"], ["2", "3"], ["4", "5"]]),
        ("SELECT * FROM items WHERE pk = 'p' ORDER BY sk DESC", [["7", "6"], ["5", "4"], ["3", "2"]]),
        // The local index orders by rank (100 - sk), the global one by status and sk.
        ("SELECT * FROM items.\"by_rank\" WHERE pk = 'p'", [["7", "6"], ["5", "4"], ["3", "2"]]),
        ("SELECT * FROM items.\"by_status\" WHERE status = 'open'", [["0", "1"], ["2", "3"], ["4", "5"]]),
        ("SELECT * FROM items", [["0", "1"], ["2", "3"], ["4", "5"]]),
    ] {
        let first = select(statement, None).await.unwrap();
        assert_eq!(sort_keys(&first), pages[0], "{statement}");
        let last = first.items.last().unwrap();
        let mut last_key = item([("pk", last["pk"].clone()), ("sk", last["sk"].clone())]);
        if statement.contains("by_rank") {
            last_key.insert("rank".into(), last["rank"].clone());
        } else if statement.contains("by_status") {
            last_key.insert("status".into(), s("open"));
        }
        assert_eq!(first.last_evaluated_key, Some(last_key), "{statement}");
        // Delete what the first page returned: the second page starts where it would have.
        for row in sort_keys(&first) {
            delete(row.parse().unwrap()).await.unwrap();
        }
        let second = select(statement, first.next_token.clone()).await.unwrap();
        assert_eq!(sort_keys(&second), pages[1], "{statement}");
        // Items written again before the position are not read again.
        for row in sort_keys(&first) {
            let sk: i64 = row.parse().unwrap();
            put(&backend, item([("pk", s("p")), ("sk", n(sk)), ("status", s("open")), ("rank", n(100 - sk))])).await;
        }
        let third = select(statement, second.next_token.clone()).await.unwrap();
        assert_eq!(sort_keys(&third), pages[2], "{statement}");
        // Put the table back for the next statement.
        for sk in 0..8 {
            put(&backend, item([("pk", s("p")), ("sk", n(sk)), ("status", s("open")), ("rank", n(100 - sk))])).await;
        }
    }
    for token in ["offset:2", "key:zz", "key", "key:706b.S70"] {
        let error = select("SELECT * FROM items WHERE pk = 'p'", Some(token.into())).await.unwrap_err();
        assert_eq!(message(&error), "Invalid NextToken", "{token}");
    }
}

#[tokio::test]
async fn partiql_selects_of_a_local_index_fetch_what_it_does_not_hold() {
    // Like a query, a SELECT of a local index reads each item from the table when it names an
    // attribute the index does not hold, and is charged a read of each. The WHERE clause still
    // reads the index entries: the fetch serves the projection.
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let select = |text: &str| ExecuteStatementInput {
        statement: text.into(),
        consistent_read: true,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    let fetched =
        backend.execute_statement(select("SELECT secret, rank FROM items.\"by_rank\" WHERE pk = 'p'")).await.unwrap();
    assert_eq!(fetched.items.len(), 10);
    assert_eq!(fetched.items[0], item([("secret", s("not projected")), ("rank", n(90))]));
    assert_eq!(fetched.consumed_capacity.unwrap().capacity_units, 11.0, "the entries and each of the 10 items");
    let held =
        backend.execute_statement(select("SELECT sk, rank FROM items.\"by_rank\" WHERE pk = 'p'")).await.unwrap();
    assert_eq!(held.items[0], item([("sk", n(10)), ("rank", n(90))]));
    assert_eq!(held.consumed_capacity.unwrap().capacity_units, 1.0, "the entries");
    let entries = backend.execute_statement(select("SELECT * FROM items.\"by_rank\" WHERE pk = 'p'")).await.unwrap();
    assert_eq!(entries.items[0], item([("pk", s("p")), ("sk", n(10)), ("rank", n(90))]), "what the index holds");
    let filtered = backend
        .execute_statement(select("SELECT secret FROM items.\"by_rank\" WHERE secret = 'not projected'"))
        .await
        .unwrap();
    assert!(filtered.items.is_empty(), "the entries do not hold secret: {:?}", filtered.items);
}

#[tokio::test]
async fn partiql_selects_of_an_index_refuse_attributes_it_does_not_hold() {
    // DynamoDB refuses a projection of a global index naming attributes it does not hold, and a
    // WHERE clause keyed on an index's partition key that filters on them, on either kind of
    // index (captured by dynoxide-rs in eu-west-2, 2026-08-15). An unkeyed WHERE clause is a scan,
    // whose filter on them matches nothing, and a local index fetches its projection.
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    let select =
        |text: &str| backend.execute_statement(ExecuteStatementInput { statement: text.into(), ..Default::default() });
    for (statement, expected) in [
        (
            // Keyed beside an OR of other conditions too (dynoxide-rs, eu-west-2, 2026-10-23).
            "SELECT * FROM items.\"by_status\" WHERE status = 'odd' AND (secret = 's' OR rank = 1)",
            "Secondary index by_status does not project one or more filter attributes: [secret, rank]",
        ),
        (
            "SELECT secret, sk, rank FROM items.\"by_status\" WHERE status = 'odd'",
            "Global secondary index by_status does not project [secret, rank]",
        ),
        (
            "SELECT name FROM items.\"by_status\" WHERE status = 'odd' AND secret = 's' AND rank > 1",
            "Secondary index by_status does not project one or more filter attributes: [secret, rank]",
        ),
        (
            "SELECT * FROM items.\"by_status\" WHERE status IN ['odd', 'even'] AND NOT (secret = 's' OR secret.a = 't')",
            "Secondary index by_status does not project one or more filter attributes: [secret]",
        ),
        (
            "SELECT * FROM items.\"by_rank\" WHERE pk = 'p' AND begins_with(name, 'item')",
            "Secondary index by_rank does not project one or more filter attributes: [name]",
        ),
    ] {
        let error = select(statement).await.unwrap_err();
        assert_eq!(code(&error), "ValidationException", "{statement}");
        assert_eq!(message(&error), format!("One or more parameter values were invalid: {expected}"), "{statement}");
    }
    for (statement, rows) in [
        // Scans: the filter reads the entries, which do not hold the attribute.
        ("SELECT * FROM items.\"by_status\" WHERE secret = 'not projected'", 0),
        ("SELECT * FROM items.\"by_rank\" WHERE pk = 'p' OR name = 'item 1'", 10),
        ("SELECT * FROM items.\"by_status\" WHERE status = 'odd' OR secret = 's'", 5),
        // What the index holds, and a local index's projection, which it fetches.
        ("SELECT name, sk FROM items.\"by_status\" WHERE status = 'odd' AND name <> 'item 1'", 4),
        ("SELECT secret FROM items.\"by_rank\" WHERE pk = 'p' AND rank > 95", 4),
    ] {
        assert_eq!(select(statement).await.unwrap().items.len(), rows, "{statement}");
    }
}

#[tokio::test(start_paused = true)]
async fn faults_inject_errors_unprocessed_batches_and_latency() {
    let backend = backend_with_table().await;
    backend
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Error {
                code: "ProvisionedThroughputExceededException".into(),
                message: "slow down".into(),
            },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.is_retryable());
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;

    backend
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let input = BatchWriteItemInput {
        request_items: BTreeMap::from([(
            "items".into(),
            vec![WriteRequest::Put(item([("pk", s("b")), ("sk", n(1))]))],
        )]),
        ..Default::default()
    };
    let output = backend.batch_write_item(input).await.unwrap();
    assert_eq!(output.unprocessed_items["items"].len(), 1);

    backend
        .inject_fault(Fault {
            operation: None,
            table: Some("items".into()),
            kind: FaultKind::Latency(Duration::from_secs(3)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let started = tokio::time::Instant::now();
    backend.describe_table("items").await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(3));
}

#[tokio::test]
async fn fault_handles_count_calls_and_faults_are_checked() {
    let backend = backend_with_table().await;
    let get =
        || GetItemInput { table_name: "items".into(), key: item([("pk", s("a")), ("sk", n(1))]), ..Default::default() };
    let throttling =
        FaultKind::Error { code: "ProvisionedThroughputExceededException".into(), message: "slow down".into() };
    // A misspelt operation and a count of 0 are refused, and nothing is stored.
    let misspelt = Fault { operation: Some("GetItems".into()), ..Fault::new(throttling.clone()) };
    let error = backend.inject_fault(misspelt).unwrap_err();
    assert!(error.to_string().contains("unknown operation \"GetItems\""), "{error}");
    let never = Fault { times: Some(0), ..Fault::new(throttling.clone()) };
    assert!(backend.inject_fault(never).unwrap_err().to_string().contains("at least 1"));
    // So are faults that no call can meet.
    let single = Fault { operation: Some("GetItem".into()), ..Fault::new(FaultKind::Unprocessed) };
    assert!(backend.inject_fault(single).unwrap_err().to_string().contains("only BatchGetItem and BatchWriteItem"));
    let tables =
        Fault { operation: Some("ListTables".into()), table: Some("items".into()), ..Fault::new(throttling.clone()) };
    assert!(backend.inject_fault(tables).unwrap_err().to_string().contains("names no table"));
    assert!(backend.pending_faults().is_empty());

    // `after` lets matching calls through, then `times` calls fail; other operations are not counted.
    let fault = Fault { operation: Some("GetItem".into()), times: Some(2), after: 1, ..Fault::new(throttling.clone()) };
    let handle = backend.inject_fault(fault).unwrap();
    assert_eq!((handle.triggered(), handle.remaining(), handle.pending()), (0, Some(2), true));
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;
    assert!(backend.get_item(get()).await.is_ok());
    assert_eq!((handle.passed(), handle.triggered()), (1, 0));
    assert!(backend.get_item(get()).await.is_err());
    assert!(backend.get_item(get()).await.is_err());
    assert!(backend.get_item(get()).await.is_ok());
    assert_eq!((handle.triggered(), handle.remaining(), handle.pending()), (2, Some(0), false));
    assert!(backend.pending_faults().is_empty());

    // `times: None` affects every matching call until it is cancelled.
    let handle = backend.inject_fault(Fault { times: None, ..Fault::new(throttling.clone()) }).unwrap();
    for _ in 0..5 {
        assert!(backend.get_item(get()).await.is_err());
    }
    assert_eq!((handle.triggered(), handle.remaining()), (5, None));
    assert_eq!(backend.pending_faults().len(), 1);
    assert!(backend.cancel_fault(&handle));
    assert!(!backend.cancel_fault(&handle), "cancelled already");
    assert_eq!((handle.pending(), handle.remaining()), (false, Some(0)));
    assert!(backend.get_item(get()).await.is_ok());

    // Clearing them leaves their handles not pending.
    let first = backend.inject_fault(Fault::new(throttling.clone())).unwrap();
    let second =
        backend.inject_fault(Fault { table: Some("items".into()), ..Fault::new(FaultKind::Unprocessed) }).unwrap();
    let pending = backend.pending_faults();
    assert_eq!(
        pending.iter().map(|handle| handle.fault().clone()).collect::<Vec<_>>(),
        [first.fault().clone(), second.fault().clone()]
    );
    // A handle is known by its fault, whoever holds it.
    assert!(pending[0].same_fault(&first) && !pending[0].same_fault(&second));
    assert!(pending[0].id() == first.id() && first.id() != second.id());
    backend.clear_faults();
    assert!(!first.pending() && !second.pending());
    assert!(backend.get_item(get()).await.is_ok());
}

#[tokio::test]
async fn faults_for_a_table_apply_to_calls_that_use_it_among_others() {
    let backend = backend_with_table().await;
    create_active(&backend, table_input("other"));
    let fault =
        |kind: FaultKind| Fault { operation: None, table: Some("other".into()), kind, times: Some(1), after: 0 };
    let writes = || BatchWriteItemInput {
        request_items: BTreeMap::from([
            ("items".into(), vec![WriteRequest::Put(item([("pk", s("a")), ("sk", n(1))]))]),
            ("other".into(), vec![WriteRequest::Put(item([("pk", s("b")), ("sk", n(1))]))]),
        ]),
        ..Default::default()
    };
    // Only the requests of the fault's table come back unprocessed; the others are written.
    backend.inject_fault(fault(FaultKind::Unprocessed)).unwrap();
    let output = backend.batch_write_item(writes()).await.unwrap();
    assert_eq!(output.unprocessed_items.keys().collect::<Vec<_>>(), ["other"]);
    let scan = |table: &str| ScanInput { table_name: table.into(), ..Default::default() };
    assert_eq!(
        (backend.scan(scan("items")).await.unwrap().count, backend.scan(scan("other")).await.unwrap().count),
        (1, 0)
    );
    backend.inject_fault(fault(FaultKind::Unprocessed)).unwrap();
    let reads = BatchGetItemInput {
        request_items: BTreeMap::from([
            (
                "items".into(),
                KeysAndAttributes { keys: vec![item([("pk", s("a")), ("sk", n(1))])], ..Default::default() },
            ),
            (
                "other".into(),
                KeysAndAttributes { keys: vec![item([("pk", s("b")), ("sk", n(1))])], ..Default::default() },
            ),
        ]),
        ..Default::default()
    };
    let output = backend.batch_get_item(reads).await.unwrap();
    assert_eq!(output.unprocessed_keys.keys().collect::<Vec<_>>(), ["other"]);
    assert_eq!(output.responses["items"].len(), 1);

    // Errors fire for the second table of a batch, a transaction and a PartiQL statement.
    let throttle = || fault(FaultKind::Error { code: "ThrottlingException".into(), message: "slow down".into() });
    backend.inject_fault(throttle()).unwrap();
    assert_eq!(code(&backend.batch_write_item(writes()).await.unwrap_err()), "ThrottlingException");
    backend.inject_fault(throttle()).unwrap();
    let transaction = TransactWriteItemsInput {
        transact_items: ["items", "other"]
            .into_iter()
            .map(|table| TransactWriteItem::Put {
                target: TransactTarget { table_name: table.into(), ..Default::default() },
                item: item([("pk", s("t")), ("sk", n(1))]),
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(code(&backend.transact_write_items(transaction).await.unwrap_err()), "ThrottlingException");
    backend.inject_fault(throttle()).unwrap();
    let select = ExecuteStatementInput { statement: "SELECT * FROM other".into(), ..Default::default() };
    assert_eq!(code(&backend.execute_statement(select.clone()).await.unwrap_err()), "ThrottlingException");
    backend.inject_fault(throttle()).unwrap();
    let unrelated = ExecuteStatementInput { statement: "SELECT * FROM items".into(), ..Default::default() };
    backend.execute_statement(unrelated).await.unwrap();
    assert_eq!(code(&backend.execute_statement(select).await.unwrap_err()), "ThrottlingException", "still pending");
}

#[tokio::test]
async fn consumed_capacity_follows_dynamodb_units() {
    let backend = backend_with_table().await;
    let output = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1)), ("status", s("x")), ("blob", s(&"x".repeat(1500)))]),
            return_consumed_capacity: ReturnConsumedCapacity::Indexes,
            ..Default::default()
        })
        .await
        .unwrap();
    let capacity = output.consumed_capacity.unwrap();
    assert_eq!(capacity.table.unwrap().write_capacity_units, 2.0, "1.5 KB rounds up to 2 write units");
    assert_eq!(capacity.global_secondary_indexes["by_status"].write_capacity_units, 1.0);
    let read = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            consistent_read: true,
            return_consumed_capacity: ReturnConsumedCapacity::Total,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(read.consumed_capacity.unwrap().capacity_units, 1.0);
}

/// Queries and scans page through keys like DynamoDB in every direction and with every sort key
/// condition: compared, for many random requests, with a model that sorts and filters every item.
#[tokio::test]
async fn queries_and_scans_match_a_reference_model() {
    use super::table::StoredKey;
    use crate::expr::{Comparator, SortKeyCondition, sort_key_matches};

    let backend = MemoryBackend::default();
    let projection = Projection { projection_type: ProjectionType::All, non_key_attributes: vec![] };
    create_active(
        &backend,
        CreateTableInput {
            attribute_definitions: vec![
                definition("pk", ScalarType::S),
                definition("sk", ScalarType::S),
                definition("group", ScalarType::S),
                definition("rank", ScalarType::N),
                definition("score", ScalarType::N),
            ],
            key_schema: keys("pk", Some("sk")),
            local_secondary_indexes: vec![LocalSecondaryIndex {
                index_name: "by_score".into(),
                key_schema: keys("pk", Some("score")),
                projection: projection.clone(),
            }],
            global_secondary_indexes: vec![GlobalSecondaryIndex {
                index_name: "by_group".into(),
                key_schema: keys("group", Some("rank")),
                projection,
                provisioned_throughput: None,
                on_demand_throughput: None,
            }],
            ..table_input("diff")
        },
    );
    let mut rng = fastrand::Rng::with_seed(7);
    let mut items = Vec::new();
    for partition in ["a", "b", "c", "d", "e"] {
        let mut sorts: Vec<u32> = (0..300).collect();
        rng.shuffle(&mut sorts);
        for sort in &sorts[..60] {
            let prefix = if sort % 7 == 0 { "t" } else { "s" };
            let mut entry = item([("pk", s(partition)), ("sk", s(&format!("{prefix}{sort:03}")))]);
            if rng.u8(0..4) != 0 {
                entry.insert("group".into(), s(["g1", "g2"][rng.usize(0..2)]));
                entry.insert("rank".into(), n(rng.i64(0..15)));
            }
            if rng.bool() {
                entry.insert("score".into(), n(rng.i64(-50..50)));
            }
            backend
                .put_item(PutItemInput { table_name: "diff".into(), item: entry.clone(), ..Default::default() })
                .await
                .unwrap();
            items.push(entry);
        }
    }
    let table_key = |item: &Item| StoredKey::new(item["pk"].clone(), Some(item["sk"].clone()));

    for round in 0..400 {
        // Target: (index, partition attribute, sort attribute, numeric sort key).
        let (index, partition_name, sort_name, numeric) = match round % 3 {
            0 => (None, "pk", "sk", false),
            1 => (Some("by_group"), "group", "rank", true),
            _ => (Some("by_score"), "pk", "score", true),
        };
        let partition = if partition_name == "group" {
            s(["g1", "g2"][rng.usize(0..2)])
        } else {
            s(["a", "b", "c", "d", "e"][rng.usize(0..5)])
        };
        let bound = |rng: &mut fastrand::Rng| {
            if numeric {
                n(rng.i64(-60..60))
            } else {
                s(&format!("{}{:03}", ["s", "t"][rng.usize(0..2)], rng.u32(0..300)))
            }
        };
        let condition = match rng.u8(0..8) {
            0 => None,
            1 => Some(SortKeyCondition::Compare(Comparator::Eq, bound(&mut rng))),
            2 => Some(SortKeyCondition::Compare(Comparator::Lt, bound(&mut rng))),
            3 => Some(SortKeyCondition::Compare(Comparator::Le, bound(&mut rng))),
            4 => Some(SortKeyCondition::Compare(Comparator::Gt, bound(&mut rng))),
            5 => Some(SortKeyCondition::Compare(Comparator::Ge, bound(&mut rng))),
            6 => {
                let (low, high) = (bound(&mut rng), bound(&mut rng));
                let (low, high) =
                    if low.cmp_scalar(&high) == Some(std::cmp::Ordering::Greater) { (high, low) } else { (low, high) };
                Some(SortKeyCondition::Between(low, high))
            }
            _ if !numeric => {
                Some(SortKeyCondition::BeginsWith(s(["s", "t", "s0", "s1", "s12", "t0", "x"][rng.usize(0..7)])))
            }
            _ => None,
        };
        let forward = rng.bool();
        let limit = if rng.u8(0..4) == 0 { None } else { Some(rng.u32(1..12)) };

        // The reference: every item of the partition that has the target's keys, in key order.
        let mut expected: Vec<(StoredKey, StoredKey, &Item)> = items
            .iter()
            .filter(|item| item.get(partition_name) == Some(&partition) && item.contains_key(sort_name))
            .filter(|item| condition.as_ref().is_none_or(|condition| sort_key_matches(&item[sort_name], condition)))
            .map(|item| {
                (StoredKey::new(item[partition_name].clone(), Some(item[sort_name].clone())), table_key(item), item)
            })
            .collect();
        expected.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
        if !forward {
            expected.reverse();
        }
        let expected: Vec<&Item> = expected.into_iter().map(|(_, _, item)| item).collect();

        let mut expression = "#p = :p".to_owned();
        let mut vals = values(&[(":p", partition.clone())]);
        match &condition {
            None => {}
            Some(SortKeyCondition::Compare(comparator, value)) => {
                expression += &format!(" AND #s {} :v", comparator.as_str());
                vals.insert(":v".into(), value.clone());
            }
            Some(SortKeyCondition::Between(low, high)) => {
                expression += " AND #s BETWEEN :lo AND :hi";
                vals.insert(":lo".into(), low.clone());
                vals.insert(":hi".into(), high.clone());
            }
            Some(SortKeyCondition::BeginsWith(prefix)) => {
                expression += " AND begins_with(#s, :v)";
                vals.insert(":v".into(), prefix.clone());
            }
        }
        let mut input = QueryInput {
            table_name: "diff".into(),
            index_name: index.map(str::to_owned),
            key_condition_expression: Some(expression),
            expression_attribute_names: if condition.is_some() {
                names(&[("#p", partition_name), ("#s", sort_name)])
            } else {
                names(&[("#p", partition_name)])
            },
            expression_attribute_values: vals,
            scan_index_forward: forward,
            limit,
            ..Default::default()
        };
        let mut found = Vec::new();
        loop {
            let page = backend.query(input.clone()).await.unwrap();
            let full = limit.is_some_and(|limit| page.items.len() == limit as usize);
            assert_eq!(page.last_evaluated_key.is_some(), full, "round {round}: LastEvaluatedKey only on full pages");
            found.extend(page.items);
            match page.last_evaluated_key {
                Some(key) => input.exclusive_start_key = Some(key),
                None => break,
            }
        }
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "round {round}: {input:?}");
    }

    for round in 0..60 {
        let index = [None, Some("by_group"), Some("by_score")][round % 3];
        let segment = (round % 2 == 1).then(|| (rng.u32(0..3), 3));
        let limit = if rng.bool() { None } else { Some(rng.u32(1..40)) };
        let mut expected: Vec<(StoredKey, StoredKey, &Item)> = items
            .iter()
            .filter_map(|item| {
                let index_key = match index {
                    None => table_key(item),
                    Some("by_group") => StoredKey::new(item.get("group")?.clone(), Some(item.get("rank")?.clone())),
                    Some(_) => StoredKey::new(item["pk"].clone(), Some(item.get("score")?.clone())),
                };
                Some((index_key, table_key(item), item))
            })
            .filter(|(index_key, _, _)| segment.is_none_or(|(segment, total)| index_key.segment(total) == segment))
            .collect();
        expected.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
        let expected: Vec<&Item> = expected.into_iter().map(|(_, _, item)| item).collect();
        let mut input = ScanInput {
            table_name: "diff".into(),
            index_name: index.map(str::to_owned),
            limit,
            segment: segment.map(|(segment, _)| segment),
            total_segments: segment.map(|(_, total)| total),
            ..Default::default()
        };
        let mut found = Vec::new();
        loop {
            let page = backend.scan(input.clone()).await.unwrap();
            found.extend(page.items);
            match page.last_evaluated_key {
                Some(key) => input.exclusive_start_key = Some(key),
                None => break,
            }
        }
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "scan round {round}: {input:?}");
    }

    // PartiQL SELECTs without ORDER BY scan in key order (partitions by hash): those that name
    // partition key values read only their partitions, by value, and pages continue after their
    // NextToken.
    for round in 0..120 {
        let index = [None, Some("by_group"), Some("by_score")][round % 3];
        let partition_name = if index == Some("by_group") { "group" } else { "pk" };
        let choices: &[&str] =
            if partition_name == "group" { &["g1", "g2", "g3"] } else { &["a", "b", "c", "d", "e", "f"] };
        // Each value once: DynamoDB refuses a list that repeats one.
        let mut named = choices.to_vec();
        rng.shuffle(&mut named);
        named.truncate(rng.usize(0..4));
        let limit = if rng.bool() { None } else { Some(rng.u32(1..40)) };
        let mut expected: Vec<(StoredKey, StoredKey, &Item)> = items
            .iter()
            .filter_map(|item| {
                let index_key = match index {
                    None => table_key(item),
                    Some("by_group") => StoredKey::new(item.get("group")?.clone(), Some(item.get("rank")?.clone())),
                    Some(_) => StoredKey::new(item["pk"].clone(), Some(item.get("score")?.clone())),
                };
                Some((index_key, table_key(item), item))
            })
            .filter(|(_, _, item)| named.is_empty() || named.iter().any(|value| item[partition_name] == s(value)))
            .collect();
        expected.sort_by(|left, right| {
            let by_partition = left.0.partition.cmp(&right.0.partition);
            let by_partition = if named.is_empty() { Ordering::Equal } else { by_partition };
            by_partition.then_with(|| (&left.0, &left.1).cmp(&(&right.0, &right.1)))
        });
        let expected: Vec<&Item> = expected.into_iter().map(|(_, _, item)| item).collect();
        let target = match index {
            None => "diff".to_owned(),
            Some(index) => format!("diff.\"{index}\""),
        };
        let statement = match named.as_slice() {
            [] => format!("SELECT * FROM {target}"),
            [value] => format!("SELECT * FROM {target} WHERE \"{partition_name}\" = '{value}'"),
            values => format!(
                "SELECT * FROM {target} WHERE \"{partition_name}\" IN [{}]",
                values.iter().map(|value| format!("'{value}'")).collect::<Vec<_>>().join(", ")
            ),
        };
        let mut input = ExecuteStatementInput { statement: statement.clone(), limit, ..Default::default() };
        let mut found = Vec::new();
        loop {
            let page = backend.execute_statement(input.clone()).await.unwrap();
            found.extend(page.items);
            match page.next_token {
                Some(token) => input.next_token = Some(token),
                None => break,
            }
        }
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "PartiQL round {round}: {statement} {limit:?}");
    }
}

#[tokio::test]
async fn sizes_follow_every_write() {
    // DescribeTable's sizes are kept as items change rather than summed on each call: they must
    // equal the sums over the items and index entries, after puts, updates that move or drop
    // index keys, deletes, a global index backfilled with items it cannot hold, and clear().
    let backend = backend_with_table().await;
    let check = |backend: &MemoryBackend, round: usize| {
        let state = backend.state.lock();
        let table = &state.tables["items"];
        let description = table.describe(TableStatus::Active);
        let size: usize = table.items.values().map(crate::value::item_size).sum();
        assert_eq!(description.table_size_bytes, size as i64, "round {round}");
        for index in description.global_secondary_indexes.iter().chain(&description.local_secondary_indexes) {
            let stored = table.index(&index.index_name).unwrap();
            let size: usize = stored
                .entries
                .iter()
                .map(|(_, key)| crate::value::item_size(&stored.projected(&table.items[key], &table.key)))
                .sum();
            assert_eq!(index.index_size_bytes, size as i64, "round {round}: {}", index.index_name);
            assert_eq!(index.item_count, stored.entries.len() as i64, "round {round}: {}", index.index_name);
        }
    };
    let mut rng = fastrand::Rng::with_seed(11);
    for round in 0..400 {
        let pk = s(["a", "b", "c"][rng.usize(0..3)]);
        let sk = n(rng.i64(0..20));
        let mut entry = item([("pk", pk.clone()), ("sk", sk.clone())]);
        if rng.bool() {
            entry.insert("status".into(), s(["open", "done"][rng.usize(0..2)]));
        }
        if rng.bool() {
            entry.insert("rank".into(), n(rng.i64(0..5)));
        }
        if rng.bool() {
            entry.insert("name".into(), s(&"x".repeat(rng.usize(1..50))));
        }
        if rng.bool() {
            entry.insert("other".into(), s(&"y".repeat(rng.usize(1..50))));
        }
        let key = item([("pk", pk), ("sk", sk)]);
        match rng.u8(0..4) {
            0 => {
                backend
                    .delete_item(DeleteItemInput { table_name: "items".into(), key, ..Default::default() })
                    .await
                    .unwrap();
            }
            1 => {
                backend
                    .update_item(UpdateItemInput {
                        table_name: "items".into(),
                        key,
                        update_expression: Some("SET #name = :name REMOVE #status".into()),
                        expression_attribute_names: names(&[("#name", "name"), ("#status", "status")]),
                        expression_attribute_values: values(&[(":name", s(&"z".repeat(rng.usize(1..30))))]),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
            _ => put(&backend, entry).await,
        }
        check(&backend, round);
    }
    // A global index added later is backfilled, without the items whose key attribute has
    // another type.
    put(&backend, item([("pk", s("a")), ("sk", n(100)), ("level", s("not a number"))])).await;
    put(&backend, item([("pk", s("a")), ("sk", n(101)), ("level", n(3))])).await;
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("level", ScalarType::N)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_level".into(),
                key_schema: keys("level", None),
                projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: vec![] },
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            ..Default::default()
        })
        .await
        .unwrap();
    check(&backend, 1000);
    // Writes of the item the backfill left out do not take its entry's size off.
    put(&backend, item([("pk", s("a")), ("sk", n(100)), ("level", n(4))])).await;
    check(&backend, 1001);
    backend
        .delete_item(DeleteItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(100))]),
            ..Default::default()
        })
        .await
        .unwrap();
    check(&backend, 1002);
    backend.clear();
    check(&backend, 1003);
    let description = wait_until_active(&backend, "items").await;
    assert_eq!(description.table_size_bytes, 0);
}

#[test]
fn segments_are_ranges_of_hashes() {
    use super::table::StoredKey;
    let key = |hash: u64| StoredKey { hash, ..StoredKey::min() };
    for total in [1u32, 2, 3, 7, 16, 1000, 999_983, 1_000_000] {
        let mut previous_end = Some(0);
        for segment in [0, 1, total / 2, total.saturating_sub(2), total - 1] {
            if segment >= total {
                continue;
            }
            let (first, end) = StoredKey::segment_hashes(segment, total);
            assert_eq!(key(first).segment(total), segment, "{segment}/{total}");
            if first > 0 {
                assert_eq!(key(first - 1).segment(total), segment - 1, "{segment}/{total}");
            }
            match end {
                Some(end) => {
                    assert_eq!(key(end - 1).segment(total), segment, "{segment}/{total}");
                    assert_eq!(key(end).segment(total), segment + 1, "{segment}/{total}");
                }
                None => assert_eq!(segment, total - 1, "{segment}/{total}"),
            }
            if segment == 0 {
                assert_eq!(first, 0);
            }
            previous_end = end;
        }
        assert_eq!(previous_end, None, "the last segment runs to the end: {total}");
        assert_eq!(key(u64::MAX).segment(total), total - 1);
    }
}

fn key_query(condition: &str, values_: &[(&str, AttributeValue)]) -> QueryInput {
    QueryInput {
        table_name: "items".into(),
        key_condition_expression: Some(condition.into()),
        expression_attribute_values: values(values_),
        scan_index_forward: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn key_conditions_refuse_empty_key_values() {
    // "One or more parameter values are not valid. The AttributeValue for a key attribute cannot
    // contain an empty string value. Key: PK" (reported against DynamoDB in getmoto/moto#7062).
    let backend = backend_with_table().await;
    let error = backend.query(key_query("pk = :p", &[(":p", s(""))])).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk"
    );
    let index = |condition: &str, values_: &[(&str, AttributeValue)]| QueryInput {
        index_name: Some("by_status".into()),
        ..key_query(condition, values_)
    };
    let error = backend.query(index("#s = :s", &[(":s", s(""))]).with_names(&[("#s", "status")])).await.unwrap_err();
    assert!(message(&error).ends_with("cannot contain an empty string value. Key: status"), "{}", message(&error));
    create_active(&backend, binary_table("blobs"));
    let error = backend
        .query(QueryInput {
            table_name: "blobs".into(),
            key_condition_expression: Some("pk = :p AND begins_with(sk, :b)".into()),
            expression_attribute_values: values(&[(":p", s("a")), (":b", AttributeValue::B(Vec::new()))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(message(&error).ends_with("cannot contain an empty binary value. Key: sk"), "{}", message(&error));
}

fn binary_table(name: &str) -> CreateTableInput {
    CreateTableInput {
        attribute_definitions: vec![definition("pk", ScalarType::S), definition("sk", ScalarType::B)],
        key_schema: keys("pk", Some("sk")),
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![],
        ..table_input(name)
    }
}

trait WithNames {
    fn with_names(self, pairs: &[(&str, &str)]) -> Self;
}

impl WithNames for QueryInput {
    fn with_names(self, pairs: &[(&str, &str)]) -> Self {
        QueryInput { expression_attribute_names: names(pairs), ..self }
    }
}

#[tokio::test]
async fn start_keys_must_fit_the_target_and_the_key_condition() {
    // Captured against DynamoDB by dynoxide-rs (tests/query_start_key_and_key_conditions.rs).
    let backend = backend_with_table().await;
    for sk in 1..=3 {
        put(&backend, item([("pk", s("a")), ("sk", n(sk)), ("status", s("open")), ("rank", n(sk))])).await;
    }
    let from = |start: Item| QueryInput { exclusive_start_key: Some(start), ..key_query("pk = :p", &[(":p", s("a"))]) };
    let refused = async |input: QueryInput| message(&backend.query(input).await.unwrap_err());
    const INVALID: &str = "The provided starting key is invalid";
    assert_eq!(refused(from(item([("pk", n(1)), ("sk", n(1))]))).await, INVALID, "a number partition key");
    assert_eq!(refused(from(item([("pk", s("a"))]))).await, INVALID, "no sort key");
    assert_eq!(refused(from(item([("pk", s("a")), ("sk", n(1)), ("extra", s("x"))]))).await, INVALID);
    assert_eq!(
        refused(from(item([("pk", s("")), ("sk", n(1))]))).await,
        "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk"
    );
    // On an index: the table key and the index key, each of its type, and nothing else.
    let on_index = |start: Item| QueryInput {
        index_name: Some("by_status".into()),
        exclusive_start_key: Some(start),
        ..key_query("#s = :s", &[(":s", s("open"))]).with_names(&[("#s", "status")])
    };
    assert_eq!(refused(on_index(item([("pk", s("a")), ("sk", n(1)), ("status", n(5))]))).await, INVALID);
    assert_eq!(refused(on_index(item([("pk", s("a")), ("sk", n(1))]))).await, INVALID, "the table's keys only");
    assert_eq!(
        refused(on_index(item([("pk", s("a")), ("sk", n(1)), ("status", s("open")), ("rank", n(1))]))).await,
        INVALID,
        "another index's key"
    );
    let page = backend.query(on_index(item([("pk", s("a")), ("sk", n(1)), ("status", s("open"))]))).await.unwrap();
    assert_eq!(page.count, 2, "a fitting start key continues");
    // Outside the key condition.
    assert_eq!(
        refused(from(item([("pk", s("b")), ("sk", n(1))]))).await,
        "The provided starting key is outside query boundaries based on provided conditions"
    );
    let bounded = |start: Item| QueryInput {
        exclusive_start_key: Some(start),
        ..key_query("pk = :p AND sk >= :low", &[(":p", s("a")), (":low", n(3))])
    };
    assert_eq!(
        refused(bounded(item([("pk", s("a")), ("sk", n(1))]))).await,
        "The provided starting key does not match the range key predicate"
    );
    assert_eq!(
        refused(bounded(item([("pk", s("b")), ("sk", n(5))]))).await,
        "The query can return at most one row and cannot be restarted"
    );
    assert_eq!(backend.query(bounded(item([("pk", s("a")), ("sk", n(3))]))).await.unwrap().count, 0);
    assert_eq!(
        refused(on_index(item([("pk", s("a")), ("sk", n(1)), ("status", s("closed"))]))).await,
        "The provided starting key is outside query boundaries based on provided conditions"
    );
    let hash_only = CreateTableInput {
        attribute_definitions: vec![definition("pk", ScalarType::S)],
        key_schema: keys("pk", None),
        local_secondary_indexes: vec![],
        global_secondary_indexes: vec![],
        ..table_input("hash")
    };
    create_active(&backend, hash_only);
    let error = backend
        .query(QueryInput {
            table_name: "hash".into(),
            exclusive_start_key: Some(item([("pk", s("b"))])),
            ..key_query("pk = :p", &[(":p", s("a"))])
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "The provided exclusive start key is invalid");
    // A scan of an index names the index when an index key has another type.
    let error = backend
        .scan(ScanInput {
            table_name: "items".into(),
            index_name: Some("by_status".into()),
            exclusive_start_key: Some(item([("pk", s("a")), ("sk", n(1)), ("status", n(5))])),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Type mismatch for Index Key status Expected: S Actual: N IndexName: by_status"
    );
}

#[tokio::test]
async fn secondary_index_keys_have_the_size_limits_of_table_keys() {
    // Measured in eu-north-1 on 2026-12-23, round 7: put-gk-*, put-lk-*, update-gk-*.
    let backend = backend_with_table().await;
    let write = |extra: (&str, AttributeValue)| PutItemInput {
        table_name: "items".into(),
        item: item([("pk", s("a")), ("sk", n(1)), extra]),
        ..Default::default()
    };
    let error = backend.put_item(write(("status", s(&"x".repeat(3000))))).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Size limit exceeded for Index Key status Actual Size: 3000 bytes Max Size: 2048 bytes IndexName: by_status"
    );
    backend.put_item(write(("status", s(&"x".repeat(2048))))).await.unwrap();
    let sorted = CreateTableInput {
        attribute_definitions: vec![
            definition("pk", ScalarType::S),
            definition("sk", ScalarType::N),
            definition("tag", ScalarType::S),
        ],
        local_secondary_indexes: vec![LocalSecondaryIndex {
            index_name: "by_tag".into(),
            key_schema: keys("pk", Some("tag")),
            projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: vec![] },
        }],
        global_secondary_indexes: vec![],
        ..table_input("tagged")
    };
    create_active(&backend, sorted);
    let error = backend
        .put_item(PutItemInput { table_name: "tagged".into(), ..write(("tag", s(&"x".repeat(1025)))) })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Size limit exceeded for Index Key tag Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: by_tag"
    );
    // An update is refused for it before its condition is evaluated (update-gk-big-fails).
    let update = UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", s("a")), ("sk", n(1))]),
        update_expression: Some("SET #s = :s".into()),
        expression_attribute_names: names(&[("#s", "status")]),
        expression_attribute_values: values(&[(":s", s(&"y".repeat(2049)))]),
        condition_expression: Some("attribute_exists(q)".into()),
        ..Default::default()
    };
    let error = backend.update_item(update).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values were invalid: Size limit exceeded for Index Key status Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: by_status"
    );
}

#[tokio::test]
async fn updates_count_toward_the_size_of_a_transaction() {
    let backend = backend_with_table().await;
    let blob = "x".repeat(390 * 1024);
    let updates = (0..11)
        .map(|sk| TransactWriteItem::Update {
            target: TransactTarget {
                table_name: "items".into(),
                expression_attribute_names: names(&[("#b", "blob")]),
                expression_attribute_values: values(&[(":b", s(&blob))]),
                ..Default::default()
            },
            key: item([("pk", s("a")), ("sk", n(sk))]),
            update_expression: "SET #b = :b".into(),
        })
        .collect();
    let error = backend
        .transact_write_items(TransactWriteItemsInput { transact_items: updates, ..Default::default() })
        .await
        .unwrap_err();
    // DynamoDB's message (measured, docs/parity), with the size counted from the items written.
    assert!(
        message(&error).starts_with("Transaction payload size cannot exceed 4MB. Payload Size: 439"),
        "{}",
        message(&error)
    );
    let left = backend.scan(ScanInput { table_name: "items".into(), ..Default::default() }).await.unwrap();
    assert_eq!(left.count, 0, "nothing is written");
}

#[tokio::test]
async fn the_payload_size_of_a_transaction_is_counted_like_dynamodb() {
    // Measured in eu-north-1 on 2026-12-24 (sizes.payload_* in docs/parity): eleven 390 KB updates, one change
    // at a time, and the payload size each was refused with.
    let backend = MemoryBackend::default();
    create_active(
        &backend,
        CreateTableInput {
            attribute_definitions: vec![definition("pk", ScalarType::S), definition("sk", ScalarType::S)],
            key_schema: keys("pk", Some("sk")),
            local_secondary_indexes: vec![],
            global_secondary_indexes: vec![],
            ..table_input("big")
        },
    );
    let filler = s(&"c".repeat(390 * 1024));
    let update = |pk: &str, sk: usize, expression: &str, names: Names, vals: Values| TransactWriteItem::Update {
        target: TransactTarget {
            table_name: "big".into(),
            expression_attribute_names: names,
            expression_attribute_values: vals,
            ..Default::default()
        },
        key: item([("pk", s(pk)), ("sk", s(&format!("{sk:02}")))]),
        update_expression: expression.into(),
    };
    let variants: Vec<(&str, Vec<TransactWriteItem>, usize)> = vec![
        (
            "base",
            (0..11)
                .map(|sk| update("upd", sk, "SET filler = :v", Names::new(), values(&[(":v", filler.clone())])))
                .collect(),
            4_393_224,
        ),
        (
            "a longer key",
            (0..11)
                .map(|sk| update("updupd", sk, "SET filler = :v", Names::new(), values(&[(":v", filler.clone())])))
                .collect(),
            4_393_257,
        ),
        // Measured on 2026-12-25 (payload_updates_placeholder): the name of six characters counts beside
        // the text as sent.
        (
            "a placeholder",
            (0..11)
                .map(|sk| {
                    let names = Names::from([("#f".into(), "filler".into())]);
                    update("upd", sk, "SET #f = :v", names, values(&[(":v", filler.clone())]))
                })
                .collect(),
            4_393_246,
        ),
        (
            "puts",
            (0..11)
                .map(|sk| TransactWriteItem::Put {
                    target: TransactTarget { table_name: "big".into(), ..Default::default() },
                    item: item([("pk", s("upd")), ("sk", s(&format!("{sk:02}"))), ("filler", filler.clone())]),
                })
                .collect(),
            4_393_125,
        ),
    ];
    // Conditions, deletes and checks (the same run).
    let conditioned = |condition: &str, vals: Values| {
        (0..11)
            .map(|sk| match update("upd", sk, "SET filler = :v", Names::new(), vals.clone()) {
                TransactWriteItem::Update { mut target, key, update_expression } => {
                    target.condition_expression = Some(condition.into());
                    TransactWriteItem::Update { target, key, update_expression }
                }
                other => other,
            })
            .collect::<Vec<_>>()
    };
    let filler_only = values(&[(":v", filler.clone())]);
    let base =
        || (0..11).map(|sk| update("upd", sk, "SET filler = :v", Names::new(), values(&[(":v", filler.clone())])));
    let other = || item([("pk", s("other")), ("sk", s("00"))]);
    let target = |condition: Option<&str>| TransactTarget {
        table_name: "big".into(),
        condition_expression: condition.map(Into::into),
        ..Default::default()
    };
    let mut variants = variants;
    for (condition, size) in [
        ("attribute_exists(pk)", 4_393_444),
        ("attribute_exists(abcdefghij)", 4_393_532),
        ("attribute_exists(ab.cd)", 4_393_477),
        ("note = :w", 4_393_334),
        ("note = :ww", 4_393_356),
        ("note = alt", 4_393_334),
        ("size(note) > :w", 4_393_400),
        ("note <> :w", 4_393_345),
        ("begins_with(note, :w)", 4_393_466),
        ("contains(note, :w)", 4_393_433),
        ("attribute_type(note, :t)", 4_393_499),
        ("note BETWEEN :w AND :w", 4_393_488),
        ("note IN (:w, :w)", 4_393_422),
        ("attribute_exists(pk) AND attribute_exists(pk)", 4_393_719),
        ("attribute_exists(pk) OR attribute_exists(pk)", 4_393_708),
        ("NOT attribute_exists(pk)", 4_393_488),
    ] {
        let mut vals = filler_only.clone();
        for (name, value) in [(":w", "w"), (":ww", "ww"), (":t", "S")] {
            if condition.split(|c: char| !(c.is_alphanumeric() || c == ':')).any(|word| word == name) {
                vals.insert(name.into(), s(value));
            }
        }
        variants.push((condition, conditioned(condition, vals), size));
    }
    variants.extend([
        (
            "a delete",
            base().chain([TransactWriteItem::Delete { target: target(None), key: other() }]).collect(),
            4_393_235,
        ),
        (
            "a check",
            base()
                .chain([TransactWriteItem::ConditionCheck {
                    target: target(Some("attribute_not_exists(pk)")),
                    key: other(),
                }])
                .collect(),
            4_393_259,
        ),
        (
            "a put with a condition",
            base()
                .chain([TransactWriteItem::Put { target: target(Some("attribute_not_exists(pk)")), item: other() }])
                .collect(),
            4_393_259,
        ),
    ]);
    for (variant, transact_items, size) in variants {
        let error = backend
            .transact_write_items(TransactWriteItemsInput { transact_items, ..Default::default() })
            .await
            .unwrap_err();
        assert_eq!(
            message(&error),
            format!("Transaction payload size cannot exceed 4MB. Payload Size: {size}"),
            "{variant}"
        );
    }
    let ten = (0..10).map(|sk| update("upd", sk, "SET filler = :v", Names::new(), values(&[(":v", filler.clone())])));
    backend
        .transact_write_items(TransactWriteItemsInput { transact_items: ten.collect(), ..Default::default() })
        .await
        .unwrap();
    // A standalone update is held to 400 KB by the item it makes: 9 bytes of key, 6 of name and the value
    // (sizes.update_charge_over_400kb in docs/parity). Before it reads the item, only by the values it writes.
    let update = |condition: Option<&str>, size: usize| {
        backend.update_item(UpdateItemInput {
            table_name: "big".into(),
            key: item([("pk", s("new")), ("sk", s("00"))]),
            update_expression: Some("SET filler = :v".into()),
            condition_expression: condition.map(Into::into),
            expression_attribute_values: values(&[(":v", s(&"c".repeat(size)))]),
            ..Default::default()
        })
    };
    update(None, 409_580).await.unwrap();
    update(None, 409_585).await.unwrap();
    let too_large = "Item size to update has exceeded the maximum allowed size";
    assert_eq!(message(&update(None, 409_586).await.unwrap_err()), too_large);
    let error = update(Some("attribute_not_exists(pk)"), 409_601).await.unwrap_err();
    assert_eq!(message(&error), too_large, "before the condition, which fails");
}

#[tokio::test]
async fn local_index_entries_count_toward_the_size_of_an_item() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity): an item and its
    // entries in the local indexes that hold it share the 400 KB limit; a transaction cancels
    // with it as the reason. by_rank (KEYS_ONLY) holds items with a rank; "all" holds them all.
    let backend = MemoryBackend::default();
    let mut input = table_input("items");
    input.local_secondary_indexes.push(LocalSecondaryIndex {
        index_name: "all".into(),
        key_schema: keys("pk", Some("rank")),
        projection: Projection::all(),
    });
    backend.create_table(input).await.unwrap();
    wait_until_active(&backend, "items").await;
    let sized = |sk: i64, kb: usize, rank: bool| {
        let mut item = item([("pk", s("a")), ("sk", n(sk)), ("filler", s(&"f".repeat(kb * 1024)))]);
        if rank {
            item.insert("rank".into(), n(1));
        }
        item
    };
    put(&backend, sized(1, 190, true)).await;
    put(&backend, sized(2, 300, false)).await; // in no local index
    let put_input = |item: Item| PutItemInput { table_name: "items".into(), item, ..Default::default() };
    let error = backend.put_item(put_input(sized(3, 210, true))).await.unwrap_err();
    assert_eq!(message(&error), "Item size has exceeded the maximum allowed size");
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            update_expression: Some("SET more = :v".into()),
            expression_attribute_values: values(&[(":v", s(&"m".repeat(20 * 1024)))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "Item size to update has exceeded the maximum allowed size");
    let error = backend
        .transact_write_items(TransactWriteItemsInput {
            transact_items: vec![TransactWriteItem::Put {
                target: TransactTarget { table_name: "items".into(), ..Default::default() },
                item: sized(3, 210, true),
            }],
            ..Default::default()
        })
        .await
        .unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.code, "TransactionCanceledException");
    let reason = &service.cancellation_reasons[0];
    assert_eq!(
        (reason.code.as_str(), reason.message.as_deref()),
        ("ValidationError", Some("Item size has exceeded the maximum allowed size"))
    );
}

#[tokio::test]
async fn transactional_reads_return_at_most_4_mb() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity).
    let backend = backend_with_table().await;
    for sk in 0..11 {
        put(&backend, item([("pk", s("big")), ("sk", n(sk)), ("filler", s(&"f".repeat(390 * 1024)))])).await;
    }
    let get = |count: i64| TransactGetItemsInput {
        transact_items: (0..count)
            .map(|sk| TransactGet {
                table_name: "items".into(),
                key: item([("pk", s("big")), ("sk", n(sk))]),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(backend.transact_get_items(get(10)).await.unwrap().responses.len(), 10);
    let error = backend.transact_get_items(get(11)).await.unwrap_err();
    assert_eq!((code(&error), message(&error)), ("ValidationException", "Payload in response is too large.".into()));
}

fn statement(text: &str) -> ParameterizedStatement {
    ParameterizedStatement { statement: text.into(), ..Default::default() }
}

fn run(text: &str) -> ExecuteStatementInput {
    ExecuteStatementInput { statement: text.into(), ..Default::default() }
}

#[tokio::test]
async fn partiql_batches_refuse_mixed_and_repeated_items_and_return_old_items() {
    // Captured against DynamoDB by dynoxide-rs (src/actions/batch_execute_statement.rs,
    // tests/partiql_condition_failure_item.rs).
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("v", n(1))])).await;
    let batch =
        |statements: Vec<ParameterizedStatement>| BatchExecuteStatementInput { statements, ..Default::default() };
    let error = backend
        .batch_execute_statement(batch(vec![
            statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
            statement("INSERT INTO items VALUE {'pk': 'b', 'sk': 1}"),
        ]))
        .await
        .unwrap_err();
    assert_eq!(message(&error), "Read and write requests together in the same batch is not supported.");
    let error = backend
        .batch_execute_statement(batch(vec![
            statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
            statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
        ]))
        .await
        .unwrap_err();
    assert_eq!(message(&error), "Provided list of item keys contains duplicates");
    let failing = ParameterizedStatement {
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..statement("UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 1 AND v = 5")
    };
    let output = backend.batch_execute_statement(batch(vec![failing.clone()])).await.unwrap();
    let error = output.responses[0].error.as_ref().unwrap();
    assert_eq!(
        (error.code.as_str(), error.message.as_deref()),
        ("ConditionalCheckFailed", Some("The conditional request failed"))
    );
    assert_eq!(error.item.as_ref().unwrap()["v"], n(1), "the stored item, as ALL_OLD asks");
    let output = backend
        .batch_execute_statement(batch(vec![statement("UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 1 AND v = 5")]))
        .await
        .unwrap();
    assert!(output.responses[0].error.as_ref().unwrap().item.is_none());
    // Reads of a missing table, and reads without the full key.
    let output = backend
        .batch_execute_statement(BatchExecuteStatementInput {
            statements: vec![
                statement("SELECT * FROM missing WHERE pk = 'a'"),
                statement("SELECT * FROM items WHERE pk = 'a'"),
            ],
            return_consumed_capacity: ReturnConsumedCapacity::Total,
        })
        .await
        .unwrap();
    let error = output.responses[0].error.as_ref().unwrap();
    assert_eq!(
        (error.code.as_str(), error.message.as_deref()),
        ("ResourceNotFound", Some("Requested resource not found"))
    );
    let error = output.responses[1].error.as_ref().unwrap();
    assert_eq!(
        error.message.as_deref(),
        Some("Select statements within BatchExecuteStatement must specify the primary key in the where clause.")
    );
    assert_eq!(output.responses[1].table_name, None);
    // Each keyed read is charged on its table.
    let output = backend
        .batch_execute_statement(BatchExecuteStatementInput {
            statements: vec![
                statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
                statement("SELECT * FROM items WHERE pk = 'z' AND sk = 1"),
            ],
            return_consumed_capacity: ReturnConsumedCapacity::Total,
        })
        .await
        .unwrap();
    assert_eq!(output.consumed_capacity.iter().map(|report| report.capacity_units).collect::<Vec<_>>(), [1.0]);
}

#[tokio::test]
async fn partiql_transactions_follow_dynamodb_rules() {
    // Captured against DynamoDB by dynoxide-rs (src/actions/execute_transaction.rs).
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("v", n(1))])).await;
    let transaction = |statements: Vec<ParameterizedStatement>| ExecuteTransactionInput {
        transact_statements: statements,
        ..Default::default()
    };
    let refused =
        async |input: ExecuteTransactionInput| message(&backend.execute_transaction(input).await.unwrap_err());
    assert_eq!(
        refused(transaction(vec![statement("UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 1 RETURNING ALL NEW *")]))
            .await,
        "Validation failed in TransactStatements[0]: RETURNING clause is not supported in ExecuteTransaction."
    );
    assert_eq!(
        refused(transaction(vec![
            statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
            statement("INSERT INTO items VALUE {'pk': 'b', 'sk': 1}"),
        ]))
        .await,
        "ExecuteTransaction API does not support both read and write operations in the same request."
    );
    assert_eq!(
        refused(transaction(vec![
            statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1"),
            statement("SELECT * FROM items")
        ]))
        .await,
        "Validation failed in TransactStatements[1]: Select statements within ExecuteTransaction must specify the primary key in the where clause."
    );
    let token = "t".repeat(80);
    assert_eq!(
        refused(ExecuteTransactionInput {
            client_request_token: Some(token),
            ..transaction(vec![statement("INSERT INTO items VALUE {'pk': 'b', 'sk': 1}")])
        })
        .await,
        // DynamoDB quotes the token, which ServiceError leaves out.
        "1 validation error detected: (value left out) at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"
    );
    // A failed condition returns the stored item, as ALL_OLD asks.
    let failing = ParameterizedStatement {
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..statement("UPDATE items SET v = 2 WHERE pk = 'a' AND sk = 1 AND v = 5")
    };
    let error = backend.execute_transaction(transaction(vec![failing])).await.unwrap_err();
    let reasons = &error.as_service().unwrap().cancellation_reasons;
    assert_eq!(reasons[0].item.as_ref().unwrap()["v"], n(1));
    // A read transaction costs 2 units per 4 KB item, on the table.
    let output = backend
        .execute_transaction(ExecuteTransactionInput {
            return_consumed_capacity: ReturnConsumedCapacity::Total,
            ..transaction(vec![statement("SELECT * FROM items WHERE pk = 'a' AND sk = 1")])
        })
        .await
        .unwrap();
    assert_eq!(output.consumed_capacity[0].capacity_units, 2.0);
}

#[tokio::test]
async fn partiql_statements_are_refused_as_dynamodb_refuses_them() {
    // Captured against DynamoDB by dynoxide-rs (tests/partiql_*.rs), except the empty UPDATE.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("tags", AttributeValue::Ss(vec!["x".into()])), ("n", n(1))]))
        .await;
    let refused = async |text: &str| message(&backend.execute_statement(run(text)).await.unwrap_err());
    assert_eq!(
        refused("UPDATE items SET v = 1 WHERE pk = 'a' AND pk = 'b' AND sk = 1").await,
        "Multiple conditions on same key pk. Only single item Update/Insert/Delete are supported"
    );
    backend.execute_statement(run("UPDATE items SET v = 1 WHERE pk = 'a' AND pk = 'a' AND sk = 1")).await.unwrap();
    assert_eq!(
        refused("DELETE FROM items WHERE pk = 'a' AND sk = 1 RETURNING ALL NEW *").await,
        "Invalid returning clause: RETURNING ALL NEW *. Only RETURNING ALL OLD * is allowed in DELETE statements."
    );
    assert_eq!(
        refused("INSERT INTO items.by_status VALUE {'pk': 'b', 'sk': 1}").await,
        "FROM clause may only contain a single table name in data manipulation statements"
    );
    assert_eq!(
        refused("UPDATE items.by_status SET v = 1 WHERE pk = 'a' AND sk = 1").await,
        "This operation is not supported on an index"
    );
    assert_eq!(
        refused("DELETE FROM items.by_status WHERE pk = 'a' AND sk = 1").await,
        "This operation is not supported on an index"
    );
    assert_eq!(
        refused("UPDATE items WHERE pk = 'a' AND sk = 1").await,
        "Statement wasn't well formed, can't be processed: UPDATE requires at least one SET or REMOVE clause"
    );
    assert_eq!(
        refused("SELECT pk FROM \"items\" WHERE pk = 'a' AND EXISTS(tags)").await,
        "Unrecognized function: exists at 1:43:6"
    );
    let found =
        backend.execute_statement(run("SELECT * FROM items WHERE pk = 'a' AND attribute_exists(tags)")).await.unwrap();
    assert_eq!(found.items.len(), 1);
    let error = backend
        .execute_statement(ExecuteStatementInput { limit: Some(0), ..run("SELECT * FROM items") })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
    );
    // SET_ADD and SET_DELETE take the assigned attribute and a set.
    assert_eq!(
        refused("UPDATE \"items\" SET t = set_add(tags, <<'y'>>) WHERE pk = 'a' AND sk = 1").await,
        "The first argument to SET_ADD must equal the assignment value at 1:24:7"
    );
    assert_eq!(
        refused("UPDATE \"items\" SET n = set_add(n, 5) WHERE pk = 'a' AND sk = 1").await,
        "The second argument to SET_ADD must be a value with type SET at 1:32:1"
    );
    assert_eq!(
        refused("UPDATE \"items\" SET tags = set_delete(tags) WHERE pk = 'a' AND sk = 1").await,
        "SET_DELETE must have exactly two arguments at 1:27:10"
    );
    backend
        .execute_statement(run("UPDATE items SET tags = set_add(tags, <<'y'>>) WHERE pk = 'a' AND sk = 1"))
        .await
        .unwrap();
    // Negative numbers after keywords.
    for text in [
        "SELECT * FROM items WHERE pk = 'a' AND n BETWEEN -5 AND 5",
        "SELECT * FROM items WHERE pk = 'a' AND (n = 7 OR -3 < n)",
    ] {
        assert_eq!(backend.execute_statement(run(text)).await.unwrap().items.len(), 1, "{text}");
    }
}

#[tokio::test]
async fn partiql_capacity_follows_dynamodb() {
    // Captured against DynamoDB by dynoxide-rs (tests/partiql_index_consumed_capacity.rs).
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("status", s("open"))])).await;
    let with = |text: &str, mode| ExecuteStatementInput { return_consumed_capacity: mode, ..run(text) };
    let output = backend
        .execute_statement(with("SELECT * FROM items.by_status WHERE status = 'open'", ReturnConsumedCapacity::Indexes))
        .await
        .unwrap();
    let capacity = output.consumed_capacity.unwrap();
    assert_eq!(capacity.table.unwrap().capacity_units, 0.0);
    assert_eq!(capacity.global_secondary_indexes["by_status"].capacity_units, 0.5);
    let output = backend
        .execute_statement(with("DELETE FROM items WHERE pk = 'missing' AND sk = 1", ReturnConsumedCapacity::Total))
        .await
        .unwrap();
    assert_eq!(output.consumed_capacity.unwrap().capacity_units, 1.0, "a delete of a missing item costs a write");
    // A transaction doubles the table's write units, not the indexes'.
    let output = backend
        .execute_transaction(ExecuteTransactionInput {
            transact_statements: vec![statement("INSERT INTO items VALUE {'pk': 'b', 'sk': 1, 'status': 'open'}")],
            return_consumed_capacity: ReturnConsumedCapacity::Indexes,
            ..Default::default()
        })
        .await
        .unwrap();
    let capacity = &output.consumed_capacity[0];
    assert_eq!(capacity.table.unwrap().capacity_units, 2.0);
    assert_eq!(capacity.global_secondary_indexes["by_status"].capacity_units, 1.0);
    assert_eq!(capacity.capacity_units, 3.0);
}

#[tokio::test]
async fn placeholders_names_and_operands_are_refused_like_dynamodb() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity).
    let backend = backend_with_table().await;
    let key = || item([("pk", s("a")), ("sk", n(1))]);
    let get = |projection: &str, names: Names| GetItemInput {
        table_name: "items".into(),
        key: key(),
        projection_expression: Some(projection.into()),
        expression_attribute_names: names,
        ..Default::default()
    };
    let long = |sigil: char, size: usize| format!("{sigil}{}", "n".repeat(size - 1));
    backend.get_item(get(&long('#', 255), names(&[(&long('#', 255), "x")]))).await.unwrap();
    let error = backend.get_item(get(&long('#', 256), names(&[(&long('#', 256), "x")]))).await.unwrap_err();
    assert_eq!(
        message(&error),
        "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256"
    );
    let error = backend
        .query(query(&format!("pk = {}", long(':', 257)), values(&[(&long(':', 257), s("a"))])))
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; size of key: 257"
    );
    for projection in ["#a-b", "pk"] {
        let error = backend.get_item(get(projection, names(&[("#a-b", "x")]))).await.unwrap_err();
        assert_eq!(message(&error), "ExpressionAttributeNames contains invalid key: Syntax error; key: \"#a-b\"");
    }
    let error = backend.query(query("pk = :p", values(&[(":p", s("a")), (":a-b", s("a"))]))).await.unwrap_err();
    assert_eq!(message(&error), "ExpressionAttributeValues contains invalid key: Syntax error; key: \":a-b\"");
    backend.get_item(get("#_a, #A9", names(&[("#_a", "x"), ("#A9", "y")]))).await.unwrap();

    // Attribute names of 64 KB or more: in an item, inside the envelope of a PutItem; through a
    // placeholder, bare in a read and inside the envelope of a write.
    let named = |size: usize| item([("pk", s("names")), ("sk", n(size as i64)), (&"n".repeat(size), s("v"))]);
    put(&backend, named(65_535)).await;
    let error = backend
        .put_item(PutItemInput { table_name: "items".into(), item: named(65_536), ..Default::default() })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "1 validation error detected: Attribute name is too large, must be less than 65536 bytes"
    );
    let error = backend.get_item(get("#n", names(&[("#n", &"n".repeat(65_536))]))).await.unwrap_err();
    assert_eq!(message(&error), "Attribute name is too large, must be less than 65536 bytes for key #n");
    let map = AttributeValue::M(item([(&"n".repeat(65_536), s("v"))]));
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("names")), ("sk", n(1)), ("m", map)]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "1 validation error detected: Attribute name is too large, must be less than 65536 bytes"
    );
    backend.get_item(get("#n", names(&[("#n", &"n".repeat(65_535))]))).await.unwrap();

    // attribute_type with a path as the type.
    put(&backend, item([("pk", s("t")), ("sk", n(1)), ("a", s("x")), ("b", s("S"))])).await;
    const TYPES: &str =
        "{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}";
    let error = backend
        .query(QueryInput {
            filter_expression: Some("attribute_type(a, b)".into()),
            ..query("pk = :p", values(&[(":p", s("t"))]))
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        format!(
            "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: attribute_type, operand type: {TYPES}"
        )
    );
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: item([("pk", s("t")), ("sk", n(1))]),
            update_expression: Some("SET c = :c".into()),
            condition_expression: Some("attribute_type(a, b)".into()),
            expression_attribute_values: values(&[(":c", s("c"))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        format!(
            "1 validation error detected: Invalid ConditionExpression: Incorrect operand type for operator or function; operator or function: attribute_type, operand type: {TYPES}"
        )
    );
    // Single-item writes put their expression errors in the envelope; reads do not.
    for condition in ["attribute_exists(status)", "((a = :v))", "a = "] {
        let error = backend
            .delete_item(DeleteItemInput {
                table_name: "items".into(),
                key: key(),
                condition_expression: Some(condition.into()),
                expression_attribute_values: if condition.contains(":v") {
                    values(&[(":v", n(1))])
                } else {
                    Values::new()
                },
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(message(&error).starts_with("1 validation error detected: Invalid ConditionExpression: "), "{error}");
    }
    let error = backend.get_item(get("status", Names::new())).await.unwrap_err();
    assert!(message(&error).starts_with("Invalid ProjectionExpression: "), "{error}");
    // Placeholder errors and update path checks are in the envelope too (dynoxide-rs: every
    // parse-time error of a single-item write), in each of the three writes.
    let update = |expression: &str, names: Names, vals: Values| UpdateItemInput {
        table_name: "items".into(),
        key: key(),
        update_expression: Some(expression.into()),
        expression_attribute_names: names,
        expression_attribute_values: vals,
        ..Default::default()
    };
    for (input, expected) in [
        // Probe same-path-update of round 6 (eu-north-1, 2026-12-22).
        (
            update("SET a = :v, a = :v", Names::new(), values(&[(":v", n(1))])),
            "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]",
        ),
        (update("SET a = :v, a.b = :v", Names::new(), values(&[(":v", n(1))])), "Two document paths overlap"),
        (update("ADD a :v", Names::new(), values(&[(":v", s("x"))])), "Incorrect operand type"),
        (update("SET a = :v", names(&[("#a-b", "x")]), values(&[(":v", n(1))])), "Syntax error; key: \"#a-b\""),
        (update("SET a = :v", names(&[("#u", "x")]), values(&[(":v", n(1))])), "unused in expressions"),
        (
            update("SET a = :w", Names::new(), values(&[(":v", n(1))])),
            "attribute value used in expression is not defined",
        ),
    ] {
        let error = backend.update_item(input).await.unwrap_err();
        assert!(message(&error).starts_with("1 validation error detected: "), "{error}");
        assert!(message(&error).contains(expected), "{error}");
    }
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: key(),
            condition_expression: Some("attribute_not_exists(pk)".into()),
            expression_attribute_values: values(&[(":unused", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        message(&error).starts_with("1 validation error detected: Value provided in ExpressionAttributeValues unused"),
        "{error}"
    );
    let error = backend
        .delete_item(DeleteItemInput {
            table_name: "items".into(),
            key: key(),
            condition_expression: Some("attribute_exists(#n)".into()),
            expression_attribute_names: names(&[("#n", &"n".repeat(65_536))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "1 validation error detected: Attribute name is too large, must be less than 65536 bytes for key #n"
    );
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key(),
            update_expression: Some("SET sk = :v".into()),
            expression_attribute_values: values(&[(":v", n(2))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        message(&error).starts_with("One or more parameter values were invalid: Cannot update attribute sk"),
        "bare: {error}"
    );
}

#[tokio::test]
async fn read_transactions_of_a_missing_table_are_canceled() {
    // Measured against DynamoDB in eu-north-1 on 2026-10-31 (docs/parity).
    let backend = backend_with_table().await;
    let error = backend
        .execute_transaction(ExecuteTransactionInput {
            transact_statements: vec![
                ParameterizedStatement {
                    statement: "SELECT * FROM items WHERE pk = 'a' AND sk = 1".into(),
                    ..Default::default()
                },
                ParameterizedStatement {
                    statement: "SELECT * FROM missing WHERE pk = 'a' AND sk = 1".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.code, "TransactionCanceledException");
    assert_eq!(
        service.message,
        "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ResourceNotFound]"
    );
    let reasons: Vec<_> =
        service.cancellation_reasons.iter().map(|reason| (reason.code.as_str(), reason.message.as_deref())).collect();
    assert_eq!(reasons, [("None", None), ("ResourceNotFound", Some("Requested resource not found"))]);
}

#[tokio::test]
async fn names_values_and_messages_follow_dynamodb() {
    let backend = backend_with_table().await;
    // Empty attribute names (captured against DynamoDB by dynoxide-rs, src/empty_names.rs: in the
    // request-validation envelope of a PutItem).
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1)), ("", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "1 validation error detected: Empty attribute name");
    let nested = AttributeValue::M(item([("", n(1))]));
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: item([("pk", s("a")), ("sk", n(1)), ("m", nested)]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "1 validation error detected: Empty attribute name");
    let error = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            projection_expression: Some("#e".into()),
            expression_attribute_names: names(&[("#e", "")]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(message(&error), "ExpressionAttributeNames contains invalid value: Empty attribute name for key #e");
    // contains() of a path in itself.
    let error = backend
        .scan(ScanInput {
            table_name: "items".into(),
            filter_expression: Some("contains(a, a)".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "Invalid FilterExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: contains, first operand: [a]"
    );
    // An update that makes an item too large, and an update to an empty index key.
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;
    let update = |expression: &str, value: AttributeValue| UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", s("a")), ("sk", n(1))]),
        update_expression: Some(expression.into()),
        expression_attribute_names: names(if expression.contains("#b") {
            &[("#a", "status"), ("#b", "blob")]
        } else {
            &[("#a", "status")]
        }),
        expression_attribute_values: values(&[(":v", value)]),
        ..Default::default()
    };
    let error = backend.update_item(update("SET #b = :v REMOVE #a", s(&"x".repeat(400 * 1024)))).await.unwrap_err();
    assert_eq!(message(&error), "Item size to update has exceeded the maximum allowed size");
    let error = backend.update_item(update("SET #a = :v", s(""))).await.unwrap_err();
    assert_eq!(
        message(&error),
        "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value."
    );
}

#[tokio::test]
async fn clear_empties_the_tables_and_keeps_their_definitions() {
    let backend = backend_with_table().await;
    seed_query_data(&backend).await;
    backend
        .update_time_to_live(UpdateTimeToLiveInput {
            table_name: "items".into(),
            attribute_name: "expires".into(),
            enabled: true,
        })
        .await
        .unwrap();
    backend.create_backup("items", "before").await.unwrap();
    backend
        .inject_fault(Fault { operation: None, table: None, kind: FaultKind::Unprocessed, times: Some(5), after: 0 })
        .unwrap();
    backend.clear();
    let description = backend.describe_table("items").await.unwrap();
    assert_eq!(description.table_status, TableStatus::Active);
    assert_eq!(description.item_count, 0);
    assert_eq!(description.global_secondary_indexes.len(), 1, "the indexes stay");
    assert!(backend.query(query("pk = :p", values(&[(":p", s("p"))]))).await.unwrap().items.is_empty());
    let by_status =
        QueryInput { index_name: Some("by_status".into()), ..query("#s = :s", values(&[(":s", s("even"))])) };
    let by_status = QueryInput { expression_attribute_names: names(&[("#s", "status")]), ..by_status };
    assert!(backend.query(by_status.clone()).await.unwrap().items.is_empty(), "and so do their entries");
    assert!(backend.list_backups(ListBackupsInput::default()).await.unwrap().backups.is_empty());
    let ttl = backend.describe_time_to_live("items").await.unwrap();
    assert_eq!(ttl.attribute_name.as_deref(), Some("expires"), "Time to Live stays enabled");
    // The faults are gone, and the table takes items again.
    seed_query_data(&backend).await;
    assert_eq!(backend.query(by_status).await.unwrap().items.len(), 5);
}

#[tokio::test]
async fn tables_created_at_once_are_active_with_their_ttl() {
    let backend = MemoryBackend::default();
    let description = backend.create_table_active(table_input("items"), Some("expires".into())).unwrap();
    assert_eq!(description.table_status, TableStatus::Active);
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!(described.table_status, TableStatus::Active, "not CREATING first");
    assert!(described.global_secondary_indexes.iter().all(|index| index.index_status == Some(IndexStatus::Active)));
    assert_eq!(backend.describe_time_to_live("items").await.unwrap().attribute_name.as_deref(), Some("expires"));
    put(&backend, item([("pk", s("p")), ("sk", n(1))])).await;
    let again = backend.create_table_active(table_input("items"), None).unwrap_err();
    assert_eq!(code(&again), "ResourceInUseException");
    let mut bad = table_input("bad");
    bad.key_schema = keys("missing", None);
    assert_eq!(code(&backend.create_table_active(bad, None).unwrap_err()), "ValidationException");
    assert_eq!(
        code(&backend.create_table_active(table_input("x2"), Some(String::new())).unwrap_err()),
        "ValidationException"
    );
}

#[tokio::test]
async fn time_to_live_changes_once_an_hour() {
    // "It can take up to one hour for the change to fully process. You can't make any further
    // UpdateTimeToLive calls for the same table during this one hour duration" (DynamoDB API
    // reference); the message is the one MiniStack 1.6.1 answers with.
    let backend = backend_with_table().await;
    let ttl =
        |enabled: bool| UpdateTimeToLiveInput { table_name: "items".into(), enabled, attribute_name: "expires".into() };
    backend.update_time_to_live(ttl(true)).await.unwrap();
    let error = backend.update_time_to_live(ttl(false)).await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        ("ValidationException", "Time to live has been modified multiple times within a fixed interval".into())
    );
    assert_eq!(backend.describe_time_to_live("items").await.unwrap().status, TimeToLiveStatus::Enabled);
    backend.with_table("items", |table| table.ttl_changed_at = table.ttl_changed_at.map(|at| at - 3_599.0));
    assert!(backend.update_time_to_live(ttl(false)).await.is_err(), "not quite an hour");
    backend.with_table("items", |table| table.ttl_changed_at = table.ttl_changed_at.map(|at| at - 2.0));
    backend.update_time_to_live(ttl(false)).await.unwrap();
    assert_eq!(backend.describe_time_to_live("items").await.unwrap().status, TimeToLiveStatus::Disabled);
}

#[tokio::test]
async fn delete_table_waits_for_the_table_and_its_indexes() {
    // Measured in eu-north-1 on 2026-12-23, round 4: del-creating, del-index-creating and
    // del-index-backfilling.
    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    let error = backend.delete_table("items").await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        (
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Table is being created: items".into()
        )
    );
    wait_until_active(&backend, "items").await;
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            attribute_definitions: vec![definition("email", ScalarType::S)],
            global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
                index_name: "by_email".into(),
                key_schema: keys("email", None),
                projection: Projection::all(),
                provisioned_throughput: None,
                on_demand_throughput: None,
            })],
            ..Default::default()
        })
        .await
        .unwrap();
    let error = backend.delete_table("items").await.unwrap_err();
    assert_eq!(
        (code(&error), message(&error)),
        (
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Cannot delete table while indexes are being created, updated, or deleted.".into()
        )
    );
    wait_until_active(&backend, "items").await;
    assert_eq!(backend.delete_table("items").await.unwrap().table_status, TableStatus::Deleting);
}

#[tokio::test]
async fn a_restore_right_after_enabling_recovery_takes_the_current_time() {
    // Measured in eu-north-1 on 2026-12-23, round 4, pitr-window and pitr-now: 20 s after enabling
    // recovery, the earliest and latest restorable times are when it was enabled, and a restore at
    // the current time is taken.
    let backend = backend_with_table().await;
    let at = 1_900_000_000.0;
    backend.set_time(Some(at));
    backend.update_continuous_backups("items", true, None).await.unwrap();
    backend.advance_time(10.0);
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;
    backend.advance_time(10.0);
    let state = backend.describe_continuous_backups("items").await.unwrap();
    assert_eq!((state.earliest_restorable_date_time, state.latest_restorable_date_time), (Some(at), Some(at)));
    let restore = |target: &str, at: f64| RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: target.into(),
        use_latest_restorable_time: false,
        restore_date_time: Some(at),
        overrides: RestoreOverrides::default(),
    };
    let restored = backend.restore_table_to_point_in_time(restore("now", at + 20.0)).await.unwrap();
    assert_eq!(restored.item_count, 1);
    for outside in [at - 1.0, at + 21.0] {
        let error = backend.restore_table_to_point_in_time(restore("outside", outside)).await.unwrap_err();
        assert_eq!(code(&error), "InvalidRestoreTimeException");
    }
}

#[tokio::test]
async fn point_in_time_restores_read_the_history_up_to_five_minutes_ago() {
    // The earliest restorable time is when recovery was enabled (or the start of its period), the
    // latest "typically five minutes before the current time" (DynamoDB developer guide), and a
    // restore reads the items as they were then.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("before")), ("sk", n(1))])).await;
    backend.update_continuous_backups("items", true, Some(1)).await.unwrap();
    let state = backend.describe_continuous_backups("items").await.unwrap();
    let (earliest, latest) = (state.earliest_restorable_date_time.unwrap(), state.latest_restorable_date_time.unwrap());
    assert_eq!(earliest, latest, "the latest is not before the earliest");
    assert_eq!(earliest, earliest.floor(), "whole seconds");

    put(&backend, item([("pk", s("ten-minutes-ago")), ("sk", n(1))])).await;
    backend
        .delete_item(DeleteItemInput {
            table_name: "items".into(),
            key: item([("pk", s("before")), ("sk", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap();
    backend.with_table("items", |table| table.pitr.as_mut().unwrap().backdate(600.0));
    put(&backend, item([("pk", s("just-now")), ("sk", n(1))])).await;
    let state = backend.describe_continuous_backups("items").await.unwrap();
    let (earliest, latest) = (state.earliest_restorable_date_time.unwrap(), state.latest_restorable_date_time.unwrap());
    let now = backend.time();
    assert!((now - 302.0..=now - 299.0).contains(&latest), "{latest} vs {now}");
    assert!((now - 602.0..=now - 599.0).contains(&earliest), "{earliest} vs {now}");

    let restore = |target: &str, at: Option<f64>| RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: target.into(),
        use_latest_restorable_time: at.is_none(),
        restore_date_time: at,
        overrides: RestoreOverrides::default(),
    };
    let contents = |table: &'static str| {
        let backend = backend.clone();
        async move {
            wait_until_active(&backend, table).await;
            let output = backend.scan(ScanInput { table_name: table.into(), ..Default::default() }).await.unwrap();
            let mut keys: Vec<_> = output.items.iter().map(|item| item["pk"].clone()).collect();
            keys.sort_by_key(|key| format!("{key:?}"));
            keys
        }
    };
    backend.restore_table_to_point_in_time(restore("latest", None)).await.unwrap();
    assert_eq!(contents("latest").await, [s("ten-minutes-ago")], "not the write of the last five minutes");
    backend.restore_table_to_point_in_time(restore("earliest", Some(earliest))).await.unwrap();
    assert_eq!(contents("earliest").await, [s("before")]);
    // The current time is taken too, five minutes after the latest restorable one (measured in
    // eu-north-1 on 2026-12-23, round 8, pitr8-now), and nothing later (pitr8-future, pitr8-before).
    backend.restore_table_to_point_in_time(restore("current", Some(now))).await.unwrap();
    assert_eq!(contents("current").await, [s("just-now"), s("ten-minutes-ago")]);
    for at in [earliest - 1.0, now + 3600.0] {
        let error = backend.restore_table_to_point_in_time(restore("outside", Some(at))).await.unwrap_err();
        assert_eq!(code(&error), "InvalidRestoreTimeException");
        assert!(message(&error).contains("must be within EarliestRestorableDateTime"), "{}", message(&error));
    }
}

#[tokio::test]
async fn conditions_refuse_a_first_operand_the_remaining_operands_name_again() {
    // DynamoDB refuses a comparison or function whose first operand, a path, is among its remaining
    // operands, before it reads an item: measured against DynamoDB Local (LocalStack 2026.3.0) for
    // every comparator, IN, BETWEEN, begins_with, contains and attribute_type, also inside AND/OR/NOT
    // and with two placeholders of the same name. size(a) is no path here.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("a", s("x")), ("b", s("y"))])).await;
    let refused = [
        ("a = a", "=", "[a]"),
        ("a <> a", "<>", "[a]"),
        ("a < a", "<", "[a]"),
        ("m.x >= m.x", ">=", "[m, x]"),
        ("l[0] = l[0]", "=", "[l, [0]]"),
        ("q = q", "=", "[q]"),
        ("#a = #b", "=", "[a]"),
        ("a IN (b, a)", "IN", "[a]"),
        ("a BETWEEN b AND a", "BETWEEN", "[a]"),
        ("begins_with(a, a)", "begins_with", "[a]"),
        ("contains(a, a)", "contains", "[a]"),
        ("attribute_type(a, a)", "attribute_type", "[a]"),
        ("b = a OR NOT (a = a)", "=", "[a]"),
    ];
    for (expression, operator, operand) in refused {
        let error = backend
            .scan(ScanInput {
                table_name: "items".into(),
                filter_expression: Some(expression.into()),
                expression_attribute_names: names(if expression.contains('#') {
                    &[("#a", "a"), ("#b", "a")]
                } else {
                    &[]
                }),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(
            message(&error),
            format!(
                "Invalid FilterExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: {operator}, first operand: {operand}"
            ),
            "{expression}"
        );
        let error = backend
            .put_item(PutItemInput {
                table_name: "items".into(),
                item: item([("pk", s("a")), ("sk", n(1))]),
                condition_expression: Some(expression.into()),
                expression_attribute_names: names(if expression.contains('#') {
                    &[("#a", "a"), ("#b", "a")]
                } else {
                    &[]
                }),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(code(&error), "ValidationException", "{expression}");
        assert!(
            message(&error).contains("Invalid ConditionExpression: The first operand must be distinct"),
            "{expression}"
        );
    }
    for expression in ["size(a) = size(a)", "a = size(a)", "size(a) = a", "m.x = m", "a = b", "a IN (b, size(a))"] {
        backend
            .scan(ScanInput {
                table_name: "items".into(),
                filter_expression: Some(expression.into()),
                ..Default::default()
            })
            .await
            .unwrap_or_else(|error| panic!("{expression}: {error}"));
    }
}

#[tokio::test]
async fn remove_and_delete_refuse_a_path_whose_parent_is_missing() {
    // REMOVE and DELETE of a missing attribute change nothing, but a nested path whose parent does
    // not exist (or is no map, or no list) is invalid; of an item that does not exist, REMOVE
    // changes nothing and is taken. Measured in eu-north-1 on 2026-12-22, round 6:
    // remove-missing-parent, delete-missing-parent, remove-missing-member, remove-missing-item.
    let backend = backend_with_table().await;
    let key = item([("pk", s("a")), ("sk", n(1))]);
    let stored = item([
        ("pk", s("a")),
        ("sk", n(1)),
        ("m", AttributeValue::M(item([("x", AttributeValue::M(item([("y", n(1))])))]))),
        ("l", AttributeValue::L(vec![n(1), n(2)])),
    ]);
    put(&backend, stored.clone()).await;
    let update = |expression: &str| UpdateItemInput {
        table_name: "items".into(),
        key: key.clone(),
        update_expression: Some(expression.into()),
        expression_attribute_values: if expression.contains(":s") {
            values(&[(":s", AttributeValue::Ss(vec!["a".into()]))])
        } else {
            Values::default()
        },
        ..Default::default()
    };
    for expression in
        ["REMOVE q.x", "REMOVE q[0]", "REMOVE m.q.z", "REMOVE l[5].x", "REMOVE m.x.y, q.z", "DELETE q.x :s"]
    {
        let error = backend.update_item(update(expression)).await.unwrap_err();
        assert_eq!(
            message(&error),
            "The document path provided in the update expression is invalid for update",
            "{expression}"
        );
    }
    for expression in ["REMOVE m.x.z", "REMOVE m.q", "REMOVE l[5]", "REMOVE q", "DELETE m.q :s", "DELETE q :s"] {
        backend.update_item(update(expression)).await.unwrap_or_else(|error| panic!("{expression}: {error}"));
    }
    let output =
        backend.get_item(GetItemInput { table_name: "items".into(), key: key.clone(), ..Default::default() }).await;
    assert_eq!(output.unwrap().item, Some(stored), "nothing changed");
    // On an item that does not exist.
    let missing = item([("pk", s("b")), ("sk", n(1))]);
    backend.update_item(UpdateItemInput { key: missing.clone(), ..update("REMOVE q.x") }).await.unwrap();
    let output =
        backend.get_item(GetItemInput { table_name: "items".into(), key: missing, ..Default::default() }).await;
    assert_eq!(output.unwrap().item, None, "no item added");
}

#[tokio::test]
async fn paths_into_key_attributes_are_refused() {
    // Key attributes are scalars: DynamoDB refuses a path into one of the table's (`pk.x`) in a
    // projection, a condition, a filter or an update before it reads an item, and a path into an
    // index key (`rank[0]`) in a condition or update, naming both `Key` (`IndexKey` in a function of
    // an update). A read of the table takes a path into an index key, which matches nothing; a read
    // of the index refuses it. A transaction cancels for either, with a ValidationError reason
    // that names an index key `IndexKey`. Measured in eu-north-1 on 2026-12-22 and 2026-12-23, rounds 6
    // (keypath-*) and 7 (gk-*, lk-*, pk-check, tx-pk-update-*); MiniStack 1.6.4 reads such paths as
    // missing.
    let backend = backend_with_table().await;
    let key = item([("pk", s("a")), ("sk", n(1))]);
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("status", s("new")), ("rank", n(2))])).await;
    let refused = |error: Error, label: &str, name: &str| {
        assert_eq!(
            message(&error),
            format!(
                "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: {label}: {name}"
            )
        );
    };
    let get = |projection: &str| GetItemInput {
        table_name: "items".into(),
        key: key.clone(),
        projection_expression: Some(projection.into()),
        expression_attribute_names: names(if projection.contains("#s") { &[("#s", "status")] } else { &[] }),
        ..Default::default()
    };
    refused(backend.get_item(get("pk.x")).await.unwrap_err(), "Key", "pk");
    refused(backend.get_item(get("a, sk[0]")).await.unwrap_err(), "Key", "sk");
    // keypath-index-projection: `gk[0]` is taken, and the item it matches nothing of is empty.
    assert_eq!(backend.get_item(get("#s.x")).await.unwrap().item, Some(Item::new()));
    let error = backend
        .put_item(PutItemInput {
            table_name: "items".into(),
            item: key.clone(),
            condition_expression: Some("size(#r[0]) > :v".into()),
            expression_attribute_names: names(&[("#r", "rank")]),
            expression_attribute_values: values(&[(":v", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "rank");
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key.clone(),
            update_expression: Some("SET a = pk[0]".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "pk");
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key.clone(),
            update_expression: Some("REMOVE #s.x".into()),
            expression_attribute_names: names(&[("#s", "status")]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "status");
    // A condition of an update without an update expression.
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key.clone(),
            condition_expression: Some("attribute_exists(pk.x)".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "pk");
    let error = backend
        .scan(ScanInput {
            table_name: "items".into(),
            filter_expression: Some("attribute_exists(pk.x)".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "pk");
    let mut query_input = query("pk = :p", values(&[(":p", s("a"))]));
    query_input.filter_expression = Some("attribute_exists(sk[0])".into());
    refused(backend.query(query_input).await.unwrap_err(), "Key", "sk");
    let error = backend
        .transact_get_items(TransactGetItemsInput {
            transact_items: vec![TransactGet {
                table_name: "items".into(),
                key: key.clone(),
                projection_expression: Some("pk.x".into()),
                expression_attribute_names: Names::default(),
            }],
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "Key", "pk");
    // keypath-transaction: a condition check of a path into an index key cancels the transaction.
    let check = |condition: &str| TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::ConditionCheck {
            target: TransactTarget {
                table_name: "items".into(),
                condition_expression: Some(condition.into()),
                expression_attribute_names: names(&[("#s", "status")]),
                ..Default::default()
            },
            key: key.clone(),
        }],
        ..Default::default()
    };
    let error = backend.transact_write_items(check("attribute_exists(#s.x)")).await.unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.kind, ErrorKind::TransactionCanceled);
    assert_eq!(service.cancellation_reasons[0].code, "ValidationError");
    assert_eq!(
        service.cancellation_reasons[0].message.as_deref(),
        Some(
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: IndexKey: status"
        )
    );
    // pk-check: so does a path into the table's key, as `Key`.
    let error =
        backend.transact_write_items(check("attribute_exists(pk.x) OR attribute_exists(#s)")).await.unwrap_err();
    assert_eq!(
        reasons(&error),
        [(
            "ValidationError".to_owned(),
            Some(
                "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk"
                    .to_owned()
            )
        )]
    );
    // gk-update-operand-function: a function of the update names the index key `IndexKey`.
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key.clone(),
            update_expression: Some("SET c = if_not_exists(#s.x, :one)".into()),
            expression_attribute_names: names(&[("#s", "status")]),
            expression_attribute_values: values(&[(":one", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    refused(error, "IndexKey", "status");
    // gk-query, gk-query-filter, gk-scan-filter: reads of the table take paths into an index key.
    let by_table = |filter: Option<&str>, projection: Option<&str>| QueryInput {
        filter_expression: filter.map(str::to_owned),
        projection_expression: projection.map(str::to_owned),
        ..query("pk = :p", values(&[(":p", s("a"))])).with_names(&[("#s", "status")])
    };
    assert_eq!(backend.query(by_table(None, Some("#s.x"))).await.unwrap().items, [Item::new()]);
    assert_eq!(backend.query(by_table(Some("attribute_exists(#s.x)"), None)).await.unwrap().count, 0);
    let scan = |index: Option<&str>, filter: Option<&str>, projection: Option<&str>| ScanInput {
        table_name: "items".into(),
        index_name: index.map(str::to_owned),
        filter_expression: filter.map(str::to_owned),
        projection_expression: projection.map(str::to_owned),
        expression_attribute_names: names(&[("#s", "status")]),
        ..Default::default()
    };
    let output = backend.scan(scan(None, Some("attribute_exists(#s[0])"), None)).await.unwrap();
    assert_eq!((output.count, output.scanned_count), (0, 1));
    // gk-scan-index, gk-scan-index-filter: reads of the index refuse them.
    let error = backend.scan(scan(Some("by_status"), None, Some("#s.x"))).await.unwrap_err();
    refused(error, "Key", "status");
    let error = backend.scan(scan(Some("by_status"), Some("attribute_exists(#s.x)"), None)).await.unwrap_err();
    refused(error, "Key", "status");
    // A key attribute as a whole, and paths into other attributes, are read as usual.
    backend.get_item(get("pk, #s, a.b, l[0]")).await.unwrap();
    // The same path as first and remaining operand is refused first.
    let error = backend
        .scan(ScanInput {
            table_name: "items".into(),
            filter_expression: Some("attribute_exists(pk.x) AND a = a".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(message(&error).contains("The first operand must be distinct"), "{error}");
}

/// A cancelled transaction's reasons as (code, message).
fn reasons(error: &Error) -> Vec<(String, Option<String>)> {
    let service = error.as_service().unwrap_or_else(|| panic!("{error}"));
    assert_eq!(service.kind, ErrorKind::TransactionCanceled, "{error}");
    service.cancellation_reasons.iter().map(|reason| (reason.code.clone(), reason.message.clone())).collect()
}

fn tx_target(condition: Option<&str>, vals: Values) -> TransactTarget {
    TransactTarget {
        table_name: "items".into(),
        condition_expression: condition.map(str::to_owned),
        expression_attribute_values: vals,
        ..Default::default()
    }
}

fn tx(transact_items: Vec<TransactWriteItem>) -> TransactWriteItemsInput {
    TransactWriteItemsInput { transact_items, ..Default::default() }
}

const STATUS_TYPE_MISMATCH: &str = "One or more parameter values were invalid: Type mismatch for Index Key status Expected: S Actual: N IndexName: by_status";
const STATUS_EMPTY_UPDATE: &str = "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value.";

#[tokio::test]
async fn updates_that_only_remove_add_no_item() {
    // An update of an item that does not exist that only removes attributes changes nothing: no
    // item is added and ALL_NEW returns none (measured in eu-north-1 on 2026-12-22, round 6,
    // remove-creates and remove-creates-get; DynamoDB Local adds the key-only item). DELETE is
    // taken alike, in transactions too (round 7, missing-* and tx-missing-*). An update without an
    // expression, or with a SET, still adds the item.
    let backend = backend_with_table().await;
    let get = |pk: &str| {
        let backend = backend.clone();
        let key = item([("pk", s(pk)), ("sk", n(1))]);
        async move {
            backend.get_item(GetItemInput { table_name: "items".into(), key, ..Default::default() }).await.unwrap().item
        }
    };
    for (pk, expression) in [("r", "REMOVE a"), ("d", "DELETE tags :t"), ("rd", "REMOVE a, q.x DELETE tags :t")] {
        let output = backend
            .update_item(UpdateItemInput {
                table_name: "items".into(),
                key: item([("pk", s(pk)), ("sk", n(1))]),
                update_expression: Some(expression.into()),
                expression_attribute_values: if expression.contains(":t") {
                    values(&[(":t", AttributeValue::Ss(vec!["x".into()]))])
                } else {
                    Values::new()
                },
                return_values: ReturnValues::AllNew,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(output.attributes, None, "{expression}");
        assert_eq!(get(pk).await, None, "{expression}");
    }
    backend
        .transact_write_items(tx(vec![TransactWriteItem::Update {
            target: tx_target(None, Values::new()),
            key: item([("pk", s("t")), ("sk", n(1))]),
            update_expression: "REMOVE a".into(),
        }]))
        .await
        .unwrap();
    assert_eq!(get("t").await, None);
    backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: item([("pk", s("k")), ("sk", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(get("k").await, Some(item([("pk", s("k")), ("sk", n(1))])), "no expression: the key-only item");
    backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: item([("pk", s("rs")), ("sk", n(1))]),
            update_expression: Some("REMOVE a SET b = :v".into()),
            expression_attribute_values: values(&[(":v", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(get("rs").await, Some(item([("pk", s("rs")), ("sk", n(1)), ("b", n(1))])));
    // A key over its limit is refused all the same.
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: item([("pk", s(&"k".repeat(3000))), ("sk", n(1))]),
            update_expression: Some("REMOVE a".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(code(&error), "ValidationException", "{error}");
    // missing-remove-nested-set: beside a SET, a REMOVE of a path whose parent is missing is
    // refused, and in a transaction a reason (tx-missing-remove-nested-set).
    let expression = "SET b = :v REMOVE a.x";
    let key = item([("pk", s("rn")), ("sk", n(1))]);
    let error = backend
        .update_item(UpdateItemInput {
            table_name: "items".into(),
            key: key.clone(),
            update_expression: Some(expression.into()),
            expression_attribute_values: values(&[(":v", n(1))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    let invalid_path = "The document path provided in the update expression is invalid for update";
    assert_eq!((code(&error), message(&error)), ("ValidationException", invalid_path.into()));
    let error = backend
        .transact_write_items(tx(vec![TransactWriteItem::Update {
            target: tx_target(None, values(&[(":v", n(1))])),
            key,
            update_expression: expression.into(),
        }]))
        .await
        .unwrap_err();
    assert_eq!(reasons(&error), [("ValidationError".to_owned(), Some(invalid_path.to_owned()))]);
    assert_eq!(get("rn").await, None);
}

#[tokio::test]
async fn transact_get_items_returns_no_item_for_a_projection_that_matches_nothing() {
    // Measured in eu-north-1 on 2026-12-22, round 6, tget-empty-projection: {"Responses": [{}]}.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("a", s("x"))])).await;
    let get = |projection: &str| TransactGet {
        table_name: "items".into(),
        key: item([("pk", s("a")), ("sk", n(1))]),
        projection_expression: Some(projection.into()),
        expression_attribute_names: Names::default(),
    };
    let output = backend
        .transact_get_items(TransactGetItemsInput { transact_items: vec![get("q")], ..Default::default() })
        .await
        .unwrap();
    assert_eq!(output.responses, [None]);
    let output = backend
        .transact_get_items(TransactGetItemsInput { transact_items: vec![get("a")], ..Default::default() })
        .await;
    assert_eq!(output.unwrap().responses, [Some(item([("a", s("x"))]))]);
    // GetItem returns an empty item.
    let output = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            projection_expression: Some("q".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(output.item, Some(Item::new()));
}

#[tokio::test]
async fn identical_paths_overlap() {
    // Measured in eu-north-1 on 2026-12-22, round 6, same-path-projection (bare) and
    // same-path-update (in the envelope).
    let backend = backend_with_table().await;
    let error = backend
        .get_item(GetItemInput {
            table_name: "items".into(),
            key: item([("pk", s("a")), ("sk", n(1))]),
            projection_expression: Some("a, a".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        message(&error),
        "Invalid ProjectionExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]"
    );
}

#[tokio::test]
async fn transactions_place_validation_errors_as_dynamodb_does() {
    // Measured in eu-north-1 on 2026-12-22, round 6 (each probe named below).
    let backend = backend_with_table().await;
    let key = item([("pk", s("x")), ("sk", n(1))]);
    put(&backend, item([("pk", s("x")), ("sk", n(1)), ("a", s("s")), ("status", s("g"))])).await;
    let fails = || values(&[(":w", s("")), (":v", n(1))]);
    let update = |expression: &str, condition: Option<&str>, vals: Values| TransactWriteItem::Update {
        target: TransactTarget {
            expression_attribute_names: if expression.contains("#s") {
                names(&[("#s", "status")])
            } else {
                Names::new()
            },
            ..tx_target(condition, vals)
        },
        key: key.clone(),
        update_expression: expression.into(),
    };
    let reason = |code: &str, message: &str| (code.to_owned(), Some(message.to_owned()));
    let condition_failed = reason("ConditionalCheckFailed", "The conditional request failed");

    // tx-index-key-type: a put of an index key of the wrong type cancels with a reason.
    let put_number = TransactWriteItem::Put {
        target: tx_target(None, Values::new()),
        item: item([("pk", s("z")), ("sk", n(1)), ("status", n(1))]),
    };
    let error = backend.transact_write_items(tx(vec![put_number.clone()])).await.unwrap_err();
    assert_eq!(reasons(&error), [reason("ValidationError", STATUS_TYPE_MISMATCH)]);

    // tx-index-key-type-condition: an update to the wrong type cancels with that reason, before
    // its failing condition.
    let error =
        backend.transact_write_items(tx(vec![update("SET #s = :v", Some("a = :w"), fails())])).await.unwrap_err();
    assert_eq!(reasons(&error), [reason("ValidationError", STATUS_TYPE_MISMATCH)]);

    // tx-reasons-validation-condition: each action's own reason.
    let failing_put = TransactWriteItem::Put {
        target: tx_target(Some("a = :w"), values(&[(":w", s(""))])),
        item: item([("pk", s("u")), ("sk", n(1))]),
    };
    let error = backend
        .transact_write_items(tx(vec![update("SET #s = :v", None, values(&[(":v", n(1))])), failing_put.clone()]))
        .await
        .unwrap_err();
    assert_eq!(reasons(&error), [reason("ValidationError", STATUS_TYPE_MISMATCH), condition_failed.clone()]);

    // tx-index-key-empty, -condition, -condition-put, -condition-fails: an update of an index key
    // to "" refuses the whole request, whatever the conditions.
    let empty = || values(&[(":w", s("")), (":v", s(""))]);
    for items in [
        vec![update("SET #s = :v", None, values(&[(":v", s(""))]))],
        vec![update("SET #s = :v", Some("a = :w"), empty())],
        vec![
            update("SET #s = :v", Some("a = :w"), empty()),
            TransactWriteItem::Put {
                target: tx_target(None, Values::new()),
                item: item([("pk", s("u")), ("sk", n(1))]),
            },
        ],
        vec![failing_put.clone(), update("SET #s = :v", Some("a = :w"), empty())],
    ] {
        let error = backend.transact_write_items(tx(items)).await.unwrap_err();
        assert_eq!(code(&error), "ValidationException");
        assert_eq!(message(&error), STATUS_EMPTY_UPDATE);
    }

    // tx-gk-big-*: an index key over the key size limits cancels with a reason, before the
    // condition, in a put and in an update.
    let oversized = || values(&[(":w", s("")), (":v", s(&"g".repeat(2049)))]);
    let oversized_put = TransactWriteItem::Put {
        target: tx_target(Some("a = :w"), values(&[(":w", s(""))])),
        item: item([("pk", s("big")), ("sk", n(1)), ("status", s(&"g".repeat(2049)))]),
    };
    let too_large = "One or more parameter values were invalid: Size limit exceeded for Index Key status Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: by_status";
    for operation in [update("SET #s = :v", Some("a = :w"), oversized()), oversized_put] {
        let error = backend.transact_write_items(tx(vec![operation])).await.unwrap_err();
        assert_eq!(reasons(&error), [reason("ValidationError", too_large)]);
    }

    // Round 8, key-*: a table key over its size limit cancels with that reason, for every action, and
    // the conditions of the others are not looked at.
    let write_keys = |key: Item| {
        let target = |expression: Option<&str>, vals: Values| tx_target(expression, vals);
        [
            TransactWriteItem::Put { target: target(None, Values::new()), item: key.clone() },
            TransactWriteItem::Update {
                target: target(None, values(&[(":v", n(1))])),
                key: key.clone(),
                update_expression: "SET a = :v".into(),
            },
            TransactWriteItem::Delete { target: target(None, Values::new()), key: key.clone() },
            TransactWriteItem::ConditionCheck { target: target(Some("attribute_not_exists(pk)"), Values::new()), key },
        ]
    };
    let hash_too_large =
        "One or more parameter values were invalid: Size of hashkey has exceeded the maximum size limit of2048 bytes";
    let large_key = item([("pk", s(&"k".repeat(2049))), ("sk", n(1))]);
    for operation in write_keys(large_key.clone()) {
        let error = backend.transact_write_items(tx(vec![operation.clone()])).await.unwrap_err();
        assert_eq!(reasons(&error), [reason("ValidationError", hash_too_large)]);
        let error = backend.transact_write_items(tx(vec![failing_put.clone(), operation])).await.unwrap_err();
        assert_eq!(reasons(&error), [("None".to_owned(), None), reason("ValidationError", hash_too_large)]);
    }
    let get = |key: Item| TransactGetItemsInput {
        transact_items: vec![TransactGet { table_name: "items".into(), key, ..Default::default() }],
        ..Default::default()
    };
    let error = backend.transact_get_items(get(large_key)).await.unwrap_err();
    assert_eq!(reasons(&error), [reason("ValidationError", hash_too_large)]);
    // An empty one refuses the request as a whole.
    let empty_key = item([("pk", s("")), ("sk", n(1))]);
    let empty_value = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk";
    for operation in write_keys(empty_key.clone()) {
        let error = backend.transact_write_items(tx(vec![failing_put.clone(), operation])).await.unwrap_err();
        assert_eq!((code(&error), message(&error)), ("ValidationException", empty_value.into()));
    }
    let error = backend.transact_get_items(get(empty_key)).await.unwrap_err();
    assert_eq!((code(&error), message(&error)), ("ValidationException", empty_value.into()));

    // tx-put-key-type, tx-put-key-missing, tx-update-key-type, tx-update-key: what the table's key
    // refuses of an action is its reason.
    let put_item = |item: Item| TransactWriteItem::Put { target: tx_target(None, Values::new()), item };
    let wrong_key = TransactWriteItem::Update {
        target: tx_target(None, values(&[(":v", n(1))])),
        key: item([("pk", n(1)), ("sk", n(1))]),
        update_expression: "SET a = :v".into(),
    };
    for (operation, expected) in [
        (
            put_item(item([("pk", n(1)), ("sk", n(1))])),
            "One or more parameter values were invalid: Type mismatch for key pk expected: S actual: N",
        ),
        (put_item(item([("sk", n(1))])), "One or more parameter values were invalid: Missing the key pk in the item"),
        (wrong_key, "The provided key element does not match the schema"),
        (
            update("SET pk = :v", None, values(&[(":v", s("y"))])),
            "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key",
        ),
        // tx-pk-update-operand and tx-gk-update-operand.
        (
            update("SET c = pk.x", None, Values::new()),
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk",
        ),
        (
            update("SET c = #s.x", None, Values::new()),
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: IndexKey: status",
        ),
        // tx-plus-string, tx-append-to-string: an attribute of the wrong type.
        (
            update("SET c = a + :v", None, values(&[(":v", n(1))])),
            "An operand in the update expression has an incorrect data type",
        ),
        (
            update("SET a = list_append(a, :v)", None, values(&[(":v", AttributeValue::L(vec![]))])),
            "An operand in the update expression has an incorrect data type",
        ),
    ] {
        let error = backend.transact_write_items(tx(vec![operation])).await.unwrap_err();
        assert_eq!(reasons(&error), [reason("ValidationError", expected)]);
    }
    // tx-put-gk-empty and tx-same-path refuse the request.
    let error = backend
        .transact_write_items(tx(vec![put_item(item([("pk", s("e")), ("sk", n(1)), ("status", s(""))]))]))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "ValidationException");
    let error = backend
        .transact_write_items(tx(vec![update("SET a = :v, a = :v", None, values(&[(":v", n(1))]))]))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "ValidationException");

    // tx-remove-missing-parent and tx-precision: reasons.
    let error = backend.transact_write_items(tx(vec![update("REMOVE q.x", None, Values::new())])).await.unwrap_err();
    assert_eq!(
        reasons(&error),
        [reason("ValidationError", "The document path provided in the update expression is invalid for update")]
    );
    let big = values(&[(":a", n(1)), (":b", AttributeValue::N("1E+125".parse().unwrap()))]);
    let error = backend.transact_write_items(tx(vec![update("SET n = :a + :b", None, big)])).await.unwrap_err();
    assert_eq!(
        reasons(&error),
        [reason(
            "ValidationError",
            "Number overflow. Attempting to store a number with magnitude larger than supported range"
        )]
    );

    // tx-type-then-size: an item over 400 KB refuses the request before an earlier put's index
    // key type is reported.
    let large = TransactWriteItem::Put {
        target: tx_target(None, Values::new()),
        item: item([("pk", s("v2")), ("sk", n(1)), ("z", s(&"z".repeat(409_700)))]),
    };
    let error = backend.transact_write_items(tx(vec![put_number, large])).await.unwrap_err();
    assert_eq!(code(&error), "ValidationException");
    assert_eq!(message(&error), "Item size has exceeded the maximum allowed size");
    // Nothing was written.
    let output = backend.get_item(GetItemInput { table_name: "items".into(), key, ..Default::default() }).await;
    assert_eq!(output.unwrap().item.unwrap()["status"], s("g"));
}

#[tokio::test]
async fn a_cancelled_transaction_keeps_its_token() {
    // Measured in eu-north-1 on 2026-12-23, round 7: after a transaction cancelled for its condition,
    // the identical request with its token is evaluated anew (tok-same-again: cancelled again;
    // tok-holds-again: applied once the condition holds), and another request with that token is
    // refused, though nothing was written (tok-other-again).
    let backend = backend_with_table().await;
    let at = 1_900_000_000.0;
    backend.set_time(Some(at));
    let key = item([("pk", s("x")), ("sk", n(1))]);
    let account = |amount: i64| item([("pk", s("x")), ("sk", n(1)), ("amount", n(amount))]);
    put(&backend, account(1)).await;
    let withdraw = |amount: i64| TransactWriteItemsInput {
        client_request_token: Some("withdrawal-1".into()),
        ..tx(vec![TransactWriteItem::Update {
            target: tx_target(Some("amount >= :a"), values(&[(":a", n(amount))])),
            key: key.clone(),
            update_expression: "SET amount = amount - :a".into(),
        }])
    };
    let amount = || async {
        let output =
            backend.get_item(GetItemInput { table_name: "items".into(), key: key.clone(), ..Default::default() }).await;
        output.unwrap().item.unwrap()["amount"].clone()
    };
    let cancelled = [("ConditionalCheckFailed".to_owned(), Some("The conditional request failed".to_owned()))];
    let mismatch = |error: Error| {
        assert_eq!(
            (code(&error), message(&error)),
            (
                "IdempotentParameterMismatchException",
                "Specified idempotent token was used with different request parameters within the idempotency window"
                    .into()
            )
        );
    };
    assert_eq!(reasons(&backend.transact_write_items(withdraw(5)).await.unwrap_err()), cancelled);
    assert_eq!(reasons(&backend.transact_write_items(withdraw(5)).await.unwrap_err()), cancelled);
    mismatch(backend.transact_write_items(withdraw(1)).await.unwrap_err());
    assert_eq!(amount().await, n(1));
    put(&backend, account(7)).await;
    backend.advance_time(300.0);
    backend.transact_write_items(withdraw(5)).await.unwrap();
    assert_eq!(amount().await, n(2));
    // Applied: a repeat changes nothing, and another request is still refused.
    backend.transact_write_items(withdraw(5)).await.unwrap();
    assert_eq!(amount().await, n(2));
    mismatch(backend.transact_write_items(withdraw(1)).await.unwrap_err());
    // The token lasts ten minutes from the last request with it that was evaluated (round 8,
    // window-again: cancelled at 0 and 301 s, another request refused at 690 s; window-late), not from a
    // repeat that was answered without one (window-plain).
    backend.advance_time(400.0);
    backend.transact_write_items(withdraw(5)).await.unwrap();
    assert_eq!(amount().await, n(2));
    backend.advance_time(199.0);
    mismatch(backend.transact_write_items(withdraw(1)).await.unwrap_err());
    backend.advance_time(1.0);
    backend.transact_write_items(withdraw(1)).await.unwrap();
    assert_eq!(amount().await, n(1));

    // ExecuteTransaction does the same (round 8, tok8-partiql-*), and shares its tokens.
    let statement = |value: i64| ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement {
            statement: "UPDATE items SET note = ? WHERE pk = 'x' AND sk = 1 AND amount = 9".into(),
            parameters: vec![n(value)],
            ..Default::default()
        }],
        client_request_token: Some("statement-1".into()),
        ..Default::default()
    };
    assert_eq!(reasons(&backend.execute_transaction(statement(1)).await.unwrap_err()), cancelled);
    mismatch(backend.execute_transaction(statement(2)).await.unwrap_err());
    let write = TransactWriteItemsInput { client_request_token: Some("statement-1".into()), ..withdraw(1) };
    mismatch(backend.transact_write_items(write).await.unwrap_err());
    put(&backend, account(9)).await;
    backend.execute_transaction(statement(1)).await.unwrap();
    put(&backend, account(9)).await;
    backend.execute_transaction(statement(1)).await.unwrap();
    let output = backend.get_item(GetItemInput { table_name: "items".into(), key, ..Default::default() }).await;
    assert_eq!(output.unwrap().item, Some(account(9)), "the repeat wrote nothing");
}

#[tokio::test]
async fn an_injected_conflict_uses_the_token_of_its_transaction_and_a_throttle_does_not() {
    // Measured in eu-north-1 on 2026-12-23, round 8, tok8-conflict-*: another request with the token of a
    // transaction cancelled for a conflict is refused, and the identical one evaluated.
    let backend = backend_with_table().await;
    let conflict = |operation: &str| Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Error { code: "TransactionConflictException".into(), message: "ongoing".into() },
        times: Some(1),
        after: 0,
    };
    let key = item([("pk", s("x")), ("sk", n(1))]);
    let hits = || async {
        let input = GetItemInput { table_name: "items".into(), key: key.clone(), ..Default::default() };
        backend.get_item(input).await.unwrap().item.map(|item| item["hits"].clone())
    };
    let add = |amount: i64| TransactWriteItemsInput {
        client_request_token: Some("write".into()),
        ..tx(vec![TransactWriteItem::Update {
            target: tx_target(None, values(&[(":a", n(amount))])),
            key: key.clone(),
            update_expression: "ADD hits :a".into(),
        }])
    };
    let mismatch = "IdempotentParameterMismatchException";
    let conflicted = [("TransactionConflict".to_owned(), Some("ongoing".to_owned()))];
    backend.inject_fault(conflict("TransactWriteItems")).unwrap();
    assert_eq!(reasons(&backend.transact_write_items(add(1)).await.unwrap_err()), conflicted);
    assert_eq!(code(&backend.transact_write_items(add(5)).await.unwrap_err()), mismatch);
    backend.transact_write_items(add(1)).await.unwrap();
    assert_eq!(hits().await, Some(n(1)));
    // A conflict after it was applied does not make a repeat apply it again.
    backend.inject_fault(conflict("TransactWriteItems")).unwrap();
    backend.transact_write_items(add(1)).await.unwrap_err();
    backend.transact_write_items(add(1)).await.unwrap();
    assert_eq!(hits().await, Some(n(1)));

    // One that is throttled uses no token (measured on 2026-12-24, throttled_token in docs/parity).
    let throttled = Fault {
        kind: FaultKind::Error { code: "ProvisionedThroughputExceededException".into(), message: "slow down".into() },
        ..conflict("TransactWriteItems")
    };
    backend.inject_fault(throttled).unwrap();
    let with_token = |amount: i64| TransactWriteItemsInput { client_request_token: Some("t".into()), ..add(amount) };
    assert_eq!(
        code(&backend.transact_write_items(with_token(1)).await.unwrap_err()),
        "ProvisionedThroughputExceededException"
    );
    backend.transact_write_items(with_token(2)).await.unwrap();
    assert_eq!(hits().await, Some(n(3)));

    let statement = |value: i64| ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement {
            statement: "UPDATE items SET hits = ? WHERE pk = 'x' AND sk = 1".into(),
            parameters: vec![n(value)],
            ..Default::default()
        }],
        client_request_token: Some("statement".into()),
        ..Default::default()
    };
    backend.inject_fault(conflict("ExecuteTransaction")).unwrap();
    assert_eq!(reasons(&backend.execute_transaction(statement(7)).await.unwrap_err()), conflicted);
    assert_eq!(code(&backend.execute_transaction(statement(8)).await.unwrap_err()), mismatch);
    backend.execute_transaction(statement(7)).await.unwrap();
    assert_eq!(hits().await, Some(n(7)));
}

#[tokio::test]
async fn a_request_refused_for_its_own_content_uses_no_token() {
    // Measured in eu-north-1 on 2026-12-23, round 8: after a transaction cancelled for a table key of the
    // wrong type (tok8-reason-*) or refused as a whole (tok8-whole-*), another request with its token is
    // taken, and the first one is still answered for its key rather than for the token.
    let backend = backend_with_table().await;
    let put_item = |token: &str, item: Item| TransactWriteItemsInput {
        client_request_token: Some(token.into()),
        ..tx(vec![TransactWriteItem::Put { target: tx_target(None, Values::new()), item }])
    };
    let good = item([("pk", s("x")), ("sk", n(1))]);
    let wrong_type = put_item("reason", item([("pk", n(1)), ("sk", n(1))]));
    let mismatch = "One or more parameter values were invalid: Type mismatch for key pk expected: S actual: N";
    let reason = [("ValidationError".to_owned(), Some(mismatch.to_owned()))];
    assert_eq!(reasons(&backend.transact_write_items(wrong_type.clone()).await.unwrap_err()), reason);
    backend.transact_write_items(put_item("reason", good.clone())).await.unwrap();
    assert_eq!(reasons(&backend.transact_write_items(wrong_type).await.unwrap_err()), reason);

    let large = item([("pk", s("x")), ("sk", n(1)), ("z", s(&"z".repeat(410_000)))]);
    let error = backend.transact_write_items(put_item("whole", large)).await.unwrap_err();
    assert_eq!(message(&error), "Item size has exceeded the maximum allowed size");
    backend.transact_write_items(put_item("whole", good)).await.unwrap();
}

#[tokio::test]
async fn an_index_key_of_the_wrong_type_in_a_put_uses_no_token_and_an_operand_does() {
    // Measured in eu-north-1 on 2026-12-24 (tokens.reason_* in docs/parity).
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("text")), ("sk", n(1)), ("a", s("x"))])).await;
    let key = |partition: &str| item([("pk", s(partition)), ("sk", n(1))]);
    let send = |token: &str, operations: Vec<TransactWriteItem>| {
        backend.transact_write_items(TransactWriteItemsInput {
            client_request_token: Some(token.into()),
            ..tx(operations)
        })
    };
    let put_item = |item: Item, condition: Option<&str>| TransactWriteItem::Put {
        target: tx_target(condition, Values::new()),
        item,
    };
    let mut wrong = key("n");
    wrong.insert("status".into(), n(1));
    let wrong = || vec![put_item(wrong.clone(), None), put_item(key("other"), Some("attribute_exists(pk)"))];
    let mismatch = "One or more parameter values were invalid: Type mismatch for Index Key status Expected: S Actual: N IndexName: by_status";
    let failed = ("ConditionalCheckFailed".to_owned(), Some("The conditional request failed".to_owned()));
    let expected = [("ValidationError".to_owned(), Some(mismatch.to_owned())), failed];
    assert_eq!(reasons(&send("index", wrong()).await.unwrap_err()), expected);
    send("index", vec![put_item(key("x"), None)]).await.unwrap();
    assert_eq!(reasons(&send("index", wrong()).await.unwrap_err()), expected, "answered for its key, not its token");

    // The same of an update that sets the key (eu-north-1, 2026-12-25, tokens.reason_index_key_update*).
    let update = || {
        vec![TransactWriteItem::Update {
            target: TransactTarget {
                expression_attribute_names: Names::from([("#s".into(), "status".into())]),
                ..tx_target(None, values(&[(":one", n(1))]))
            },
            key: key("text"),
            update_expression: "SET #s = :one".into(),
        }]
    };
    assert_eq!(reasons(&send("update", update()).await.unwrap_err()), expected[..1]);
    send("update", vec![put_item(key("z"), None)]).await.unwrap();
    assert_eq!(reasons(&send("update", update()).await.unwrap_err()), expected[..1]);

    let operand = || {
        vec![TransactWriteItem::Update {
            target: tx_target(None, values(&[(":one", n(1))])),
            key: key("text"),
            update_expression: "SET c = a + :one".into(),
        }]
    };
    let incorrect = "An operand in the update expression has an incorrect data type".to_owned();
    let expected = [("ValidationError".to_owned(), Some(incorrect))];
    assert_eq!(reasons(&send("operand", operand()).await.unwrap_err()), expected);
    let error = send("operand", vec![put_item(key("y"), None)]).await.unwrap_err();
    assert_eq!(code(&error), "IdempotentParameterMismatchException");
    assert_eq!(reasons(&send("operand", operand()).await.unwrap_err()), expected);
}

#[tokio::test]
async fn an_empty_member_name_is_refused_wherever_a_value_is_sent() {
    // Measured in eu-north-1 on 2026-12-23, round 8, member-*.
    let backend = backend_with_table().await;
    let key = item([("pk", s("a")), ("sk", n(1))]);
    let nested = || AttributeValue::M(item([("", n(1))]));
    let with = |value: AttributeValue| item([("pk", s("a")), ("sk", n(1)), ("d", value)]);
    let enveloped = "1 validation error detected: Empty attribute name";
    let bare = "Empty attribute name";
    for value in [nested(), AttributeValue::L(vec![nested()])] {
        let put = PutItemInput { table_name: "items".into(), item: with(value), ..Default::default() };
        assert_eq!(message(&backend.put_item(put).await.unwrap_err()), enveloped);
    }
    let update = UpdateItemInput {
        table_name: "items".into(),
        key: key.clone(),
        update_expression: Some("SET d = :v".into()),
        expression_attribute_values: values(&[(":v", nested())]),
        ..Default::default()
    };
    assert_eq!(message(&backend.update_item(update).await.unwrap_err()), enveloped);
    let query = QueryInput {
        table_name: "items".into(),
        key_condition_expression: Some("pk = :p".into()),
        filter_expression: Some("d = :v".into()),
        expression_attribute_values: values(&[(":p", s("a")), (":v", nested())]),
        ..Default::default()
    };
    assert_eq!(message(&backend.query(query).await.unwrap_err()), bare);
    let batch = BatchWriteItemInput {
        request_items: BTreeMap::from([("items".into(), vec![WriteRequest::Put(with(nested()))])]),
        ..Default::default()
    };
    assert_eq!(message(&backend.batch_write_item(batch).await.unwrap_err()), bare);
    let update = |expression: &str, condition: Option<&str>, vals: Values| TransactWriteItem::Update {
        target: tx_target(condition, vals),
        key: key.clone(),
        update_expression: expression.into(),
    };
    for operation in [
        TransactWriteItem::Put { target: tx_target(None, Values::new()), item: with(nested()) },
        update("SET d = :v", None, values(&[(":v", nested())])),
        update("SET d = :one", Some("d = :v"), values(&[(":one", n(1)), (":v", nested())])),
    ] {
        let error = backend.transact_write_items(tx(vec![operation])).await.unwrap_err();
        assert_eq!((code(&error), message(&error)), ("ValidationException", bare.into()));
    }
}

#[tokio::test]
async fn a_scan_refuses_the_start_key_of_another_segment() {
    // Measured in eu-north-1 on 2026-12-23, round 5: a start key is taken by the segment whose keys
    // it is among, whatever the number of segments, and by a scan of the whole table.
    let backend = backend_with_table().await;
    for partition in 0..40 {
        put(&backend, item([("pk", s(&format!("{partition}-partition"))), ("sk", n(1))])).await;
    }
    let scan = |segments: Option<(u32, u32)>, start: Option<Item>| ScanInput {
        table_name: "items".into(),
        segment: segments.map(|(segment, _)| segment),
        total_segments: segments.map(|(_, total)| total),
        limit: start.is_none().then_some(1),
        exclusive_start_key: start,
        ..Default::default()
    };
    for segment in 0..2 {
        let start = backend.scan(scan(Some((segment, 2)), None)).await.unwrap().last_evaluated_key.unwrap();
        backend.scan(scan(Some((segment, 2)), Some(start.clone()))).await.unwrap();
        backend.scan(scan(None, Some(start.clone()))).await.unwrap();
        let other = 1 - segment;
        let error = backend.scan(scan(Some((other, 2)), Some(start.clone()))).await.unwrap_err();
        assert_eq!(
            (code(&error), message(&error)),
            (
                "ValidationException",
                format!(
                    "The provided starting key is invalid: Invalid ExclusiveStartKey. Please use ExclusiveStartKey with correct Segment. TotalSegments: 2 Segment: {other}"
                )
            )
        );
        let mut taken = 0;
        for quarter in 0..4 {
            taken += usize::from(backend.scan(scan(Some((quarter, 4)), Some(start.clone()))).await.is_ok());
        }
        assert_eq!(taken, 1, "one segment of four holds the key");
    }
}

#[tokio::test]
async fn transact_get_items_returns_a_little_less_than_four_mebibytes() {
    // Measured in eu-north-1 on 2026-12-23, round 8, tget-limit: eleven items of 4,194,067 bytes in all are
    // returned, and of 4,194,115 refused.
    let backend = backend_with_table().await;
    for (total, taken) in [(4_194_067_usize, true), (4_194_115, false), (4 * 1024 * 1024, false)] {
        let mut left = total;
        let mut transact_items = Vec::new();
        for sk in 0..11 {
            let key = item([("pk", s("a")), ("sk", n(sk))]);
            let overhead = crate::value::item_size(&key) + 1;
            let size = left / (11 - sk as usize);
            left -= size;
            let mut stored = key.clone();
            stored.insert("z".into(), s(&"z".repeat(size - overhead)));
            put(&backend, stored).await;
            transact_items.push(TransactGet { table_name: "items".into(), key, ..Default::default() });
        }
        match backend.transact_get_items(TransactGetItemsInput { transact_items, ..Default::default() }).await {
            Ok(output) => assert!(taken && output.responses.len() == 11, "{total}"),
            Err(error) => {
                assert!(!taken, "{total}");
                assert_eq!(
                    (code(&error), message(&error)),
                    ("ValidationException", "Payload in response is too large.".into())
                );
            }
        }
    }
}

#[tokio::test]
async fn values_of_the_wrong_type_are_refused_before_the_condition() {
    // Measured in eu-north-1 on 2026-12-23, round 7: add-string-value and append-strings (a value of the
    // request), add-to-string (an attribute). That a value is refused before a failing condition
    // follows from its envelope, that of the request's validation.
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("a", s("x"))])).await;
    let update = |expression: &str, value: AttributeValue, condition: Option<&str>| UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", s("a")), ("sk", n(1))]),
        update_expression: Some(expression.into()),
        condition_expression: condition.map(str::to_owned),
        expression_attribute_values: values(&[(":v", value)]),
        ..Default::default()
    };
    let literal =
        "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for operator or function; ";
    for (expression, value, expected) in [
        ("ADD c :v", s("x"), format!("{literal}operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND")),
        ("SET c = list_append(:v, :v)", s("x"), format!("{literal}operator or function: list_append, operand type: S")),
        ("SET c = a + :v", s("x"), format!("{literal}operator: +, operand type: STRING")),
    ] {
        let error = backend.update_item(update(expression, value, Some("attribute_exists(q)"))).await.unwrap_err();
        assert_eq!(message(&error), expected);
    }
    for (expression, value) in
        [("SET c = a + :v", n(1)), ("SET c = list_append(a, :v)", AttributeValue::L(vec![])), ("ADD a :v", n(1))]
    {
        let error = backend.update_item(update(expression, value.clone(), None)).await.unwrap_err();
        assert_eq!(message(&error), "An operand in the update expression has an incorrect data type", "{expression}");
        let error = backend.update_item(update(expression, value, Some("attribute_exists(q)"))).await.unwrap_err();
        assert_eq!(code(&error), "ConditionalCheckFailedException", "{expression}");
    }
}

#[tokio::test]
async fn a_batch_read_stops_after_one_megabyte_of_sixteen_keys_of_a_partition() {
    // Measured in eu-north-1 on 2026-12-23, round 8, bg-*, and 2026-12-24, batch_get.*: the numbers of items
    // returned and left, and the capacity. Which keys are left is arbitrary there; here the last of each sixteen.
    let backend = backend_with_table().await;
    let key = |partition: &str, sort: i64| item([("pk", s(partition)), ("sk", n(sort))]);
    let store = |partition: &'static str, sort: i64, size: usize| {
        let backend = backend.clone();
        async move {
            let mut row = item([("pk", s(partition)), ("sk", n(sort))]);
            row.insert("z".into(), s(""));
            let filler = size - crate::value::item_size(&row);
            row.insert("z".into(), s(&"z".repeat(filler)));
            put(&backend, row).await;
        }
    };
    for sort in 0..30 {
        store("whole", sort, 100 * 1024).await;
    }
    for sort in 0..6 {
        store("large", sort, 300 * 1024).await;
    }
    for sort in 0..4 {
        store("exact", sort, 256 * 1024).await;
    }
    store("exact", 4, 100).await;
    for (sort, size) in [(0, 256 * 1024 - 1), (1, 256 * 1024), (2, 256 * 1024), (3, 256 * 1024), (4, 100)] {
        store("less", sort, size).await;
    }
    let read = |keys: Vec<Item>, projection: Option<&str>, consistent_read: bool| {
        let request = KeysAndAttributes {
            keys,
            consistent_read,
            projection_expression: projection.map(Into::into),
            ..Default::default()
        };
        backend.batch_get_item(BatchGetItemInput {
            request_items: BTreeMap::from([("items".into(), request)]),
            return_consumed_capacity: crate::types::ReturnConsumedCapacity::Total,
        })
    };
    let keys = |partition: &str, count: i64| (0..count).map(|sort| key(partition, sort)).collect::<Vec<_>>();
    // (keys, projection, consistent, returned, left, capacity)
    for (requested, projection, consistent, returned, left, capacity) in [
        (keys("whole", 30), None, false, 22, 8, 279.0),           // bg-whole
        (keys("whole", 30), None, true, 22, 8, 558.0),            // bg-whole-consistent
        (keys("whole", 30), Some("pk, sk"), false, 22, 8, 279.0), // bg-whole-projection
        (keys("large", 6), None, false, 4, 2, 151.0),             // bg-large
        (keys("exact", 5), None, false, 4, 1, 128.5),             // batch_get.1_mib_and_a_small_item
        (keys("less", 5), None, false, 5, 0, 128.5),              // batch_get.1_mib_less_1_and_a_small_item
    ] {
        let output = read(requested, projection, consistent).await.unwrap();
        let unprocessed = output.unprocessed_keys.get("items");
        assert_eq!(output.responses["items"].len(), returned);
        assert_eq!(unprocessed.map_or(0, |request| request.keys.len()), left);
        assert_eq!(output.consumed_capacity[0].capacity_units, capacity);
        if let Some(request) = unprocessed {
            assert_eq!(request.consistent_read, consistent);
            assert_eq!(request.projection_expression.as_deref(), projection);
        }
    }
    // Keys without an item are left too (bg-whole-missing), and other partitions have limits of their own.
    let mut mixed = keys("large", 6);
    mixed.push(key("large", 9));
    mixed.extend(keys("whole", 8));
    let output = read(mixed, None, false).await.unwrap();
    assert_eq!(output.unprocessed_keys["items"].keys, [key("large", 4), key("large", 5), key("large", 9)]);
    assert_eq!(output.responses["items"].len(), 12);
    let rest = read(output.unprocessed_keys["items"].keys.clone(), None, false).await.unwrap();
    assert!(rest.unprocessed_keys.is_empty());
}

#[tokio::test]
async fn a_description_shows_the_on_demand_limits_of_an_index() {
    let backend = backend_with_table().await;
    let limits = crate::types::OnDemandThroughput { max_read_request_units: Some(40), max_write_request_units: None };
    let update = GlobalSecondaryIndexUpdate::Update {
        index_name: "by_status".into(),
        provisioned_throughput: None,
        on_demand_throughput: Some(limits),
    };
    backend
        .update_table(UpdateTableInput {
            table_name: "items".into(),
            global_secondary_index_updates: vec![update],
            ..Default::default()
        })
        .await
        .unwrap();
    let described = wait_until_active(&backend, "items").await;
    assert_eq!(described.global_secondary_indexes[0].on_demand_throughput, Some(limits));
}

#[tokio::test]
async fn an_update_of_one_on_demand_limit_keeps_the_other() {
    // Measured in eu-north-1 on 2026-12-23, round 8, limits-*: -1 removes a limit, and is what a description
    // shows for it as long as the other one stays; without either it shows none.
    use crate::types::OnDemandThroughput;
    let backend = backend_with_table().await;
    let limits = |read: Option<i64>, write: Option<i64>| OnDemandThroughput {
        max_read_request_units: read,
        max_write_request_units: write,
    };
    for (change, shown) in [
        (limits(Some(100), Some(50)), Some(limits(Some(100), Some(50)))),
        (limits(Some(100), Some(50)), Some(limits(Some(100), Some(50)))),
        (limits(None, Some(60)), Some(limits(Some(100), Some(60)))),
        (limits(Some(-1), None), Some(limits(Some(-1), Some(60)))),
        (limits(Some(-1), Some(-1)), None),
    ] {
        let update = GlobalSecondaryIndexUpdate::Update {
            index_name: "by_status".into(),
            provisioned_throughput: None,
            on_demand_throughput: Some(change),
        };
        let input = UpdateTableInput {
            table_name: "items".into(),
            on_demand_throughput: Some(change),
            global_secondary_index_updates: vec![update],
            ..Default::default()
        };
        backend.update_table(input).await.unwrap();
        let described = wait_until_active(&backend, "items").await;
        assert_eq!(described.on_demand_throughput, shown);
        assert_eq!(described.global_secondary_indexes[0].on_demand_throughput, shown);
    }
}

/// What a client can see of every table and backup, to compare two states.
async fn everything(backend: &MemoryBackend) -> Vec<String> {
    let mut seen = Vec::new();
    for name in backend.list_tables(ListTablesInput::default()).await.unwrap().table_names {
        let description = backend.describe_table(&name).await.unwrap();
        let arn = description.table_arn.clone().unwrap();
        seen.push(format!("{description:?}"));
        seen.push(format!("{:?}", backend.describe_time_to_live(&name).await.unwrap()));
        seen.push(format!("{:?}", backend.describe_continuous_backups(&name).await.unwrap()));
        seen.push(format!("{:?}", backend.list_tags_of_resource(&arn, None).await.unwrap()));
        let items = backend.scan(ScanInput { table_name: name.clone(), ..Default::default() }).await.unwrap().items;
        seen.push(format!("{items:?}"));
        for index in &description.global_secondary_indexes {
            let index_name = Some(index.index_name.clone());
            let scan = ScanInput { table_name: name.clone(), index_name, ..Default::default() };
            seen.push(format!("{:?}", backend.scan(scan).await.unwrap().items));
        }
    }
    seen.push(format!("{:?}", backend.list_backups(ListBackupsInput::default()).await.unwrap().backups));
    seen.push(format!("{:?}", (backend.time_controlled(), backend.time_controlled().then(|| backend.time()))));
    seen
}

/// A table with items and one of each setting, a backup and a set clock.
async fn backend_with_everything() -> MemoryBackend {
    let backend = MemoryBackend::new("eu-north-1", "123456789012");
    backend.set_time(Some(1_900_000_000.0));
    let input = CreateTableInput {
        stream_specification: Some(StreamSpecification { enabled: true, view_type: Some(StreamViewType::NewImage) }),
        tags: BTreeMap::from([("team".into(), "a".into())]),
        ..table_input("items")
    };
    backend.create_table_active(input, Some("expires".into())).unwrap();
    backend.update_continuous_backups("items", true, None).await.unwrap();
    seed_query_data(&backend).await;
    backend.create_backup("items", "before").await.unwrap();
    backend
}

#[tokio::test]
async fn a_snapshot_holds_everything_and_is_independent_in_both_directions() {
    let backend = backend_with_everything().await;
    let seeded = everything(&backend).await;
    let snapshot = backend.snapshot();
    assert_eq!(everything(&snapshot).await, seeded);

    // The source changes: the snapshot does not.
    put(&backend, item([("pk", s("new")), ("sk", n(1)), ("status", s("even"))])).await;
    let arn = backend.describe_table("items").await.unwrap().table_arn.unwrap();
    backend.tag_resource(&arn, BTreeMap::from([("team".into(), "b".into())])).await.unwrap();
    backend.create_table_active(table_input("other"), None).unwrap();
    backend.advance_time(5.0);
    let changed = everything(&backend).await;
    assert_ne!(changed, seeded);
    assert_eq!(everything(&snapshot).await, seeded);

    // The snapshot changes: the source does not.
    snapshot.reset();
    assert_eq!(everything(&backend).await, changed);
}

#[tokio::test]
async fn restoring_replaces_everything_any_number_of_times() {
    let backend = backend_with_everything().await;
    let seeded = everything(&backend).await;
    let snapshot = backend.snapshot();
    let client = backend.clone(); // shares the state, as a client of the store does
    for _ in 0..2 {
        backend.delete_table("items").await.unwrap();
        backend.create_table_active(table_input("other"), None).unwrap();
        for backup in backend.list_backups(ListBackupsInput::default()).await.unwrap().backups {
            backend.delete_backup(&backup.details.backup_arn).await.unwrap();
        }
        backend.set_time(None);
        backend.restore(&snapshot);
        assert_eq!(everything(&client).await, seeded);
        // The restored indexes and history are live: later writes reach them, not the snapshot's.
        put(&client, item([("pk", s("new")), ("sk", n(1)), ("status", s("even"))])).await;
        assert_ne!(everything(&client).await, seeded);
        assert_eq!(everything(&snapshot).await, seeded);
    }
    // Into a backend of another region: it becomes the snapshot's, new ARNs too.
    let other = MemoryBackend::default();
    other.restore(&snapshot);
    assert_eq!(everything(&other).await, seeded);
    let created = other.create_table_active(table_input("later"), None).unwrap();
    assert_eq!(created.table_arn.as_deref(), Some("arn:aws:dynamodb:eu-north-1:123456789012:table/later"));
}

#[tokio::test]
async fn snapshots_keep_the_states_of_tables_and_the_history_of_recovery() {
    let backend = MemoryBackend::default();
    backend.create_table(table_input("items")).await.unwrap();
    let creating = backend.snapshot();
    wait_until_active(&backend, "items").await;
    assert_eq!(backend.describe_table("items").await.unwrap().table_status, TableStatus::Active);
    let described = creating.describe_table("items").await.unwrap();
    assert_eq!(described.table_status, TableStatus::Creating, "polling the source does not activate the copy's");

    backend.set_time(Some(1_900_000_000.0));
    backend.update_continuous_backups("items", true, None).await.unwrap();
    seed_query_data(&backend).await;
    backend.advance_time(3600.0);
    backend.restore(&backend.snapshot());
    let input = RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: "earlier".into(),
        restore_date_time: Some(1_900_000_001.0),
        use_latest_restorable_time: false,
        overrides: RestoreOverrides::default(),
    };
    assert!(backend.restore_table_to_point_in_time(input).await.unwrap().item_count > 0);
}

#[tokio::test]
async fn restoring_drops_faults_and_tokens_of_both_stores() {
    let backend = backend_with_table().await;
    let transaction = |marker: i64| TransactWriteItemsInput {
        transact_items: vec![put_marker("items", marker)],
        client_request_token: Some("token".into()),
        ..Default::default()
    };
    backend.transact_write_items(transaction(1)).await.unwrap();
    assert!(backend.transact_write_items(transaction(2)).await.is_err(), "the token was used");
    let pending = backend.inject_fault(Fault { times: None, ..Fault::new(FaultKind::Unprocessed) }).unwrap();

    let snapshot = backend.snapshot();
    assert!(pending.pending(), "taking a snapshot leaves the source's faults");
    assert!(snapshot.pending_faults().is_empty());
    snapshot.transact_write_items(transaction(2)).await.unwrap();
    let of_the_snapshot = snapshot.inject_fault(Fault::new(FaultKind::RefuseConnection)).unwrap();

    backend.restore(&snapshot);
    assert!(!pending.pending());
    assert!(backend.pending_faults().is_empty());
    assert!(of_the_snapshot.pending(), "the snapshot is as it was");
    backend.transact_write_items(transaction(3)).await.unwrap();
}

/// Threads restore two states into backends while others write and read both tables in
/// transactions: a read never sees one table of each state, and nobody waits for ever, also when
/// backends are restored from themselves and from each other.
#[test]
fn restoring_while_calls_run_shows_one_state_or_the_other() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let state = |marker: i64| {
        let backend = MemoryBackend::default();
        for table in ["left", "right"] {
            backend.create_table_active(table_input(table), None).unwrap();
        }
        let write = TransactWriteItemsInput {
            transact_items: ["left", "right"].map(|table| put_marker(table, marker)).into(),
            ..Default::default()
        };
        block_on(backend.transact_write_items(write)).unwrap();
        backend
    };
    let states = [state(1), state(2)];
    let shared = [states[0].snapshot(), states[1].snapshot()];
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for backend in &shared {
            scope.spawn(|| {
                let mut writes = 10;
                while !done.load(Ordering::Relaxed) {
                    let get = |table: &str| TransactGet {
                        table_name: table.into(),
                        key: item([("pk", s("p")), ("sk", n(1))]),
                        ..Default::default()
                    };
                    let read =
                        TransactGetItemsInput { transact_items: vec![get("left"), get("right")], ..Default::default() };
                    let found = block_on(backend.transact_get_items(read)).unwrap().responses;
                    assert_eq!(found[0].as_ref().unwrap()["rank"], found[1].as_ref().unwrap()["rank"]);
                    writes += 1;
                    let write = TransactWriteItemsInput {
                        transact_items: ["left", "right"].map(|table| put_marker(table, writes)).into(),
                        ..Default::default()
                    };
                    block_on(backend.transact_write_items(write)).unwrap();
                }
            });
        }
        let restorers: Vec<_> = [(0, 1), (1, 0)]
            .into_iter()
            .map(|(own, other)| {
                let (states, shared) = (&states, &shared);
                scope.spawn(move || {
                    for _ in 0..500 {
                        shared[own].restore(&states[own]);
                        shared[own].restore(&shared[other]);
                        shared[own].restore(&shared[own]);
                    }
                })
            })
            .collect();
        for restorer in restorers {
            restorer.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
}

/// A put, in a transaction, of one item with another `rank` for each marker.
fn put_marker(table: &str, marker: i64) -> TransactWriteItem {
    TransactWriteItem::Put {
        target: TransactTarget { table_name: table.into(), ..Default::default() },
        item: item([("pk", s("p")), ("sk", n(1)), ("rank", n(marker))]),
    }
}

/// Runs a call without faults, which never waits, on a thread without a runtime.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(future)
}

#[tokio::test]
async fn items_are_read_and_loaded_without_requests() {
    let backend = backend_with_table().await;
    backend.inject_fault(Fault { times: None, ..Fault::new(FaultKind::RefuseConnection) }).unwrap();
    let old = item([("pk", s("p")), ("sk", n(1)), ("status", s("old"))]);
    let new = item([("pk", s("p")), ("sk", n(1)), ("status", s("new"))]);
    let other = item([("pk", s("p")), ("sk", n(2))]);
    backend.load("items", vec![old]).unwrap();
    backend.load("items", vec![other.clone(), new.clone()]).unwrap();
    assert_eq!(backend.items("items").unwrap(), [new, other], "in the order of a scan, and replaced");
    backend.clear_faults();
    let description = backend.describe_table("items").await.unwrap();
    assert_eq!(description.item_count, 2);
    assert_eq!(description.global_secondary_indexes[0].item_count, 1, "the indexes are current");
    let by_status =
        QueryInput { index_name: Some("by_status".into()), ..query("#s = :s", values(&[(":s", s("new"))])) };
    let by_status = QueryInput { expression_attribute_names: names(&[("#s", "status")]), ..by_status };
    assert_eq!(backend.query(by_status).await.unwrap().items.len(), 1);
}

#[tokio::test]
async fn loading_writes_every_item_or_none() {
    let backend = backend_with_table().await;
    let good = |sk: i64| item([("pk", s("p")), ("sk", n(sk))]);
    let refused = |items: Vec<Item>| message(&backend.load("items", items).unwrap_err());
    assert!(refused(vec![good(1), item([("pk", s("p"))])]).starts_with("items[1]: "));
    assert!(refused(vec![good(1), good(2), item([("pk", s("p")), ("sk", n(3)), ("rank", s("x"))])]).contains("rank"));
    assert_eq!(
        refused(vec![good(1), good(2), good(1)]),
        "items[0] and items[2] have the same key: load each item once"
    );
    let half = item([("pk", s("p")), ("sk", n(1)), ("rank", n(1)), ("text", s(&"x".repeat(401 * 1024)))]);
    assert!(refused(vec![half]).contains("size"));
    assert!(backend.items("items").unwrap().is_empty());
    for error in [backend.items("other").unwrap_err(), backend.load("other", vec![good(1)]).unwrap_err()] {
        assert_eq!(code(&error), "ResourceNotFoundException");
        assert_eq!(message(&error), "Requested resource not found: Table: other not found");
    }
}

#[tokio::test]
async fn a_table_has_20_global_and_5_local_indexes_at_most() {
    let backend = MemoryBackend::default();
    let with = |name: &str, global: usize, local: usize| {
        let mut input = table_input(name);
        let (gsi, lsi) = (input.global_secondary_indexes[0].clone(), input.local_secondary_indexes[0].clone());
        input.global_secondary_indexes =
            (0..global).map(|at| GlobalSecondaryIndex { index_name: format!("global-{at}"), ..gsi.clone() }).collect();
        input.local_secondary_indexes =
            (0..local).map(|at| LocalSecondaryIndex { index_name: format!("local-{at}"), ..lsi.clone() }).collect();
        input
    };
    backend.create_table(with("full", 20, 5)).await.unwrap();
    for global in [21, 25] {
        let error = backend.create_table(with("more", global, 1)).await.unwrap_err();
        assert!(message(&error).contains("GlobalSecondaryIndex count exceeds the per-table limit of 20"), "{error}");
    }
    for local in [6, 9] {
        let error = backend.create_table(with("more", 1, local)).await.unwrap_err();
        assert!(message(&error).contains("Table has more than 5 LocalSecondaryIndexes"), "{error}");
    }
}

#[tokio::test]
async fn names_projections_and_capacity_of_a_new_table_are_checked() {
    let backend = MemoryBackend::default();
    let longest = "n".repeat(255);
    backend.create_table(table_input(&longest)).await.unwrap();
    backend.create_table(table_input("abc")).await.unwrap();
    for length in [256, 300] {
        let error = backend.create_table(table_input(&"n".repeat(length))).await.unwrap_err();
        assert!(message(&error).contains("Member must have length less than or equal to 255"), "{error}");
    }
    let error = backend.create_table(table_input("ab")).await.unwrap_err();
    assert!(message(&error).contains("Member must have length greater than or equal to 3"), "{error}");

    for (projection_type, attributes, refusal) in [
        (ProjectionType::Include, vec![], "NonKeyAttributes must be specified when ProjectionType is INCLUDE"),
        (ProjectionType::All, vec!["a"], "ProjectionType is ALL, but NonKeyAttributes is specified"),
        (ProjectionType::KeysOnly, vec!["a"], "ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"),
    ] {
        let mut input = table_input("projected");
        input.global_secondary_indexes[0].projection =
            Projection { projection_type, non_key_attributes: attributes.into_iter().map(str::to_owned).collect() };
        let error = backend.create_table(input).await.unwrap_err();
        assert!(message(&error).contains(refusal), "{error}");
    }

    let throughput = ProvisionedThroughput { read_capacity_units: 1, write_capacity_units: 1 };
    let mut input = table_input("on-demand");
    input.provisioned_throughput = Some(throughput);
    let error = backend.create_table(input).await.unwrap_err();
    assert!(message(&error).contains("can be specified when BillingMode is PAY_PER_REQUEST"), "{error}");
}

#[tokio::test]
async fn tables_are_listed_in_pages_that_continue_after_a_name() {
    let backend = MemoryBackend::default();
    let names = ["aaa", "bbb", "ccc", "ddd"];
    for name in names {
        backend.create_table(table_input(name)).await.unwrap();
    }
    let page = async |start: Option<&str>, limit: u32| {
        let input = ListTablesInput { exclusive_start_table_name: start.map(str::to_owned), limit: Some(limit) };
        let page = backend.list_tables(input).await.unwrap();
        (page.table_names, page.last_evaluated_table_name)
    };
    let all: Vec<String> = names.map(str::to_owned).to_vec();
    assert_eq!(page(None, 3).await, (all[..3].to_vec(), Some("ccc".into())));
    assert_eq!(page(Some("bbb"), 1).await, (vec!["ccc".into()], Some("ccc".into())));
    assert_eq!(page(Some("bbb"), 2).await, (all[2..].to_vec(), None), "no page follows a last one that is full");
    assert_eq!(page(Some("bbc"), 100).await, (all[2..].to_vec(), None), "the name need not be a table's");
    assert_eq!(page(Some("ddd"), 100).await, (vec![], None));
}

#[tokio::test]
async fn backups_are_listed_by_table_type_time_and_page() {
    let backend = MemoryBackend::default();
    create_active(&backend, table_input("items"));
    create_active(&backend, table_input("other"));
    let mut made = Vec::new();
    for name in ["one", "two", "three"] {
        made.push(backend.create_backup("items", name).await.unwrap());
        backend.advance_time(60.0);
    }
    backend.create_backup("other", "four").await.unwrap();
    let list = async |input: ListBackupsInput| {
        let output = backend.list_backups(input).await.unwrap();
        let names: Vec<String> = output.backups.into_iter().map(|backup| backup.details.backup_name).collect();
        (names, output.last_evaluated_backup_arn)
    };
    let of_items = || ListBackupsInput { table_name: Some("items".into()), ..Default::default() };
    assert_eq!(list(ListBackupsInput::default()).await.0, ["one", "two", "three", "four"]);
    assert_eq!(list(of_items()).await, (vec!["one".into(), "two".into(), "three".into()], None));
    for (backup_type, count) in [
        (BackupTypeFilter::All, 3),
        (BackupTypeFilter::User, 3),
        (BackupTypeFilter::System, 0),
        (BackupTypeFilter::AwsBackup, 0),
    ] {
        assert_eq!(list(ListBackupsInput { backup_type: Some(backup_type), ..of_items() }).await.0.len(), count);
    }
    // From a time on, and before one.
    let at = made[1].backup_creation_date_time;
    let since = ListBackupsInput { time_range_lower_bound: Some(at), ..of_items() };
    assert_eq!(list(since).await.0, ["two", "three"]);
    let until = ListBackupsInput { time_range_upper_bound: Some(at), ..of_items() };
    assert_eq!(list(until).await.0, ["one"]);
    // Pages.
    let (names, next) = list(ListBackupsInput { limit: Some(2), ..of_items() }).await;
    assert_eq!((names, next.as_deref()), (vec!["one".into(), "two".into()], Some(made[1].backup_arn.as_str())));
    let rest = ListBackupsInput { exclusive_start_backup_arn: next, limit: Some(1), ..of_items() };
    assert_eq!(list(rest).await, (vec!["three".into()], None), "no page follows a last one that is full");
}

#[tokio::test]
async fn an_index_that_is_added_keeps_the_types_of_the_attributes() {
    let backend = backend_with_table().await;
    let add = |rank: ScalarType| UpdateTableInput {
        table_name: "items".into(),
        attribute_definitions: vec![definition("rank", rank), definition("sk", ScalarType::N)],
        global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Create(GlobalSecondaryIndex {
            index_name: "ranked".into(),
            key_schema: keys("rank", Some("sk")),
            ..table_input("items").global_secondary_indexes[0].clone()
        })],
        ..Default::default()
    };
    let error = backend.update_table(add(ScalarType::S)).await.unwrap_err();
    assert!(message(&error).contains("Cannot change the type of attribute rank from N to S"), "{error}");
    backend.update_table(add(ScalarType::N)).await.unwrap();
    // An index of the table itself is no global one to change.
    let delete = UpdateTableInput {
        table_name: "items".into(),
        global_secondary_index_updates: vec![GlobalSecondaryIndexUpdate::Delete { index_name: "by_rank".into() }],
        ..Default::default()
    };
    wait_until_active(&backend, "items").await;
    let error = backend.update_table(delete).await.unwrap_err();
    assert!(message(&error).contains("Index: by_rank not found"), "{error}");
}

#[tokio::test]
async fn a_restore_needs_a_time_and_names_the_ones_there_are() {
    let backend = backend_with_table().await;
    backend.update_continuous_backups("items", true, None).await.unwrap();
    let restore = |at: Option<f64>| RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: "restored".into(),
        use_latest_restorable_time: false,
        restore_date_time: at,
        overrides: RestoreOverrides::default(),
    };
    let error = backend.restore_table_to_point_in_time(restore(None)).await.unwrap_err();
    assert!(message(&error).contains("Either RestoreDateTime or UseLatestRestorableTime must be specified"));
    let error = backend.restore_table_to_point_in_time(restore(Some(86_400.0))).await.unwrap_err();
    assert_eq!(code(&error), "InvalidRestoreTimeException");
    assert!(message(&error).starts_with("RestoreDateTime '1970-01-02T00:00:00Z' must be within"), "{error}");
}

#[tokio::test]
async fn transactions_take_100_actions_and_tokens_36_characters_at_most() {
    let backend = backend_with_table().await;
    let write = |actions: i64, token: Option<&str>| TransactWriteItemsInput {
        transact_items: (0..actions)
            .map(|at| TransactWriteItem::Put {
                target: TransactTarget { table_name: "items".into(), ..Default::default() },
                item: item([("pk", s("t")), ("sk", n(at))]),
            })
            .collect(),
        client_request_token: token.map(str::to_owned),
        ..Default::default()
    };
    let read = |actions: i64| TransactGetItemsInput {
        transact_items: (0..actions)
            .map(|at| TransactGet {
                table_name: "items".into(),
                key: item([("pk", s("t")), ("sk", n(at))]),
                ..Default::default()
            })
            .collect(),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    for actions in [0, 101, 150] {
        let error = backend.transact_write_items(write(actions, None)).await.unwrap_err();
        assert!(message(&error).contains("less than or equal to 100"), "{actions}: {error}");
        let error = backend.transact_get_items(read(actions)).await.unwrap_err();
        assert!(message(&error).contains("less than or equal to 100"), "{actions}: {error}");
    }
    backend.transact_write_items(write(100, Some(&"t".repeat(36)))).await.unwrap();
    let output = backend.transact_get_items(read(100)).await.unwrap();
    assert_eq!(output.consumed_capacity[0].capacity_units, 200.0, "two units for each item");
    for token in ["", &"t".repeat(37)] {
        let error = backend.transact_write_items(write(1, Some(token))).await.unwrap_err();
        assert_eq!(code(&error), "ValidationException", "{error}");
        assert!(message(&error).contains("clientRequestToken"), "{error}");
    }
}

#[tokio::test]
async fn cleared_tables_forget_the_tokens_of_their_transactions() {
    let backend = backend_with_table().await;
    let write = |sort: i64| TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put {
            target: TransactTarget { table_name: "items".into(), ..Default::default() },
            item: item([("pk", s("t")), ("sk", n(sort))]),
        }],
        client_request_token: Some("token".into()),
        ..Default::default()
    };
    backend.transact_write_items(write(1)).await.unwrap();
    backend.clear();
    backend.transact_write_items(write(1)).await.unwrap();
    assert_eq!(backend.items("items").unwrap().len(), 1, "written again, not taken for a repeat");
    backend.clear();
    backend.transact_write_items(write(2)).await.unwrap();
}

#[tokio::test]
async fn an_injected_error_has_the_status_dynamodb_gives_it() {
    let backend = backend_with_table().await;
    for (code, status) in [("InternalServerError", 500), ("ProvisionedThroughputExceededException", 400)] {
        backend.inject_fault(Fault::new(FaultKind::Error { code: code.into(), message: "injected".into() })).unwrap();
        let error = backend.describe_table("items").await.unwrap_err();
        assert_eq!(error.as_service().unwrap().status, Some(status), "{code}");
    }
    // The conflict of a table is its action's reason, among those of other tables.
    create_active(&backend, table_input("other"));
    let conflict = FaultKind::Error { code: "TransactionConflictException".into(), message: "injected".into() };
    backend.inject_fault(Fault { table: Some("other".into()), ..Fault::new(conflict) }).unwrap();
    let put = |table: &str| TransactWriteItem::Put {
        target: TransactTarget { table_name: table.into(), ..Default::default() },
        item: item([("pk", s("t")), ("sk", n(1))]),
    };
    let input = TransactWriteItemsInput { transact_items: vec![put("items"), put("other")], ..Default::default() };
    let error = backend.transact_write_items(input).await.unwrap_err();
    let codes: Vec<&str> =
        error.as_service().unwrap().cancellation_reasons.iter().map(|reason| reason.code.as_str()).collect();
    assert_eq!(codes, ["None", "TransactionConflict"]);
}

#[tokio::test]
async fn reads_refuse_a_limit_of_0_and_scans_more_than_a_million_segments() {
    let backend = backend_with_table().await;
    let limit = "Value '0' at 'limit' failed to satisfy constraint";
    let input = QueryInput { limit: Some(0), ..query("pk = :p", values(&[(":p", s("a"))])) };
    assert!(message(&backend.query(input).await.unwrap_err()).contains(limit));
    let scan = |segment: u32, total: u32| ScanInput {
        table_name: "items".into(),
        segment: Some(segment),
        total_segments: Some(total),
        ..Default::default()
    };
    let error = backend.scan(ScanInput { limit: Some(0), ..scan(0, 1) }).await.unwrap_err();
    assert!(message(&error).contains(limit), "{error}");
    for total in [0, 1_000_001, 2_000_000] {
        let error = backend.scan(scan(0, total)).await.unwrap_err();
        assert!(message(&error).contains("Member must have value between 1 and 1000000"), "{error}");
    }
    backend.scan(scan(999_999, 1_000_000)).await.unwrap();
}

#[tokio::test]
async fn keys_have_2048_and_1024_bytes_at_most() {
    let backend = MemoryBackend::default();
    let mut input = table_input("keyed");
    input.attribute_definitions = vec![definition("pk", ScalarType::S), definition("sk", ScalarType::B)];
    input.key_schema = keys("pk", Some("sk"));
    input.global_secondary_indexes.clear();
    input.local_secondary_indexes.clear();
    create_active(&backend, input);
    let put = async |partition: usize, sort: usize| {
        let item = item([("pk", s(&"p".repeat(partition))), ("sk", AttributeValue::B(vec![0; sort]))]);
        backend.put_item(PutItemInput { table_name: "keyed".into(), item, ..Default::default() }).await
    };
    put(2048, 1024).await.unwrap();
    for (partition, sort, refusal) in [
        (2049, 1, "Size of hashkey has exceeded the maximum size limit of2048 bytes"),
        (3000, 1, "Size of hashkey has exceeded the maximum size limit of2048 bytes"),
        (1, 1025, "Aggregated size of all range keys has exceeded the size limit of 1024 bytes"),
        (1, 2000, "Aggregated size of all range keys has exceeded the size limit of 1024 bytes"),
        (1, 0, "empty binary value"),
    ] {
        let error = put(partition, sort).await.unwrap_err();
        assert!(message(&error).contains(refusal), "{partition}, {sort}: {error}");
    }
}

#[tokio::test]
async fn an_index_costs_what_its_entry_changes() {
    let backend = backend_with_table().await;
    let blob = "x".repeat(1500);
    let entry = |status: Option<&str>, name: &str, other: i64| {
        let mut entry = item([("pk", s("a")), ("sk", n(1)), ("name", s(name)), ("other", n(other))]);
        if let Some(status) = status {
            entry.insert("status".into(), s(status));
        }
        entry
    };
    // The index holds its keys and `name`.
    for (item, units, why) in [
        (entry(Some("open"), "a", 1), Some(1.0), "an entry is added"),
        (entry(Some("open"), "a", 2), None, "nothing that the entry holds changes"),
        (entry(Some("open"), "b", 2), Some(1.0), "the entry changes"),
        (entry(Some("done"), "b", 2), Some(2.0), "the entry is deleted under a key, and put under another"),
        (entry(Some("done"), &blob, 2), Some(2.0), "an entry of two units"),
        (entry(Some("open"), "b", 2), Some(3.0), "two units to delete it and one to put it"),
        (entry(None, "b", 2), Some(1.0), "the entry is deleted"),
        (entry(None, "c", 2), None, "there is none"),
    ] {
        let input = PutItemInput {
            table_name: "items".into(),
            item,
            return_consumed_capacity: ReturnConsumedCapacity::Indexes,
            ..Default::default()
        };
        let capacity = backend.put_item(input).await.unwrap().consumed_capacity.unwrap();
        let found = capacity.global_secondary_indexes.get("by_status").map(|index| index.write_capacity_units);
        assert_eq!(found, units, "{why}");
    }
}

#[tokio::test]
async fn item_collections_are_those_of_tables_with_local_indexes_each_once() {
    let backend = backend_with_table().await;
    let mut plain = table_input("plain");
    plain.local_secondary_indexes.clear();
    plain.attribute_definitions.retain(|definition| definition.name != "rank");
    create_active(&backend, plain);
    let put = |table: &str| PutItemInput {
        table_name: table.into(),
        item: item([("pk", s("a")), ("sk", n(1))]),
        return_item_collection_metrics: true,
        ..Default::default()
    };
    let metrics = backend.put_item(put("items")).await.unwrap().item_collection_metrics.unwrap();
    assert_eq!(metrics.item_collection_key, item([("pk", s("a"))]));
    assert_eq!(metrics.size_estimate_range_gb, [0.0, 1.0]);
    assert_eq!(backend.put_item(put("plain")).await.unwrap().item_collection_metrics, None);
    let puts = ["a", "a", "b"].iter().enumerate();
    let input = BatchWriteItemInput {
        request_items: BTreeMap::from([(
            "items".into(),
            puts.map(|(at, pk)| WriteRequest::Put(item([("pk", s(pk)), ("sk", n(at as i64))]))).collect(),
        )]),
        return_item_collection_metrics: true,
        ..Default::default()
    };
    let reported = &backend.batch_write_item(input).await.unwrap().item_collection_metrics["items"];
    let keys: Vec<&AttributeValue> = reported.iter().map(|metrics| &metrics.item_collection_key["pk"]).collect();
    assert_eq!(keys, [&s("a"), &s("b")]);
}

#[tokio::test]
async fn a_token_is_free_again_after_ten_minutes() {
    let backend = backend_with_table().await;
    let write = async |sort: i64| {
        let input = TransactWriteItemsInput {
            transact_items: vec![TransactWriteItem::Put {
                target: TransactTarget { table_name: "items".into(), ..Default::default() },
                item: item([("pk", s("t")), ("sk", n(sort))]),
            }],
            client_request_token: Some("token".into()),
            ..Default::default()
        };
        backend.transact_write_items(input).await
    };
    write(1).await.unwrap();
    backend.advance_time(590.0);
    assert_eq!(code(&write(2).await.unwrap_err()), "IdempotentParameterMismatchException");
    backend.advance_time(20.0);
    write(2).await.unwrap();
    assert_eq!(backend.items("items").unwrap().len(), 2);
}

/// A table `bytes` whose keys are binary, with an index `by_tag` on a binary attribute.
async fn backend_with_binary_keys() -> MemoryBackend {
    let backend = MemoryBackend::default();
    let mut input = table_input("bytes");
    input.attribute_definitions = ["pk", "sk", "tag"].map(|name| definition(name, ScalarType::B)).into_iter().collect();
    input.local_secondary_indexes = vec![];
    input.global_secondary_indexes[0] = GlobalSecondaryIndex {
        index_name: "by_tag".into(),
        key_schema: keys("tag", None),
        projection: Projection::all(),
        provisioned_throughput: None,
        on_demand_throughput: None,
    };
    create_active(&backend, input);
    for sort in [vec![0], vec![1], vec![1, 0], vec![0xff]] {
        let item = item([("pk", AttributeValue::B(vec![7])), ("sk", AttributeValue::B(sort))]);
        backend.put_item(PutItemInput { table_name: "bytes".into(), item, ..Default::default() }).await.unwrap();
    }
    backend
}

#[tokio::test]
async fn binary_sort_keys_are_ordered_by_their_bytes() {
    let backend = backend_with_binary_keys().await;
    let read = async |sort: &str, bytes: Vec<u8>| -> Vec<Vec<u8>> {
        let input = QueryInput {
            table_name: "bytes".into(),
            key_condition_expression: Some(format!("pk = :pk AND {sort}")),
            expression_attribute_values: values(&[
                (":pk", AttributeValue::B(vec![7])),
                (":sk", AttributeValue::B(bytes)),
            ]),
            scan_index_forward: true,
            ..Default::default()
        };
        let items = backend.query(input).await.unwrap().items;
        items.iter().filter_map(|item| item["sk"].as_b()).map(<[u8]>::to_vec).collect()
    };
    assert_eq!(read("sk > :sk", vec![0]).await, [vec![1], vec![1, 0], vec![0xff]]);
    assert_eq!(read("sk <= :sk", vec![1]).await, [vec![0], vec![1]]);
    assert_eq!(read("begins_with(sk, :sk)", vec![1]).await, [vec![1], vec![1, 0]]);
}

#[tokio::test]
async fn a_binary_key_has_a_byte_or_more() {
    let backend = backend_with_binary_keys().await;
    let bytes = |bytes: &[u8]| AttributeValue::B(bytes.to_vec());
    let empty = item([("pk", bytes(&[7])), ("sk", bytes(&[]))]);
    let start = ScanInput { table_name: "bytes".into(), exclusive_start_key: Some(empty), ..Default::default() };
    let error = message(&backend.scan(start).await.unwrap_err());
    assert!(error.contains("cannot contain an empty binary value. Key: sk"), "{error}");
    let put = |tag: AttributeValue| PutItemInput {
        table_name: "bytes".into(),
        item: item([("pk", bytes(&[7])), ("sk", bytes(&[2])), ("tag", tag)]),
        ..Default::default()
    };
    let error = message(&backend.put_item(put(bytes(&[]))).await.unwrap_err());
    assert!(error.contains("empty binary value") && error.contains("tag"), "{error}");
    backend.put_item(put(bytes(&[0]))).await.unwrap();
}

#[tokio::test]
async fn a_disabled_time_to_live_is_not_disabled_again() {
    let backend = backend_with_table().await;
    let disable = UpdateTimeToLiveInput { table_name: "items".into(), enabled: false, attribute_name: "at".into() };
    let error = backend.update_time_to_live(disable).await.unwrap_err();
    assert_eq!((code(&error), message(&error).as_str()), ("ValidationException", "TimeToLive is already disabled"));
}

#[tokio::test]
async fn a_table_describes_its_encryption_and_its_stream() {
    let backend = MemoryBackend::default();
    let mut input = table_input("items");
    let encryption = |enabled| SseSpecification { enabled, sse_type: None, kms_master_key_id: Some("arn:key".into()) };
    input.sse_specification = Some(encryption(true));
    input.stream_specification = Some(StreamSpecification { enabled: true, view_type: Some(StreamViewType::NewImage) });
    create_active(&backend, input.clone());
    let table = backend.describe_table("items").await.unwrap();
    let described = table.sse_description.unwrap();
    assert_eq!(
        (described.status.as_deref(), described.sse_type.as_deref(), described.kms_master_key_arn.as_deref()),
        (Some("ENABLED"), Some("KMS"), Some("arn:key"))
    );
    // The label is the time the stream was enabled, and the end of its ARN.
    let label = table.latest_stream_label.unwrap();
    let at: f64 = label.parse().unwrap();
    assert!((at - table.creation_date_time.unwrap()).abs() < 1.0, "{label}");
    assert!(table.latest_stream_arn.unwrap().ends_with(&format!("table/items/stream/{label}")));
    // An AWS owned key, the default, is not described.
    input.table_name = "plain".into();
    input.sse_specification = Some(encryption(false));
    create_active(&backend, input);
    assert_eq!(backend.describe_table("plain").await.unwrap().sse_description, None);
}

#[tokio::test]
async fn a_created_index_has_capacity_when_its_table_is_provisioned() {
    let backend = MemoryBackend::default();
    let throughput = Some(ProvisionedThroughput { read_capacity_units: 1, write_capacity_units: 1 });
    let mut provisioned = table_input("items");
    provisioned.billing_mode = BillingMode::Provisioned;
    provisioned.provisioned_throughput = throughput;
    let error = message(&backend.create_table(provisioned.clone()).await.unwrap_err());
    assert!(error.contains("ProvisionedThroughput is not specified for index: by_status"), "{error}");
    provisioned.global_secondary_indexes[0].provisioned_throughput = throughput;
    backend.create_table(provisioned).await.unwrap();
    let mut on_demand = table_input("others");
    on_demand.global_secondary_indexes[0].provisioned_throughput = throughput;
    let error = message(&backend.create_table(on_demand).await.unwrap_err());
    assert!(error.contains("should not be specified for index when BillingMode is PAY_PER_REQUEST"), "{error}");
}

#[tokio::test]
async fn an_update_of_an_indexs_capacity_changes_that_index_only() {
    let backend = MemoryBackend::default();
    let units = |units| Some(ProvisionedThroughput { read_capacity_units: units, write_capacity_units: units });
    let mut input = table_input("items");
    input.billing_mode = BillingMode::Provisioned;
    input.provisioned_throughput = units(1);
    input.global_secondary_indexes[0].provisioned_throughput = units(1);
    let second = GlobalSecondaryIndex { index_name: "second".into(), ..input.global_secondary_indexes[0].clone() };
    input.global_secondary_indexes.push(second);
    create_active(&backend, input);
    let update = |table_capacity, index_updates| UpdateTableInput {
        table_name: "items".into(),
        provisioned_throughput: table_capacity,
        global_secondary_index_updates: index_updates,
        ..Default::default()
    };
    let of_second = GlobalSecondaryIndexUpdate::Update {
        index_name: "second".into(),
        provisioned_throughput: units(5),
        on_demand_throughput: None,
    };
    backend.update_table(update(None, vec![of_second])).await.unwrap();
    wait_until_active(&backend, "items").await;
    // The table's own capacity is another setting.
    backend.update_table(update(units(3), Vec::new())).await.unwrap();
    let described = backend.describe_table("items").await.unwrap();
    assert_eq!(described.provisioned_throughput, units(3));
    let indexes: BTreeMap<_, _> = described
        .global_secondary_indexes
        .iter()
        .map(|index| (index.index_name.as_str(), index.provisioned_throughput))
        .collect();
    assert_eq!(indexes, BTreeMap::from([("by_status", units(1)), ("second", units(5))]));
}

#[tokio::test]
async fn transactional_reads_cost_two_units_for_each_4_kb() {
    let backend = backend_with_table().await;
    let key = item([("pk", s("a")), ("sk", n(1))]);
    let blob = s(&"x".repeat(5000)); // two units of 4 KB
    put(&backend, item([("pk", s("a")), ("sk", n(1)), ("blob", blob)])).await;
    let target = || TransactTarget { table_name: "items".into(), ..Default::default() };
    let gets = TransactGetItemsInput {
        transact_items: vec![TransactGet { table_name: "items".into(), key: key.clone(), ..Default::default() }],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    assert_eq!(backend.transact_get_items(gets).await.unwrap().consumed_capacity[0].capacity_units, 4.0);
    let update = TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Update {
            target: target(),
            key: key.clone(),
            update_expression: "REMOVE v".into(),
        }],
        client_request_token: Some("again".into()),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    let units = async || {
        let report = &backend.transact_write_items(update.clone()).await.unwrap().consumed_capacity[0];
        (report.read_capacity_units, report.write_capacity_units)
    };
    assert_eq!(units().await, (0.0, 10.0), "two units for each KB");
    assert_eq!(units().await, (4.0, 0.0), "a repeat reads the item");
    let statement = ParameterizedStatement {
        statement: "SELECT * FROM items WHERE pk = 'a' AND sk = 1".into(),
        ..Default::default()
    };
    let select = ExecuteTransactionInput {
        transact_statements: vec![statement],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    assert_eq!(backend.execute_transaction(select).await.unwrap().consumed_capacity[0].capacity_units, 4.0);
}

#[tokio::test]
async fn a_cleared_table_has_no_items_to_restore() {
    let backend = backend_with_table().await;
    put(&backend, item([("pk", s("a")), ("sk", n(1))])).await;
    backend.update_continuous_backups("items", true, None).await.unwrap();
    put(&backend, item([("pk", s("b")), ("sk", n(1))])).await;
    backend.clear();
    let input = RestoreTableToPointInTimeInput {
        source_table_name: "items".into(),
        target_table_name: "restored".into(),
        use_latest_restorable_time: true,
        restore_date_time: None,
        overrides: RestoreOverrides::default(),
    };
    assert_eq!(backend.restore_table_to_point_in_time(input).await.unwrap().item_count, 0);
}
