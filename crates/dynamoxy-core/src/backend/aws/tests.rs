//! What the adapter sends and reads, field by field: each test compares an operation's whole request
//! and answer, every field with a value of its own, so that one that is dropped or mixed up shows.

use serde_json::{Value, json};

use super::canned::Canned;
use super::*;
use crate::error::ErrorKind;
use crate::types::*;
use crate::value::{AttributeValue, Item};

/// The adapter that gets `answer` for its next request.
async fn answering(answer: Value) -> (AwsBackend, Canned) {
    Canned::backend([(200, answer)]).await
}

#[track_caller]
fn assert_sent(canned: &Canned, operation: &str, body: Value) {
    assert_eq!(canned.requests(), [(operation.to_owned(), body)]);
}

/// The item `{"pk": text}`, and its JSON.
fn row(text: &str) -> Item {
    crate::value::item([("pk", AttributeValue::s(text))])
}

fn row_json(text: &str) -> Value {
    json!({"pk": {"S": text}})
}

fn names() -> crate::expr::Names {
    [("#a".to_owned(), "attribute".to_owned())].into_iter().collect()
}

fn values() -> crate::expr::Values {
    [(":v".to_owned(), AttributeValue::n(7))].into_iter().collect()
}

fn capacity_json(table: &str) -> Value {
    json!({
        "TableName": table, "CapacityUnits": 1.5, "ReadCapacityUnits": 2.5, "WriteCapacityUnits": 3.5,
        "Table": {"CapacityUnits": 4.5, "ReadCapacityUnits": 5.5, "WriteCapacityUnits": 6.5},
        "LocalSecondaryIndexes": {"local": {"CapacityUnits": 7.5}},
        "GlobalSecondaryIndexes": {"global": {"ReadCapacityUnits": 8.5}},
    })
}

fn capacity(table: &str) -> ConsumedCapacity {
    ConsumedCapacity {
        table_name: table.into(),
        capacity_units: 1.5,
        read_capacity_units: 2.5,
        write_capacity_units: 3.5,
        table: Some(Capacity { capacity_units: 4.5, read_capacity_units: 5.5, write_capacity_units: 6.5 }),
        local_secondary_indexes: [("local".into(), Capacity { capacity_units: 7.5, ..Default::default() })].into(),
        global_secondary_indexes: [("global".into(), Capacity { read_capacity_units: 8.5, ..Default::default() })]
            .into(),
    }
}

fn metrics_json() -> Value {
    json!({"ItemCollectionKey": row_json("collection"), "SizeEstimateRangeGB": [0.5, 1.5]})
}

fn metrics() -> ItemCollectionMetrics {
    ItemCollectionMetrics { item_collection_key: row("collection"), size_estimate_range_gb: vec![0.5, 1.5] }
}

const ALL_OLD: ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure::AllOld;

/// `fields` beside the ones that `common` gives.
fn with(common: Value, fields: Value) -> Value {
    let (Value::Object(mut all), Value::Object(fields)) = (common, fields) else { panic!("two objects") };
    all.extend(fields);
    Value::Object(all)
}

/// The names, the values and the conditions that writes of one item have.
fn condition_json() -> Value {
    json!({
        "TableName": "t", "ConditionExpression": "#a = :v",
        "ExpressionAttributeNames": {"#a": "attribute"}, "ExpressionAttributeValues": {":v": {"N": "7"}},
        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
    })
}

#[tokio::test]
async fn reads_of_one_item() {
    let (backend, canned) = answering(json!({"Item": row_json("found"), "ConsumedCapacity": capacity_json("t")})).await;
    let input = GetItemInput {
        table_name: "t".into(),
        key: row("k"),
        consistent_read: true,
        projection_expression: Some("#a".into()),
        expression_attribute_names: names(),
        return_consumed_capacity: ReturnConsumedCapacity::Indexes,
    };
    let output = backend.get_item(input).await.unwrap();
    assert_eq!(output, GetItemOutput { item: Some(row("found")), consumed_capacity: Some(capacity("t")) });
    let sent = json!({
        "TableName": "t", "Key": row_json("k"), "ConsistentRead": true, "ProjectionExpression": "#a",
        "ExpressionAttributeNames": {"#a": "attribute"}, "ReturnConsumedCapacity": "INDEXES",
    });
    assert_sent(&canned, "GetItem", sent);
}

#[tokio::test]
async fn writes_of_one_item() {
    let answer = json!({
        "Attributes": row_json("old"), "ConsumedCapacity": capacity_json("t"), "ItemCollectionMetrics": metrics_json(),
    });
    let expected = WriteItemOutput {
        attributes: Some(row("old")),
        consumed_capacity: Some(capacity("t")),
        item_collection_metrics: Some(metrics()),
    };
    let common = with(
        condition_json(),
        json!({"ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE", "ReturnValues": "ALL_OLD"}),
    );

    let (backend, canned) = answering(answer.clone()).await;
    let input = PutItemInput {
        table_name: "t".into(),
        item: row("k"),
        condition_expression: Some("#a = :v".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        return_values: ReturnValues::AllOld,
        return_values_on_condition_check_failure: ALL_OLD,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_item_collection_metrics: true,
    };
    assert_eq!(backend.put_item(input).await.unwrap(), expected);
    assert_sent(&canned, "PutItem", with(common.clone(), json!({"Item": row_json("k")})));

    let (backend, canned) = answering(answer.clone()).await;
    let input = UpdateItemInput {
        table_name: "t".into(),
        key: row("k"),
        update_expression: Some("SET #a = :v".into()),
        condition_expression: Some("#a = :v".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        return_values: ReturnValues::UpdatedNew,
        return_values_on_condition_check_failure: ALL_OLD,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_item_collection_metrics: true,
    };
    assert_eq!(backend.update_item(input).await.unwrap(), expected);
    let fields = json!({"Key": row_json("k"), "UpdateExpression": "SET #a = :v", "ReturnValues": "UPDATED_NEW"});
    assert_sent(&canned, "UpdateItem", with(common.clone(), fields));

    let (backend, canned) = answering(answer).await;
    let input = DeleteItemInput {
        table_name: "t".into(),
        key: row("k"),
        condition_expression: Some("#a = :v".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        return_values: ReturnValues::AllOld,
        return_values_on_condition_check_failure: ALL_OLD,
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_item_collection_metrics: true,
    };
    assert_eq!(backend.delete_item(input).await.unwrap(), expected);
    assert_sent(&canned, "DeleteItem", with(common, json!({"Key": row_json("k")})));
}

#[tokio::test]
async fn queries_and_scans() {
    let answer = json!({
        "Items": [row_json("a"), row_json("b")], "Count": 2, "ScannedCount": 9, "LastEvaluatedKey": row_json("b"),
        "ConsumedCapacity": capacity_json("t"),
    });
    let expected = QueryOutput {
        items: vec![row("a"), row("b")],
        count: 2,
        scanned_count: 9,
        last_evaluated_key: Some(row("b")),
        consumed_capacity: Some(capacity("t")),
    };
    let common = json!({
        "TableName": "t", "IndexName": "i", "FilterExpression": "#a > :v", "ProjectionExpression": "#a",
        "ExpressionAttributeNames": {"#a": "attribute"}, "ExpressionAttributeValues": {":v": {"N": "7"}},
        "Select": "SPECIFIC_ATTRIBUTES", "Limit": 5, "ConsistentRead": true, "ExclusiveStartKey": row_json("start"),
        "ReturnConsumedCapacity": "TOTAL",
    });

    let (backend, canned) = answering(answer.clone()).await;
    let input = QueryInput {
        table_name: "t".into(),
        index_name: Some("i".into()),
        key_condition_expression: Some("pk = :v".into()),
        filter_expression: Some("#a > :v".into()),
        projection_expression: Some("#a".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        select: Some(Select::SpecificAttributes),
        limit: Some(5),
        consistent_read: true,
        scan_index_forward: false,
        exclusive_start_key: Some(row("start")),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    assert_eq!(backend.query(input).await.unwrap(), expected);
    let fields = json!({"KeyConditionExpression": "pk = :v", "ScanIndexForward": false});
    assert_sent(&canned, "Query", with(common.clone(), fields));

    let (backend, canned) = answering(answer).await;
    let input = ScanInput {
        table_name: "t".into(),
        index_name: Some("i".into()),
        filter_expression: Some("#a > :v".into()),
        projection_expression: Some("#a".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        select: Some(Select::SpecificAttributes),
        limit: Some(5),
        consistent_read: true,
        exclusive_start_key: Some(row("start")),
        segment: Some(3),
        total_segments: Some(4),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    assert_eq!(backend.scan(input).await.unwrap(), expected);
    assert_sent(&canned, "Scan", with(common, json!({"Segment": 3, "TotalSegments": 4})));
}

#[tokio::test]
async fn answers_that_cannot_be_right_are_refused() {
    // Reading on from such a page would ask for it again for ever.
    let stuck = || answering(json!({"Items": [], "LastEvaluatedKey": row_json("k"), "NextToken": "t"}));
    let start = Some(row("k"));
    let query = QueryInput { table_name: "t".into(), exclusive_start_key: start.clone(), ..Default::default() };
    let scan = ScanInput { table_name: "t".into(), exclusive_start_key: start, ..Default::default() };
    let statement = ExecuteStatementInput { statement: "s".into(), next_token: Some("t".into()), ..Default::default() };
    let backups = ListBackupsInput { exclusive_start_backup_arn: Some("t".into()), ..Default::default() };
    let tables = ListTablesInput { exclusive_start_table_name: Some("t".into()), ..Default::default() };
    let errors = [
        stuck().await.0.query(query).await.unwrap_err(),
        stuck().await.0.scan(scan).await.unwrap_err(),
        stuck().await.0.execute_statement(statement).await.unwrap_err(),
        answering(json!({"LastEvaluatedTableName": "t"})).await.0.list_tables(tables).await.unwrap_err(),
        stuck().await.0.list_tags_of_resource("arn", Some("t".into())).await.unwrap_err(),
        answering(json!({"LastEvaluatedBackupArn": "t"})).await.0.list_backups(backups).await.unwrap_err(),
    ];
    for error in errors {
        assert!(error.to_string().contains("ends at the position it started from"), "{error}");
    }
    let get = TransactGet { table_name: "t".into(), key: row("a"), ..Default::default() };
    let input = TransactGetItemsInput { transact_items: vec![get], ..Default::default() };
    let error = answering(json!({})).await.0.transact_get_items(input).await.unwrap_err();
    assert!(error.to_string().contains("0 responses to 1 reads"), "{error}");
}

#[tokio::test]
async fn batch_reads_and_the_keys_left_unprocessed() {
    let asked = json!({
        "Keys": [row_json("a"), row_json("b")], "ConsistentRead": true, "ProjectionExpression": "#a",
        "ExpressionAttributeNames": {"#a": "attribute"},
    });
    let left = with(asked.clone(), json!({"Keys": [row_json("b")]}));
    let answer = json!({
        "Responses": {"t": [row_json("a")]}, "UnprocessedKeys": {"t": left},
        "ConsumedCapacity": [capacity_json("t"), capacity_json("u")],
    });
    let (backend, canned) = answering(answer).await;
    let keys = |keys: &[&str]| KeysAndAttributes {
        keys: keys.iter().map(|key| row(key)).collect(),
        consistent_read: true,
        projection_expression: Some("#a".into()),
        expression_attribute_names: names(),
    };
    let input = BatchGetItemInput {
        request_items: [("t".into(), keys(&["a", "b"]))].into(),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    let expected = BatchGetItemOutput {
        responses: [("t".into(), vec![row("a")])].into(),
        unprocessed_keys: [("t".into(), keys(&["b"]))].into(),
        consumed_capacity: vec![capacity("t"), capacity("u")],
    };
    assert_eq!(backend.batch_get_item(input).await.unwrap(), expected);
    assert_sent(&canned, "BatchGetItem", json!({"RequestItems": {"t": asked}, "ReturnConsumedCapacity": "TOTAL"}));
}

#[tokio::test]
async fn batch_writes_and_the_writes_left_unprocessed() {
    let put = json!({"PutRequest": {"Item": row_json("put")}});
    let delete = json!({"DeleteRequest": {"Key": row_json("delete")}});
    let answer = json!({
        "UnprocessedItems": {"t": [delete, put]}, "ItemCollectionMetrics": {"t": [metrics_json()]},
        "ConsumedCapacity": [capacity_json("t")],
    });
    let (backend, canned) = answering(answer).await;
    let writes = [WriteRequest::Put(row("put")), WriteRequest::Delete(row("delete"))];
    let input = BatchWriteItemInput {
        request_items: [("t".into(), writes.to_vec())].into(),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_item_collection_metrics: true,
    };
    let [put_request, delete_request] = writes;
    let expected = BatchWriteItemOutput {
        unprocessed_items: [("t".into(), vec![delete_request, put_request])].into(),
        item_collection_metrics: [("t".into(), vec![metrics()])].into(),
        consumed_capacity: vec![capacity("t")],
    };
    assert_eq!(backend.batch_write_item(input).await.unwrap(), expected);
    let sent = json!({
        "RequestItems": {"t": [put, delete]}, "ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE",
    });
    assert_sent(&canned, "BatchWriteItem", sent);
}

#[tokio::test]
async fn transactions() {
    let answer = json!({"Responses": [{"Item": row_json("a")}, {}], "ConsumedCapacity": [capacity_json("t")]});
    let (backend, canned) = answering(answer).await;
    let get = TransactGet {
        table_name: "t".into(),
        key: row("a"),
        projection_expression: Some("#a".into()),
        expression_attribute_names: names(),
    };
    let input = TransactGetItemsInput {
        transact_items: vec![get.clone(), get],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    let expected =
        TransactGetItemsOutput { responses: vec![Some(row("a")), None], consumed_capacity: vec![capacity("t")] };
    assert_eq!(backend.transact_get_items(input).await.unwrap(), expected);
    let get = json!({
        "TableName": "t", "Key": row_json("a"), "ProjectionExpression": "#a",
        "ExpressionAttributeNames": {"#a": "attribute"},
    });
    let sent = json!({"TransactItems": [{"Get": get}, {"Get": get}], "ReturnConsumedCapacity": "TOTAL"});
    assert_sent(&canned, "TransactGetItems", sent);

    let answer = json!({"ItemCollectionMetrics": {"t": [metrics_json()]}, "ConsumedCapacity": [capacity_json("t")]});
    let (backend, canned) = answering(answer).await;
    let target = || TransactTarget {
        table_name: "t".into(),
        condition_expression: Some("#a = :v".into()),
        expression_attribute_names: names(),
        expression_attribute_values: values(),
        return_values_on_condition_check_failure: ALL_OLD,
    };
    let input = TransactWriteItemsInput {
        transact_items: vec![
            TransactWriteItem::ConditionCheck { target: target(), key: row("a") },
            TransactWriteItem::Put { target: target(), item: row("b") },
            TransactWriteItem::Delete { target: target(), key: row("c") },
            TransactWriteItem::Update { target: target(), key: row("d"), update_expression: "SET #a = :v".into() },
        ],
        client_request_token: Some("token".into()),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_item_collection_metrics: true,
    };
    let expected = TransactWriteItemsOutput {
        consumed_capacity: vec![capacity("t")],
        item_collection_metrics: [("t".into(), vec![metrics()])].into(),
    };
    assert_eq!(backend.transact_write_items(input).await.unwrap(), expected);
    let sent = json!({
        "TransactItems": [
            {"ConditionCheck": with(condition_json(), json!({"Key": row_json("a")}))},
            {"Put": with(condition_json(), json!({"Item": row_json("b")}))},
            {"Delete": with(condition_json(), json!({"Key": row_json("c")}))},
            {"Update": with(condition_json(), json!({"Key": row_json("d"), "UpdateExpression": "SET #a = :v"}))},
        ],
        "ClientRequestToken": "token", "ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE",
    });
    assert_sent(&canned, "TransactWriteItems", sent);
}

#[tokio::test]
async fn partiql() {
    let answer = json!({
        "Items": [row_json("a")], "NextToken": "next", "LastEvaluatedKey": row_json("last"),
        "ConsumedCapacity": capacity_json("t"),
    });
    let (backend, canned) = answering(answer).await;
    let input = ExecuteStatementInput {
        statement: "SELECT * FROM t WHERE pk = ?".into(),
        parameters: vec![AttributeValue::s("a")],
        consistent_read: true,
        next_token: Some("page".into()),
        limit: Some(5),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        return_values_on_condition_check_failure: ALL_OLD,
    };
    let expected = ExecuteStatementOutput {
        items: vec![row("a")],
        next_token: Some("next".into()),
        last_evaluated_key: Some(row("last")),
        consumed_capacity: Some(capacity("t")),
    };
    assert_eq!(backend.execute_statement(input).await.unwrap(), expected);
    let sent = json!({
        "Statement": "SELECT * FROM t WHERE pk = ?", "Parameters": [{"S": "a"}], "ConsistentRead": true,
        "NextToken": "page", "Limit": 5, "ReturnConsumedCapacity": "TOTAL",
        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
    });
    assert_sent(&canned, "ExecuteStatement", sent);

    let statement = || ParameterizedStatement {
        statement: "DELETE FROM t WHERE pk = ?".into(),
        parameters: vec![AttributeValue::s("a")],
        consistent_read: true,
        return_values_on_condition_check_failure: ALL_OLD,
    };
    let statement_json = json!({
        "Statement": "DELETE FROM t WHERE pk = ?", "Parameters": [{"S": "a"}],
        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
    });
    let answer = json!({
        "Responses": [
            {"TableName": "t", "Item": row_json("a")},
            {"TableName": "u", "Error": {"Code": "ConditionalCheckFailed", "Message": "no", "Item": row_json("b")}},
        ],
        "ConsumedCapacity": [capacity_json("t")],
    });
    let (backend, canned) = answering(answer).await;
    let input = BatchExecuteStatementInput {
        statements: vec![statement()],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    let error =
        BatchStatementError { code: "ConditionalCheckFailed".into(), message: Some("no".into()), item: Some(row("b")) };
    let expected = BatchExecuteStatementOutput {
        responses: vec![
            BatchStatementResponse { error: None, table_name: Some("t".into()), item: Some(row("a")) },
            BatchStatementResponse { error: Some(error), table_name: Some("u".into()), item: None },
        ],
        consumed_capacity: vec![capacity("t")],
    };
    assert_eq!(backend.batch_execute_statement(input).await.unwrap(), expected);
    let sent = with(statement_json.clone(), json!({"ConsistentRead": true}));
    assert_sent(&canned, "BatchExecuteStatement", json!({"Statements": [sent], "ReturnConsumedCapacity": "TOTAL"}));

    let answer = json!({"Responses": [{"Item": row_json("a")}, {}], "ConsumedCapacity": [capacity_json("t")]});
    let (backend, canned) = answering(answer).await;
    let input = ExecuteTransactionInput {
        transact_statements: vec![statement()],
        client_request_token: Some("token".into()),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    let expected =
        ExecuteTransactionOutput { responses: vec![Some(row("a")), None], consumed_capacity: vec![capacity("t")] };
    assert_eq!(backend.execute_transaction(input).await.unwrap(), expected);
    let sent = json!({
        "TransactStatements": [statement_json], "ClientRequestToken": "token", "ReturnConsumedCapacity": "TOTAL",
    });
    assert_sent(&canned, "ExecuteTransaction", sent);
}

#[tokio::test]
async fn refused_conditions_carry_the_item_and_cancelled_transactions_their_reasons() {
    let refused = |code: &str, fields: Value| {
        let kind = json!({"__type": format!("com.amazonaws.dynamodb.v20120810#{code}"), "message": "refused"});
        Canned::backend([(400, with(kind, fields))])
    };
    let failed = || refused("ConditionalCheckFailedException", json!({"Item": row_json("stored")}));
    let errors = [
        failed().await.0.put_item(PutItemInput { table_name: "t".into(), ..Default::default() }).await.unwrap_err(),
        failed()
            .await
            .0
            .update_item(UpdateItemInput { table_name: "t".into(), ..Default::default() })
            .await
            .unwrap_err(),
        failed()
            .await
            .0
            .delete_item(DeleteItemInput { table_name: "t".into(), ..Default::default() })
            .await
            .unwrap_err(),
        failed()
            .await
            .0
            .execute_statement(ExecuteStatementInput { statement: "SELECT 1".into(), ..Default::default() })
            .await
            .unwrap_err(),
    ];
    for error in errors {
        let Error::Service(service) = &error else { panic!("{error:?}") };
        assert_eq!(service.kind, ErrorKind::ConditionalCheckFailed);
        assert_eq!(service.item, Some(row("stored")), "{error:?}");
    }

    let canceled = || {
        let reason = json!({"Code": "ConditionalCheckFailed", "Message": "why", "Item": row_json("stored")});
        refused("TransactionCanceledException", json!({"CancellationReasons": [{"Code": "None"}, reason]}))
    };
    let errors = [
        canceled().await.0.transact_get_items(TransactGetItemsInput::default()).await.unwrap_err(),
        canceled().await.0.transact_write_items(TransactWriteItemsInput::default()).await.unwrap_err(),
        canceled().await.0.execute_transaction(ExecuteTransactionInput::default()).await.unwrap_err(),
    ];
    for error in errors {
        let Error::Service(service) = &error else { panic!("{error:?}") };
        assert_eq!(service.kind, ErrorKind::TransactionCanceled);
        let [none, reason] = service.cancellation_reasons.as_slice() else { panic!("{error:?}") };
        assert_eq!((none.code.as_str(), &none.item), ("None", &None));
        assert_eq!((reason.code.as_str(), &reason.item), ("ConditionalCheckFailed", &Some(row("stored"))));
        assert_eq!(reason.message.as_deref(), Some("why"));
    }
}

fn keys(partition: &str, sort: Option<&str>) -> KeySchema {
    KeySchema { partition_key: partition.into(), sort_key: sort.map(Into::into) }
}

fn keys_json(partition: &str, sort: &str) -> Value {
    json!([{"AttributeName": partition, "KeyType": "HASH"}, {"AttributeName": sort, "KeyType": "RANGE"}])
}

const fn throughput(read: i64, write: i64) -> ProvisionedThroughput {
    ProvisionedThroughput { read_capacity_units: read, write_capacity_units: write }
}

const fn on_demand(read: i64, write: i64) -> OnDemandThroughput {
    OnDemandThroughput { max_read_request_units: Some(read), max_write_request_units: Some(write) }
}

fn sse() -> SseSpecification {
    SseSpecification { enabled: true, sse_type: Some("KMS".into()), kms_master_key_id: Some("key".into()) }
}

fn global() -> GlobalSecondaryIndex {
    GlobalSecondaryIndex {
        index_name: "global".into(),
        key_schema: keys("g", Some("h")),
        projection: Projection { projection_type: ProjectionType::Include, non_key_attributes: vec!["x".into()] },
        provisioned_throughput: Some(throughput(3, 4)),
        on_demand_throughput: Some(on_demand(5, 6)),
    }
}

fn global_json() -> Value {
    json!({
        "IndexName": "global", "KeySchema": keys_json("g", "h"),
        "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["x"]},
        "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4},
        "OnDemandThroughput": {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 6},
    })
}

/// A description with a value for every field that is read, and what is read.
fn table_json() -> Value {
    json!({
        "TableName": "t", "TableArn": "arn:t", "TableId": "id", "TableStatus": "UPDATING", "CreationDateTime": 1.5,
        "KeySchema": keys_json("p", "s"), "AttributeDefinitions": [{"AttributeName": "p", "AttributeType": "N"}],
        "ItemCount": 11, "TableSizeBytes": 12, "BillingModeSummary": {"BillingMode": "PROVISIONED"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 2},
        "OnDemandThroughput": {"MaxReadRequestUnits": 7, "MaxWriteRequestUnits": 8},
        "GlobalSecondaryIndexes": [with(global_json(), json!({
            "IndexStatus": "CREATING", "Backfilling": true, "ItemCount": 13, "IndexSizeBytes": 14, "IndexArn": "arn:g",
        }))],
        "LocalSecondaryIndexes": [{
            "IndexName": "local", "KeySchema": keys_json("p", "l"), "Projection": {"ProjectionType": "KEYS_ONLY"},
            "ItemCount": 15, "IndexSizeBytes": 16, "IndexArn": "arn:l",
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
        "LatestStreamArn": "arn:stream", "LatestStreamLabel": "label",
        "SSEDescription": {"Status": "ENABLED", "SSEType": "KMS", "KMSMasterKeyArn": "arn:key"},
        "TableClassSummary": {"TableClass": "STANDARD_INFREQUENT_ACCESS"}, "DeletionProtectionEnabled": true,
    })
}

fn table() -> TableDescription {
    TableDescription {
        table_name: "t".into(),
        table_arn: Some("arn:t".into()),
        table_id: Some("id".into()),
        table_status: TableStatus::Updating,
        creation_date_time: Some(1.5),
        key_schema: keys("p", Some("s")),
        attribute_definitions: vec![AttributeDefinition { name: "p".into(), attribute_type: ScalarType::N }],
        item_count: 11,
        table_size_bytes: 12,
        billing_mode: BillingMode::Provisioned,
        provisioned_throughput: Some(throughput(1, 2)),
        on_demand_throughput: Some(on_demand(7, 8)),
        global_secondary_indexes: vec![IndexDescription {
            index_name: "global".into(),
            key_schema: keys("g", Some("h")),
            projection: global().projection,
            index_status: Some(IndexStatus::Creating),
            item_count: 13,
            index_size_bytes: 14,
            index_arn: Some("arn:g".into()),
            provisioned_throughput: Some(throughput(3, 4)),
            on_demand_throughput: Some(on_demand(5, 6)),
            backfilling: true,
        }],
        local_secondary_indexes: vec![IndexDescription {
            index_name: "local".into(),
            key_schema: keys("p", Some("l")),
            projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: Vec::new() },
            index_status: None,
            item_count: 15,
            index_size_bytes: 16,
            index_arn: Some("arn:l".into()),
            provisioned_throughput: None,
            on_demand_throughput: None,
            backfilling: false,
        }],
        stream_specification: Some(StreamSpecification { enabled: true, view_type: Some(StreamViewType::NewImage) }),
        latest_stream_arn: Some("arn:stream".into()),
        latest_stream_label: Some("label".into()),
        sse_description: Some(SseDescription {
            status: Some("ENABLED".into()),
            sse_type: Some("KMS".into()),
            kms_master_key_arn: Some("arn:key".into()),
        }),
        table_class: Some(TableClass::StandardInfrequentAccess),
        deletion_protection_enabled: true,
    }
}

#[tokio::test]
async fn tables() {
    let settings = json!({
        "AttributeDefinitions": [{"AttributeName": "p", "AttributeType": "N"}], "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 2},
        "OnDemandThroughput": {"MaxReadRequestUnits": 7, "MaxWriteRequestUnits": 8},
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "OLD_IMAGE"},
        "SSESpecification": {"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": "key"},
        "TableClass": "STANDARD_INFREQUENT_ACCESS", "DeletionProtectionEnabled": true, "TableName": "t",
    });
    let definitions = vec![AttributeDefinition { name: "p".into(), attribute_type: ScalarType::N }];
    let stream = StreamSpecification { enabled: true, view_type: Some(StreamViewType::OldImage) };
    let (backend, canned) = answering(json!({"TableDescription": table_json()})).await;
    let input = CreateTableInput {
        table_name: "t".into(),
        attribute_definitions: definitions.clone(),
        key_schema: keys("p", Some("s")),
        local_secondary_indexes: vec![LocalSecondaryIndex {
            index_name: "local".into(),
            key_schema: keys("p", Some("l")),
            projection: Projection::all(),
        }],
        global_secondary_indexes: vec![global()],
        billing_mode: BillingMode::Provisioned,
        provisioned_throughput: Some(throughput(1, 2)),
        on_demand_throughput: Some(on_demand(7, 8)),
        stream_specification: Some(stream),
        sse_specification: Some(sse()),
        tags: [("team".into(), "a".into())].into(),
        table_class: Some(TableClass::StandardInfrequentAccess),
        deletion_protection_enabled: true,
    };
    assert_eq!(backend.create_table(input).await.unwrap(), table());
    let local =
        json!({"IndexName": "local", "KeySchema": keys_json("p", "l"), "Projection": {"ProjectionType": "ALL"}});
    let fields = json!({
        "KeySchema": keys_json("p", "s"), "LocalSecondaryIndexes": [local], "GlobalSecondaryIndexes": [global_json()],
        "Tags": [{"Key": "team", "Value": "a"}],
    });
    assert_sent(&canned, "CreateTable", with(settings.clone(), fields));

    let (backend, canned) = answering(json!({"TableDescription": table_json()})).await;
    let input = UpdateTableInput {
        table_name: "t".into(),
        attribute_definitions: definitions,
        billing_mode: Some(BillingMode::Provisioned),
        provisioned_throughput: Some(throughput(1, 2)),
        on_demand_throughput: Some(on_demand(7, 8)),
        global_secondary_index_updates: vec![
            GlobalSecondaryIndexUpdate::Create(global()),
            GlobalSecondaryIndexUpdate::Update {
                index_name: "other".into(),
                provisioned_throughput: Some(throughput(3, 4)),
                on_demand_throughput: Some(on_demand(5, 6)),
            },
            GlobalSecondaryIndexUpdate::Delete { index_name: "gone".into() },
        ],
        stream_specification: Some(stream),
        sse_specification: Some(sse()),
        table_class: Some(TableClass::StandardInfrequentAccess),
        deletion_protection_enabled: Some(true),
    };
    assert_eq!(backend.update_table(input).await.unwrap(), table());
    let update = json!({
        "IndexName": "other", "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4},
        "OnDemandThroughput": {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 6},
    });
    let updates = json!([{"Create": global_json()}, {"Update": update}, {"Delete": {"IndexName": "gone"}}]);
    assert_sent(&canned, "UpdateTable", with(settings, json!({"GlobalSecondaryIndexUpdates": updates})));

    let (backend, canned) = answering(json!({"Table": table_json()})).await;
    assert_eq!(backend.describe_table("t").await.unwrap(), table());
    assert_sent(&canned, "DescribeTable", json!({"TableName": "t"}));
    // DynamoDB reports 0 and 0 units for a table and an index that are billed on demand.
    let mut answer = table_json();
    let none = json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 0});
    answer["ProvisionedThroughput"] = none.clone();
    answer["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"] = none;
    let (backend, _canned) = answering(json!({"Table": answer})).await;
    let described = backend.describe_table("t").await.unwrap();
    assert_eq!(described.provisioned_throughput, None);
    assert_eq!(described.global_secondary_indexes[0].provisioned_throughput, None);
    let (backend, canned) = answering(json!({"TableDescription": table_json()})).await;
    assert_eq!(backend.delete_table("t").await.unwrap(), table());
    assert_sent(&canned, "DeleteTable", json!({"TableName": "t"}));

    let (backend, canned) = answering(json!({"TableNames": ["a", "b"], "LastEvaluatedTableName": "b"})).await;
    let input = ListTablesInput { exclusive_start_table_name: Some("start".into()), limit: Some(2) };
    let expected =
        ListTablesOutput { table_names: vec!["a".into(), "b".into()], last_evaluated_table_name: Some("b".into()) };
    assert_eq!(backend.list_tables(input).await.unwrap(), expected);
    assert_sent(&canned, "ListTables", json!({"ExclusiveStartTableName": "start", "Limit": 2}));
}

#[tokio::test]
async fn time_to_live_and_tags() {
    let specification = json!({"Enabled": true, "AttributeName": "expires"});
    let (backend, canned) = answering(json!({"TimeToLiveSpecification": specification})).await;
    let input = UpdateTimeToLiveInput { table_name: "t".into(), enabled: true, attribute_name: "expires".into() };
    let expected = TimeToLiveDescription { status: TimeToLiveStatus::Enabled, attribute_name: Some("expires".into()) };
    assert_eq!(backend.update_time_to_live(input).await.unwrap(), expected);
    assert_sent(&canned, "UpdateTimeToLive", json!({"TableName": "t", "TimeToLiveSpecification": specification}));

    let description = json!({"TimeToLiveStatus": "DISABLING", "AttributeName": "expires"});
    let (backend, canned) = answering(json!({"TimeToLiveDescription": description})).await;
    let expected =
        TimeToLiveDescription { status: TimeToLiveStatus::Disabling, attribute_name: Some("expires".into()) };
    assert_eq!(backend.describe_time_to_live("t").await.unwrap(), expected);
    assert_sent(&canned, "DescribeTimeToLive", json!({"TableName": "t"}));

    let (backend, canned) = answering(json!({})).await;
    backend.tag_resource("arn:t", [("team".into(), "a".into())].into()).await.unwrap();
    assert_sent(&canned, "TagResource", json!({"ResourceArn": "arn:t", "Tags": [{"Key": "team", "Value": "a"}]}));
    let (backend, canned) = answering(json!({})).await;
    backend.untag_resource("arn:t", vec!["team".into()]).await.unwrap();
    assert_sent(&canned, "UntagResource", json!({"ResourceArn": "arn:t", "TagKeys": ["team"]}));

    let (backend, canned) = answering(json!({"Tags": [{"Key": "team", "Value": "a"}], "NextToken": "next"})).await;
    let expected = ListTagsOutput { tags: [("team".into(), "a".into())].into(), next_token: Some("next".into()) };
    assert_eq!(backend.list_tags_of_resource("arn:t", Some("page".into())).await.unwrap(), expected);
    assert_sent(&canned, "ListTagsOfResource", json!({"ResourceArn": "arn:t", "NextToken": "page"}));
}

fn details_json() -> Value {
    json!({
        "BackupArn": "arn:b", "BackupName": "nightly", "BackupSizeBytes": 21, "BackupStatus": "CREATING",
        "BackupType": "SYSTEM", "BackupCreationDateTime": 2.5, "BackupExpiryDateTime": 3.5,
    })
}

fn details() -> BackupDetails {
    BackupDetails {
        backup_arn: "arn:b".into(),
        backup_name: "nightly".into(),
        backup_size_bytes: Some(21),
        backup_status: BackupStatus::Creating,
        backup_type: BackupType::System,
        backup_creation_date_time: 2.5,
        backup_expiry_date_time: Some(3.5),
    }
}

#[tokio::test]
async fn backups() {
    let (backend, canned) = answering(json!({"BackupDetails": details_json()})).await;
    assert_eq!(backend.create_backup("t", "nightly").await.unwrap(), details());
    assert_sent(&canned, "CreateBackup", json!({"TableName": "t", "BackupName": "nightly"}));

    let source = json!({
        "TableName": "t", "TableArn": "arn:t", "TableId": "id", "KeySchema": keys_json("p", "s"), "ItemCount": 22,
        "TableCreationDateTime": 1.5, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 2},
    });
    let features = json!({"GlobalSecondaryIndexes": [global_json()]});
    let answer = json!({"BackupDescription": {
        "BackupDetails": details_json(), "SourceTableDetails": source, "SourceTableFeatureDetails": features,
    }});
    let expected = BackupDescription {
        details: details(),
        table_name: "t".into(),
        table_arn: Some("arn:t".into()),
        table_id: Some("id".into()),
        key_schema: Some(keys("p", Some("s"))),
        item_count: Some(22),
        billing_mode: Some(BillingMode::Provisioned), // no BillingMode, but a capacity
        global_secondary_indexes: vec![global()],
    };
    // An on-demand table: 0/0 is no capacity.
    let none = json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 0});
    let mut on_demand = answer.clone();
    let description = &mut on_demand["BackupDescription"];
    description["SourceTableDetails"]["BillingMode"] = "PAY_PER_REQUEST".into();
    description["SourceTableDetails"]["ProvisionedThroughput"] = none.clone();
    description["SourceTableFeatureDetails"]["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"] = none;
    let (backend, _) = answering(on_demand).await;
    let described = backend.describe_backup("arn:b").await.unwrap();
    assert_eq!(described.billing_mode, Some(BillingMode::PayPerRequest));
    let index = GlobalSecondaryIndex { provisioned_throughput: None, ..global() };
    assert_eq!(described.global_secondary_indexes, [index]);

    let (backend, canned) = answering(answer.clone()).await;
    assert_eq!(backend.describe_backup("arn:b").await.unwrap(), expected);
    assert_sent(&canned, "DescribeBackup", json!({"BackupArn": "arn:b"}));
    let (backend, canned) = answering(answer).await;
    assert_eq!(backend.delete_backup("arn:b").await.unwrap(), expected);
    assert_sent(&canned, "DeleteBackup", json!({"BackupArn": "arn:b"}));

    let summary = with(details_json(), json!({"TableName": "t", "TableArn": "arn:t"}));
    let (backend, canned) =
        answering(json!({"BackupSummaries": [summary], "LastEvaluatedBackupArn": "arn:last"})).await;
    let input = ListBackupsInput {
        table_name: Some("t".into()),
        limit: Some(2),
        exclusive_start_backup_arn: Some("arn:start".into()),
        backup_type: Some(BackupTypeFilter::All),
        time_range_lower_bound: Some(4.5),
        time_range_upper_bound: Some(5.5),
    };
    let summary = BackupSummary { details: details(), table_name: "t".into(), table_arn: Some("arn:t".into()) };
    let expected = ListBackupsOutput { backups: vec![summary], last_evaluated_backup_arn: Some("arn:last".into()) };
    assert_eq!(backend.list_backups(input).await.unwrap(), expected);
    let sent = json!({
        "TableName": "t", "Limit": 2, "ExclusiveStartBackupArn": "arn:start", "BackupType": "ALL",
        "TimeRangeLowerBound": 4.5, "TimeRangeUpperBound": 5.5,
    });
    assert_sent(&canned, "ListBackups", sent);
}

#[tokio::test]
async fn point_in_time_recovery_and_restores() {
    let recovery = json!({
        "PointInTimeRecoveryStatus": "ENABLED", "RecoveryPeriodInDays": 9, "EarliestRestorableDateTime": 6.5,
        "LatestRestorableDateTime": 7.5,
    });
    let answer = json!({"ContinuousBackupsDescription": {
        "ContinuousBackupsStatus": "ENABLED", "PointInTimeRecoveryDescription": recovery,
    }});
    let expected = ContinuousBackupsDescription {
        continuous_backups_status: ContinuousBackupsStatus::Enabled,
        point_in_time_recovery_status: ContinuousBackupsStatus::Enabled,
        recovery_period_in_days: Some(9),
        earliest_restorable_date_time: Some(6.5),
        latest_restorable_date_time: Some(7.5),
    };
    let (backend, canned) = answering(answer.clone()).await;
    assert_eq!(backend.describe_continuous_backups("t").await.unwrap(), expected);
    assert_sent(&canned, "DescribeContinuousBackups", json!({"TableName": "t"}));
    let (backend, canned) = answering(answer).await;
    assert_eq!(backend.update_continuous_backups("t", true, Some(9)).await.unwrap(), expected);
    let specification = json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 9});
    let sent = json!({"TableName": "t", "PointInTimeRecoverySpecification": specification});
    assert_sent(&canned, "UpdateContinuousBackups", sent);

    // A table without point-in-time recovery: the two statuses differ.
    let recovery = json!({"PointInTimeRecoveryStatus": "DISABLED"});
    let description = json!({"ContinuousBackupsStatus": "ENABLED", "PointInTimeRecoveryDescription": recovery});
    let (backend, _) = answering(json!({"ContinuousBackupsDescription": description})).await;
    let expected = ContinuousBackupsDescription {
        continuous_backups_status: ContinuousBackupsStatus::Enabled,
        point_in_time_recovery_status: ContinuousBackupsStatus::Disabled,
        recovery_period_in_days: None,
        earliest_restorable_date_time: None,
        latest_restorable_date_time: None,
    };
    assert_eq!(backend.describe_continuous_backups("t").await.unwrap(), expected);

    let overrides = || RestoreOverrides {
        billing_mode: Some(BillingMode::Provisioned),
        provisioned_throughput: Some(throughput(1, 2)),
        global_secondary_indexes: Some(vec![global()]),
        sse_specification: Some(sse()),
    };
    let common = json!({
        "TargetTableName": "restored", "BillingModeOverride": "PROVISIONED",
        "ProvisionedThroughputOverride": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 2},
        "GlobalSecondaryIndexOverride": [global_json()],
        "SSESpecificationOverride": {"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": "key"},
    });
    let (backend, canned) = answering(json!({"TableDescription": table_json()})).await;
    let input = RestoreTableFromBackupInput {
        target_table_name: "restored".into(),
        backup_arn: "arn:b".into(),
        overrides: overrides(),
    };
    assert_eq!(backend.restore_table_from_backup(input).await.unwrap(), table());
    assert_sent(&canned, "RestoreTableFromBackup", with(common.clone(), json!({"BackupArn": "arn:b"})));

    for (latest, date) in [(true, None), (false, Some(8.5))] {
        let (backend, canned) = answering(json!({"TableDescription": table_json()})).await;
        let input = RestoreTableToPointInTimeInput {
            source_table_name: "t".into(),
            target_table_name: "restored".into(),
            use_latest_restorable_time: latest,
            restore_date_time: date,
            overrides: overrides(),
        };
        assert_eq!(backend.restore_table_to_point_in_time(input).await.unwrap(), table());
        let mut sent = with(common.clone(), json!({"SourceTableName": "t", "UseLatestRestorableTime": latest}));
        if let Some(date) = date {
            sent["RestoreDateTime"] = json!(date);
        }
        assert_sent(&canned, "RestoreTableToPointInTime", sent);
    }
}
