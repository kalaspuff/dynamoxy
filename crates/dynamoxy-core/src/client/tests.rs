use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::backend::aws::canned::{Canned, refused};
use crate::backend::memory::{Fault, FaultKind, MemoryBackend};
use crate::config::RetryConfig;
use crate::error::CancellationReason;
use crate::events::EventKind;
use crate::expr::Names;
use crate::types::{
    AttributeDefinition, BatchExecuteStatementInput, BillingMode, CreateTableInput, DeleteItemInput,
    ExecuteStatementInput, GetItemInput, KeySchema, ParameterizedStatement, PutItemInput, ReturnValues,
    ReturnValuesOnConditionCheckFailure, ScalarType, TransactTarget, TransactWriteItem, TransactWriteItemsInput,
    UpdateItemInput, UpdateTableInput, UpdateTimeToLiveInput,
};
use crate::value::{AttributeValue, item};

fn config() -> ClientConfig {
    ClientConfig {
        retry: RetryConfig { max_attempts: 3, base_delay: 0.01, max_delay: 0.1, ..RetryConfig::default() },
        timeout: 1.0,
        ..ClientConfig::default()
    }
}

async fn client_with_table(config: ClientConfig) -> Client {
    let client = Client::memory(config, None).unwrap();
    client.events().set_enabled(EventKind::ALL);
    create_table(&client, "items").await;
    client
}

async fn create_table(client: &Client, name: &str) {
    client
        .create_table(CreateTableInput {
            table_name: name.into(),
            attribute_definitions: vec![AttributeDefinition { name: "pk".into(), attribute_type: ScalarType::S }],
            key_schema: KeySchema { partition_key: "pk".into(), sort_key: None },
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
        })
        .await
        .result
        .unwrap();
    // DynamoDB refuses the reads and writes of a table it is still creating.
    client.wait_for_table(name, true, Duration::from_secs(30)).await.unwrap();
}

fn throttle(operation: &str, times: u32) -> Fault {
    Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Error { code: "ProvisionedThroughputExceededException".into(), message: "slow down".into() },
        times: Some(times),
        after: 0,
    }
}

fn put(key: &str) -> PutItemInput {
    PutItemInput { table_name: "items".into(), item: item([("pk", AttributeValue::s(key))]), ..Default::default() }
}

/// The next call of `operation` runs, and its response is lost.
fn lose(operation: &str) -> Fault {
    Fault { operation: Some(operation.into()), table: None, kind: FaultKind::LoseResponse, times: Some(1), after: 0 }
}

/// The next `times` calls of `operation` fail before sending anything (a refused connection).
fn refuse(operation: &str, times: u32) -> Fault {
    Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::RefuseConnection,
        times: Some(times),
        after: 0,
    }
}

async fn stored(client: &Client, key: &str) -> Option<Item> {
    let input = GetItemInput {
        table_name: "items".into(),
        key: item([("pk", AttributeValue::s(key))]),
        consistent_read: true,
        ..Default::default()
    };
    client.get_item(input).await.result.unwrap().item
}

fn update(key: &str, expression: &str, value: AttributeValue) -> UpdateItemInput {
    UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", AttributeValue::s(key))]),
        update_expression: Some(expression.into()),
        expression_attribute_values: BTreeMap::from([(":v".to_owned(), value)]),
        ..Default::default()
    }
}

fn unknown_item<T: std::fmt::Debug>(call: &Call<T>) -> Option<Item> {
    match &call.result {
        Err(Error::OutcomeUnknown { item, .. }) => item.clone(),
        other => panic!("expected an unknown outcome, got {other:?}"),
    }
}

fn kinds(client: &Client) -> Vec<EventKind> {
    client.events().drain(1000).into_iter().map(|event| event.kind).collect()
}

/// The values of `field` in the events of `kind`.
fn of<'a>(events: &'a [Event], kind: EventKind, field: &str) -> Vec<&'a str> {
    events
        .iter()
        .filter(|event| event.kind == kind)
        .filter_map(|event| event.fields.iter().find(|(name, _)| *name == field).map(|(_, value)| value.as_str()))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn throttled_requests_are_retried_with_events_and_metrics() {
    let client = client_with_table(config()).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(throttle("PutItem", 2)).unwrap();
    let call = client.put_item(put("a")).await;
    assert!(call.result.is_ok());
    assert_eq!((call.stats.attempts, call.stats.throttles), (3, 2));
    assert_eq!(call.stats.requests, 1, "one request, sent three times");
    assert_eq!(
        kinds(&client),
        [EventKind::RequestThrottled, EventKind::RequestRetry, EventKind::RequestThrottled, EventKind::RequestRetry]
    );
    let snapshot = client.metrics().snapshot();
    let (_, put_metrics) = snapshot.operations.iter().find(|(name, _)| *name == "PutItem").unwrap();
    assert_eq!((put_metrics.calls, put_metrics.attempts, put_metrics.throttles, put_metrics.errors), (1, 3, 2, 0));
}

#[tokio::test(start_paused = true)]
async fn retries_stop_at_max_attempts() {
    let client = client_with_table(config()).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(throttle("PutItem", 10)).unwrap();
    let call = client.put_item(put("a")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
    assert_eq!(call.stats.attempts, 3);
    assert_eq!(kinds(&client).last(), Some(&EventKind::RequestGaveUp));
}

#[tokio::test(start_paused = true)]
async fn non_retryable_errors_fail_at_once() {
    let client = client_with_table(config()).await;
    let call = client
        .get_item(GetItemInput { table_name: "missing".into(), key: item([("pk", "x".into())]), ..Default::default() })
        .await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ResourceNotFound));
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn attempts_time_out_and_timeouts_are_retried() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    backend
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = client.put_item(put("a")).await;
    assert!(call.result.is_ok(), "the second attempt succeeds");
    assert_eq!(call.stats.attempts, 2);

    let strict =
        client_with_table(ClientConfig { retry: RetryConfig { retry_timeouts: false, ..config().retry }, ..config() })
            .await;
    strict
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = strict.put_item(put("a")).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn without_retries_of_timeouts_writes_that_may_have_been_applied_are_unknown() {
    let client =
        client_with_table(ClientConfig { retry: RetryConfig { retry_timeouts: false, ..config().retry }, ..config() })
            .await;
    let backend = client.memory_backend().unwrap();
    client.put_item(put("a")).await.result.unwrap();
    kinds(&client);

    // An increment, a SET and a put whose responses were lost: each was applied, and none is
    // sent again or reported as retryable.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert!(!call.result.as_ref().unwrap_err().is_retryable());
    assert_eq!(call.stats.attempts, 1);
    assert_eq!(stored(&client, "a").await.unwrap().get("n"), Some(&AttributeValue::n(1)));

    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(update("a", "SET s = :v", AttributeValue::s("x"))).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
    assert_eq!(stored(&client, "a").await.unwrap().get("s"), Some(&AttributeValue::s("x")));

    backend.inject_fault(lose("PutItem")).unwrap();
    let call = client.put_item(put("b")).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
    assert!(stored(&client, "b").await.is_some());
    assert_eq!(kinds(&client), [EventKind::RequestOutcomeUnknown; 3]);

    // Reads keep their retryable transport error.
    backend.inject_fault(lose("GetItem")).unwrap();
    let input =
        GetItemInput { table_name: "items".into(), key: item([("pk", AttributeValue::s("a"))]), ..Default::default() };
    let call = client.get_item(input).await;
    assert!(matches!(call.result, Err(Error::Transport { retryable: true, .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
    assert!(kinds(&client).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_condition_after_an_attempt_that_may_have_been_applied_is_an_unknown_outcome() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let create = |key: &str| PutItemInput {
        condition_expression: Some("attribute_not_exists(pk)".into()),
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..put(key)
    };
    // The first attempt creates the item and its response is lost; the second one finds the item
    // the first one created.
    backend.inject_fault(lose("PutItem")).unwrap();
    kinds(&client);
    let call = client.put_item(create("a")).await;
    assert_eq!(unknown_item(&call), Some(item([("pk", AttributeValue::s("a"))])));
    assert_eq!(call.stats.attempts, 2);
    assert!(kinds(&client).contains(&EventKind::RequestOutcomeUnknown));
    assert!(stored(&client, "a").await.is_some());

    // Without a lost response, and after throttling (which applies nothing), the failure stands.
    let call = client.put_item(create("a")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ConditionalCheckFailed));
    backend.inject_fault(throttle("PutItem", 1)).unwrap();
    let call = client.put_item(create("a")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ConditionalCheckFailed));
    assert_eq!(call.stats.attempts, 2);

    // A 5xx may have been applied too ("the operation may have succeeded or failed").
    backend
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = client.put_item(create("a")).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
}

#[tokio::test(start_paused = true)]
async fn updates_that_would_apply_twice_are_not_sent_again() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    client
        .put_item(PutItemInput {
            item: item([("pk", AttributeValue::s("a")), ("n", AttributeValue::n(0))]),
            ..put("a")
        })
        .await
        .result
        .unwrap();
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert_eq!(unknown_item(&call), None);
    assert_eq!(call.stats.attempts, 1, "not sent again");
    assert_eq!(stored(&client, "a").await.unwrap()["n"], AttributeValue::n(1), "applied once");

    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(update("a", "SET label = :v", AttributeValue::s("x"))).await;
    assert!(call.result.is_ok(), "an idempotent update is sent again");
    assert_eq!(call.stats.attempts, 2);
}

#[tokio::test(start_paused = true)]
async fn old_values_after_an_attempt_that_may_have_been_applied_are_unknown() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let versioned = |version: i64| item([("pk", AttributeValue::s("b")), ("v", AttributeValue::n(version))]);
    client.put_item(PutItemInput { item: versioned(1), ..put("b") }).await.result.unwrap();

    // The second attempt returns, as the old item, what the first one wrote.
    backend.inject_fault(lose("PutItem")).unwrap();
    let call =
        client.put_item(PutItemInput { item: versioned(2), return_values: ReturnValues::AllOld, ..put("b") }).await;
    assert_eq!(unknown_item(&call), Some(versioned(2)));

    // New values are the same however often an idempotent update was applied.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let new =
        UpdateItemInput { return_values: ReturnValues::AllNew, ..update("b", "SET v = :v", AttributeValue::n(3)) };
    assert_eq!(client.update_item(new).await.result.unwrap().attributes, Some(versioned(3)));

    // The first attempt deleted the item: the second one finds nothing to return.
    backend.inject_fault(lose("DeleteItem")).unwrap();
    let delete = DeleteItemInput {
        table_name: "items".into(),
        key: item([("pk", AttributeValue::s("b"))]),
        return_values: ReturnValues::AllOld,
        ..Default::default()
    };
    let call = client.delete_item(delete).await;
    assert_eq!(unknown_item(&call), None);
    assert!(stored(&client, "b").await.is_none());
}

#[tokio::test(start_paused = true)]
async fn set_changes_of_list_elements_are_not_sent_again() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let tags = |tags: &[&str]| AttributeValue::Ss(tags.iter().map(|&tag| tag.to_owned()).collect());
    let stored_list =
        |list: &[AttributeValue]| item([("pk", AttributeValue::s("a")), ("l", AttributeValue::L(list.to_vec()))]);
    // (the list, the clause, the statement, the list with it applied once)
    let cases = [
        (
            vec![tags(&["x"]), tags(&["x", "y"])],
            "DELETE l[0] :v",
            "UPDATE items SET l[0] = set_delete(l[0], <<'x'>>) WHERE pk = 'a'",
            vec![tags(&["x", "y"])],
        ),
        (
            vec![AttributeValue::n(1)],
            "ADD l[5] :v",
            "UPDATE items SET l[5] = set_add(l[5], <<'x'>>) WHERE pk = 'a'",
            vec![AttributeValue::n(1), tags(&["x"])],
        ),
    ];
    for (before, clause, statement, after) in cases {
        let before = PutItemInput { item: stored_list(&before), ..put("a") };
        client.put_item(before.clone()).await.result.unwrap();
        backend.inject_fault(lose("UpdateItem")).unwrap();
        let call = client.update_item(update("a", clause, tags(&["x"]))).await;
        unknown_item(&call);
        assert_eq!(call.stats.attempts, 1, "{clause}");
        assert_eq!(stored(&client, "a").await, Some(stored_list(&after)), "{clause}");

        client.put_item(before).await.result.unwrap();
        backend.inject_fault(lose("ExecuteStatement")).unwrap();
        let input = ExecuteStatementInput { statement: statement.into(), ..Default::default() };
        let call = client.execute_statement(input).await;
        unknown_item(&call);
        assert_eq!(call.stats.attempts, 1, "{statement}");
        assert_eq!(stored(&client, "a").await, Some(stored_list(&after)), "{statement}");
    }
}

#[tokio::test(start_paused = true)]
async fn updated_old_values_after_a_lost_answer_are_unknown_unless_none_can_be_missing() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let tags = AttributeValue::Ss(vec!["x".into()]);
    let coupon = item([("pk", AttributeValue::s("a")), ("code", AttributeValue::s("SECRET")), ("tags", tags.clone())]);
    let updated_old = |expression: &str| UpdateItemInput {
        return_values: ReturnValues::UpdatedOld,
        ..update("a", expression, tags.clone())
    };

    // The first attempt took the values away, so the second one finds none to return.
    for expression in ["REMOVE code", "DELETE tags :v", "REMOVE code DELETE tags :v"] {
        client.put_item(PutItemInput { item: coupon.clone(), ..put("a") }).await.result.unwrap();
        backend.inject_fault(lose("UpdateItem")).unwrap();
        let mut input = updated_old(expression);
        if !expression.contains(":v") {
            input.expression_attribute_values.clear();
        }
        let call = client.update_item(input).await;
        assert_eq!(unknown_item(&call), None, "{expression}");
        assert_eq!(call.stats.attempts, 2, "{expression}");
    }

    // The second attempt returns what the first one wrote.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(updated_old("SET label = :v")).await;
    assert_eq!(unknown_item(&call), Some(item([("label", tags.clone())])));

    // None after a SET: an attempt that was applied would have left a value, so none was before.
    backend.inject_fault(fail("UpdateItem", "InternalServerError", 1)).unwrap();
    let call = client.update_item(updated_old("SET note = :v REMOVE gone")).await;
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(call.result.unwrap().attributes, None);
}

#[tokio::test(start_paused = true)]
async fn transactions_are_sent_again_with_their_token() {
    let client = client_with_table(config()).await;
    client.memory_backend().unwrap().inject_fault(lose("TransactWriteItems")).unwrap();
    let target = TransactTarget {
        table_name: "items".into(),
        condition_expression: Some("attribute_not_exists(pk)".into()),
        ..Default::default()
    };
    let input = TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put { target, item: item([("pk", AttributeValue::s("t"))]) }],
        ..Default::default()
    };
    let call = client.transact_write_items(input).await;
    assert!(call.result.is_ok(), "the token makes the second attempt return the first one's success");
    assert_eq!(call.stats.attempts, 2);
}

#[tokio::test(start_paused = true)]
async fn partiql_writes_follow_the_same_rules() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let statement = |text: &str| ExecuteStatementInput { statement: text.into(), ..Default::default() };

    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("INSERT INTO items VALUE {'pk': 'p', 'n': 0}")).await;
    unknown_item(&call);
    assert_eq!(call.stats.attempts, 2, "an INSERT is sent again; its DuplicateItem settles nothing");

    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("UPDATE items SET n = n + 1 WHERE pk = 'p'")).await;
    unknown_item(&call);
    assert_eq!(call.stats.attempts, 1);
    assert_eq!(stored(&client, "p").await.unwrap()["n"], AttributeValue::n(1));

    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("SELECT * FROM items WHERE pk = 'p'")).await;
    assert_eq!(call.result.unwrap().items.len(), 1);

    backend.inject_fault(lose("BatchExecuteStatement")).unwrap();
    let insert =
        ParameterizedStatement { statement: "INSERT INTO items VALUE {'pk': 'q'}".into(), ..Default::default() };
    let call = client
        .batch_execute_statement(BatchExecuteStatementInput { statements: vec![insert], ..Default::default() })
        .await;
    unknown_item(&call);
    assert_eq!(call.stats.attempts, 1, "a batch with writes is not sent again");
}

fn fail(operation: &str, code: &str, times: u32) -> Fault {
    Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Error { code: code.into(), message: "injected".into() },
        times: Some(times),
        after: 0,
    }
}

#[tokio::test(start_paused = true)]
async fn writes_that_run_out_of_attempts_after_one_that_may_have_been_applied_are_unknown() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let create = PutItemInput { condition_expression: Some("attribute_not_exists(pk)".into()), ..put("a") };

    // The first attempt creates the item and its response is lost; the others are throttled.
    backend.inject_fault(lose("PutItem")).unwrap();
    backend.inject_fault(throttle("PutItem", 2)).unwrap();
    kinds(&client);
    let call = client.put_item(create.clone()).await;
    assert_eq!(unknown_item(&call), None);
    assert_eq!(call.stats.attempts, 3);
    assert!(kinds(&client).ends_with(&[EventKind::RequestGaveUp, EventKind::RequestOutcomeUnknown]));
    assert!(stored(&client, "a").await.is_some());

    // A transaction whose first attempt is still being applied (DynamoDB answers the same token
    // with TransactionInProgressException) is applied, whatever the later attempts say.
    backend.inject_fault(lose("TransactWriteItems")).unwrap();
    backend.inject_fault(fail("TransactWriteItems", "TransactionInProgressException", 2)).unwrap();
    let target = TransactTarget { table_name: "items".into(), ..Default::default() };
    let input = TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put { target, item: item([("pk", AttributeValue::s("t"))]) }],
        ..Default::default()
    };
    let call = client.transact_write_items(input).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert!(stored(&client, "t").await.is_some());

    // The last attempt may have been applied too: a 5xx on an update that is not sent again is
    // unknown whichever attempt gets it, also without retries.
    let add = || update("a", "ADD n :v", AttributeValue::n(1));
    backend.inject_fault(throttle("UpdateItem", 2)).unwrap();
    backend.inject_fault(fail("UpdateItem", "InternalServerError", 1)).unwrap();
    let call = client.update_item(add()).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 3);
    let once =
        client_with_table(ClientConfig { retry: RetryConfig { max_attempts: 1, ..config().retry }, ..config() }).await;
    once.memory_backend().unwrap().inject_fault(fail("UpdateItem", "InternalServerError", 1)).unwrap();
    let call = once.update_item(add()).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);

    // Throttling alone applies nothing, and reads have no outcome to lose.
    backend.inject_fault(throttle("PutItem", 3)).unwrap();
    let call = client.put_item(put("b")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
    backend.inject_fault(lose("GetItem")).unwrap();
    backend.inject_fault(throttle("GetItem", 2)).unwrap();
    let call = client.get_item(GetItemInput { table_name: "items".into(), key: put("a").item, ..Default::default() });
    assert_eq!(call.await.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
}

#[tokio::test(start_paused = true)]
async fn calls_in_progress_finish_their_retries_after_close() {
    let client = client_with_table(config()).await;
    // The first attempt takes longer than the timeout; the client is closed meanwhile.
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.put_item(put("a")).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    client.close();
    let call = call.await.unwrap();
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(client.put_item(put("b")).await.result.unwrap_err(), Error::Shutdown, "new calls are refused");
}

#[tokio::test(start_paused = true)]
async fn slow_requests_emit_an_event() {
    let client = client_with_table(ClientConfig { slow_operation_threshold: 0.5, ..config() }).await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_millis(700)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    assert!(client.put_item(put("a")).await.result.is_ok());
    assert_eq!(kinds(&client), [EventKind::RequestSlow]);
}

#[tokio::test(start_paused = true)]
async fn managed_batches_chunk_and_resend_unprocessed_items() {
    let client = client_with_table(ClientConfig { batch_concurrency: 2, ..config() }).await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(2),
            after: 0,
        })
        .unwrap();
    let writes: Vec<(String, WriteRequest)> = (0..60)
        .map(|index| ("items".to_owned(), WriteRequest::Put(item([("pk", AttributeValue::s(format!("k{index}")))]))))
        .collect();
    let call = client.batch_write(writes, ReturnConsumedCapacity::Total).await;
    let result = call.result.unwrap();
    assert!(result.unprocessed.is_empty());
    assert_eq!(call.stats.requests, 5, "3 chunks, 2 of them sent twice because of unprocessed items");
    assert_eq!(result.consumed_capacity[0].capacity_units, 60.0);
    assert_eq!(kinds(&client), [EventKind::BatchUnprocessed, EventKind::BatchUnprocessed]);

    let keys: Vec<Item> = (0..150).map(|index| item([("pk", AttributeValue::s(format!("k{index}")))])).collect();
    let request = BTreeMap::from([("items".to_owned(), KeysAndAttributes { keys, ..Default::default() })]);
    let call = client.batch_get(request, ReturnConsumedCapacity::None).await;
    assert_eq!(call.result.unwrap().items["items"].len(), 60, "keys that do not exist are not returned");
    assert_eq!(call.stats.requests, 2, "150 keys need two requests");
}

#[test]
fn batch_get_chunks_keep_key_order_and_each_tables_settings() {
    let keys = |prefix: &str, count: usize| -> Vec<Item> {
        (0..count).map(|index| item([("pk", AttributeValue::s(format!("{prefix}{index}")))])).collect()
    };
    let names = Names::from([("#n".to_owned(), "name".to_owned())]);
    let first = KeysAndAttributes {
        keys: keys("a", 130),
        consistent_read: true,
        projection_expression: Some("#n".into()),
        expression_attribute_names: names.clone(),
    };
    let second = KeysAndAttributes { keys: keys("b", 140), ..Default::default() };
    let empty = KeysAndAttributes { consistent_read: true, ..Default::default() };
    let request = BTreeMap::from([
        ("first".to_owned(), first.clone()),
        ("second".to_owned(), second.clone()),
        ("third".to_owned(), empty),
    ]);
    let chunks = chunk_keys(request, 100);
    let sizes: Vec<Vec<(&str, usize)>> = chunks
        .iter()
        .map(|chunk| chunk.iter().map(|(table, request)| (table.as_str(), request.keys.len())).collect())
        .collect();
    assert_eq!(sizes, [vec![("first", 100)], vec![("first", 30), ("second", 70)], vec![("second", 70)]]);
    for chunk in &chunks {
        if let Some(request) = chunk.get("first") {
            assert!(request.consistent_read);
            assert_eq!(request.projection_expression.as_deref(), Some("#n"));
            assert_eq!(request.expression_attribute_names, names);
        }
        if let Some(request) = chunk.get("second") {
            assert!(!request.consistent_read);
            assert_eq!(request.projection_expression, None);
            assert!(request.expression_attribute_names.is_empty());
        }
    }
    let rejoined = |table: &str| -> Vec<Item> {
        chunks.iter().filter_map(|chunk| chunk.get(table)).flat_map(|request| request.keys.clone()).collect()
    };
    assert_eq!(rejoined("first"), first.keys, "keys keep their order");
    assert_eq!(rejoined("second"), second.keys);
}

#[tokio::test(start_paused = true)]
async fn batches_report_items_still_unprocessed_after_the_last_round() {
    let client = client_with_table(ClientConfig { batch_max_rounds: 2, ..config() }).await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(5),
            after: 0,
        })
        .unwrap();
    let writes = vec![("items".to_owned(), WriteRequest::Put(item([("pk", AttributeValue::s("a"))])))];
    let result = client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.unprocessed.len(), 1);
    assert_eq!(kinds(&client), [EventKind::BatchUnprocessed, EventKind::BatchIncomplete]);
}

/// `count` puts of keys `{prefix}{index}` into `table`.
fn puts(table: &str, prefix: &str, count: usize) -> Vec<(String, WriteRequest)> {
    (0..count)
        .map(|index| {
            (table.to_owned(), WriteRequest::Put(item([("pk", AttributeValue::s(format!("{prefix}{index}")))])))
        })
        .collect()
}

/// The keys `{prefix}{index}` of `table` (`BatchGetItem` request items).
fn keys(table: &str, prefix: &str, count: usize) -> BTreeMap<String, KeysAndAttributes> {
    let keys = (0..count).map(|index| item([("pk", AttributeValue::s(format!("{prefix}{index}")))])).collect();
    BTreeMap::from([(table.to_owned(), KeysAndAttributes { keys, ..Default::default() })])
}

fn tables_of(writes: &[(String, WriteRequest)]) -> Vec<&str> {
    writes.iter().map(|(table, _)| table.as_str()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_batch_request_that_fails_after_its_attempts_is_sent_again_in_the_next_round() {
    let client = client_with_table(config()).await;
    kinds(&client);
    // Every attempt (3) of the first chunk's request is throttled.
    client.memory_backend().unwrap().inject_fault(throttle("BatchWriteItem", 3)).unwrap();
    let call = client.batch_write(puts("items", "k", 60), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result, BatchWriteResult::default());
    assert_eq!(call.stats.requests, 4, "3 chunks, the first sent again");
    assert_eq!(call.stats.throttles, 3);
    assert!(stored(&client, "k0").await.is_some());
    assert!(stored(&client, "k59").await.is_some());
    assert_eq!(kinds(&client).iter().filter(|kind| **kind == EventKind::BatchUnprocessed).count(), 1);

    client.memory_backend().unwrap().inject_fault(throttle("BatchGetItem", 3)).unwrap();
    let call = client.batch_get(keys("items", "k", 150), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.items["items"].len(), 60);
    assert!(result.unprocessed.is_empty());
    assert_eq!(result.error, None);
    assert_eq!(call.stats.requests, 3, "2 chunks, the first sent again");
}

#[tokio::test(start_paused = true)]
async fn a_batch_reports_the_writes_of_a_request_that_failed_in_every_round_and_makes_the_others() {
    let client = client_with_table(ClientConfig { batch_max_rounds: 2, ..config() }).await;
    create_table(&client, "other").await;
    let memory = client.memory_backend().unwrap();
    memory.inject_fault(Fault { table: Some("other".into()), ..throttle("BatchWriteItem", 6) }).unwrap();
    let mut writes = puts("items", "a", 25);
    writes.extend(puts("other", "b", 25));
    writes.extend(puts("items", "c", 10));
    let result = client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(tables_of(&result.unprocessed), ["other"; 25], "the throttled chunk, and only it");
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::Throttling));
    assert!(stored(&client, "a0").await.is_some());
    assert!(stored(&client, "c9").await.is_some(), "the chunk after the failed one is written");

    memory.inject_fault(Fault { table: Some("other".into()), ..throttle("BatchGetItem", 6) }).unwrap();
    let mut request = keys("items", "a", 100);
    request.extend(keys("other", "b", 5));
    let result = client.batch_get(request, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.items["items"].len(), 25);
    assert_eq!(result.unprocessed["other"].keys.len(), 5);
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::Throttling));
}

#[tokio::test(start_paused = true)]
async fn an_error_that_is_not_retried_stops_a_batch_and_reports_what_is_left() {
    let client = client_with_table(config()).await;
    let mut writes = puts("items", "a", 25);
    writes.extend(puts("missing", "b", 25));
    writes.extend(puts("items", "c", 10));
    let call = client.batch_write(writes, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ResourceNotFound));
    let mut expected = vec!["missing"; 25];
    expected.extend(["items"; 10]);
    assert_eq!(tables_of(&result.unprocessed), expected, "the failed chunk, then the one never sent");
    assert_eq!(call.stats.requests, 2);
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["not_retried", "stopped"]);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "count"), ["25", "10"]);
    assert!(stored(&client, "a24").await.is_some(), "the chunk before is written");
    assert!(stored(&client, "c0").await.is_none());

    let mut request = keys("items", "a", 100);
    request.extend(keys("missing", "b", 100));
    request.extend(keys("other", "c", 3));
    let result = client.batch_get(request, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.items["items"].len(), 25);
    assert_eq!(result.unprocessed["missing"].keys.len(), 100);
    assert_eq!(result.unprocessed["other"].keys.len(), 3, "never sent");
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["not_retried", "stopped"]);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "count"), ["100", "3"]);
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ResourceNotFound));
}

#[tokio::test(start_paused = true)]
async fn concurrent_chunks_in_flight_finish_when_another_fails() {
    // Through `with_backend`, the client sends the chunks concurrently (it does not know the
    // backend applies them one at a time).
    let memory = MemoryBackend::default();
    let client =
        Client::with_backend(Arc::new(memory.clone()), ClientConfig { batch_concurrency: 2, ..config() }).unwrap();
    create_table(&client, "items").await;
    memory
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: Some("items".into()),
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let mut writes = puts("items", "a", 25);
    writes.extend(puts("missing", "b", 25));
    writes.extend(puts("items", "c", 10));
    let result = client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ResourceNotFound));
    let mut expected = vec!["missing"; 25];
    expected.extend(["items"; 10]);
    assert_eq!(tables_of(&result.unprocessed), expected, "the failed chunk, then the one never sent");
    assert!(stored(&client, "a0").await.is_some(), "the slow chunk in flight finished");
    assert!(stored(&client, "c0").await.is_none(), "no chunk is sent after the failure");

    memory
        .inject_fault(Fault {
            operation: Some("BatchGetItem".into()),
            table: Some("items".into()),
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let mut request = keys("items", "a", 100);
    request.extend(keys("missing", "b", 100));
    request.extend(keys("other", "c", 3));
    let result = client.batch_get(request, ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.items["items"].len(), 25, "the slow chunk in flight finished");
    assert_eq!(result.unprocessed["missing"].keys.len(), 100);
    assert_eq!(result.unprocessed["other"].keys.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn batches_send_nothing_again_after_a_timeout_without_retry_timeouts() {
    let retry = RetryConfig { retry_timeouts: false, ..config().retry };
    let client = client_with_table(ClientConfig { retry, ..config() }).await;
    create_table(&client, "other").await;
    let memory = client.memory_backend().unwrap();
    memory.inject_fault(Fault { table: Some("other".into()), ..lose("BatchWriteItem") }).unwrap();
    let mut writes = puts("other", "b", 25);
    writes.extend(puts("items", "a", 10));
    let call = client.batch_write(writes, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(call.stats.requests, 2, "the chunk that lost its response is not sent again");
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["retry_timeouts"]);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "count"), ["25"]);
    assert_eq!(tables_of(&result.unprocessed), ["other"; 25]);
    assert!(matches!(result.error, Some(Error::Transport { retryable: true, .. })));
    assert!(stored(&client, "a9").await.is_some(), "the other chunks go on");

    memory.inject_fault(Fault { table: Some("other".into()), ..lose("BatchGetItem") }).unwrap();
    let mut request = keys("items", "a", 100);
    request.extend(keys("other", "b", 10));
    let call = client.batch_get(request, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(call.stats.requests, 2);
    assert_eq!(result.unprocessed["other"].keys.len(), 10);
    assert_eq!(result.items["items"].len(), 10);
    assert!(matches!(result.error, Some(Error::Transport { .. })));
}

#[tokio::test(start_paused = true)]
async fn keys_left_by_the_response_size_limit_are_requested_again_at_once() {
    let client = client_with_table(ClientConfig { batch_max_rounds: 1, ..config() }).await;
    let large = "x".repeat(350 * 1024);
    let writes = (0..50)
        .map(|index| {
            let item = item([("pk", AttributeValue::s(format!("k{index}"))), ("data", AttributeValue::s(&large))]);
            ("items".to_owned(), WriteRequest::Put(item))
        })
        .collect();
    assert!(client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap().unprocessed.is_empty());
    kinds(&client);
    let started = Instant::now();
    let call = client.batch_get(keys("items", "k", 50), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.items["items"].len(), 50, "in one round although the first response stopped at 16 MB");
    assert!(result.unprocessed.is_empty());
    assert_eq!(call.stats.requests, 2);
    assert_eq!(started.elapsed(), Duration::ZERO, "no backoff");
    assert!(kinds(&client).iter().all(|kind| *kind != EventKind::BatchUnprocessed));
}

/// A table `items` with a sort key, holding `count` items of 200 KB in partition `p`.
async fn client_with_large_partition(
    config: ClientConfig,
    count: usize,
) -> (Client, BTreeMap<String, KeysAndAttributes>) {
    let client = Client::memory(config, None).unwrap();
    client.events().set_enabled(EventKind::ALL);
    let mut table = table_input("items", false);
    table.key_schema.sort_key = Some("sk".into());
    table.attribute_definitions.push(AttributeDefinition { name: "sk".into(), attribute_type: ScalarType::N });
    client.create_table(table).await.result.unwrap();
    client.wait_for_table("items", true, Duration::from_secs(5)).await.unwrap();
    let data = AttributeValue::s("x".repeat(200 * 1024));
    let key = |index: usize| [("pk", AttributeValue::s("p")), ("sk", AttributeValue::n(index as i64))];
    let writes = (0..count)
        .map(|index| {
            let mut large = item(key(index));
            large.insert("data".into(), data.clone());
            ("items".to_owned(), WriteRequest::Put(large))
        })
        .collect();
    assert!(client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap().unprocessed.is_empty());
    kinds(&client);
    let keys = KeysAndAttributes { keys: (0..count).map(|index| item(key(index))).collect(), ..Default::default() };
    (client, BTreeMap::from([("items".to_owned(), keys)]))
}

#[tokio::test(start_paused = true)]
async fn keys_left_by_the_limit_of_a_partition_are_requested_again_at_once() {
    let (client, request) = client_with_large_partition(ClientConfig { batch_max_rounds: 1, ..config() }, 100).await;
    let started = Instant::now();
    let call = client.batch_get(request, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.items["items"].len(), 100, "although each response stopped at the limit of the partition");
    assert!(result.unprocessed.is_empty());
    assert_eq!(call.stats.requests, 6, "each returns six items for every 16 keys");
    assert_eq!(started.elapsed(), Duration::ZERO, "no backoff");
    assert!(kinds(&client).iter().all(|kind| *kind != EventKind::BatchUnprocessed));
}

#[tokio::test(start_paused = true)]
async fn a_batch_cut_in_its_last_round_names_the_limit_that_cut_it() {
    let slow = |operation: &str| Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Latency(Duration::from_millis(300)),
        times: None,
        after: 0,
    };
    let retry = RetryConfig { total_timeout: Some(1.0), ..config().retry };
    let config = ClientConfig { batch_max_rounds: 1, retry, ..config() };
    let (client, request) = client_with_large_partition(config, 100).await;
    let backend = client.memory_backend().unwrap();
    client.events().drain(1000);

    // Three requests get a part of the keys each, and the fourth is cut off.
    backend.inject_fault(slow("BatchGetItem")).unwrap();
    let result = client.batch_get(request, ReturnConsumedCapacity::None).await.result.unwrap();
    assert!(!result.unprocessed.is_empty() && !result.items["items"].is_empty());
    let events = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["total_timeout"]);

    backend.inject_fault(Fault { kind: FaultKind::Latency(Duration::from_secs(5)), ..slow("BatchWriteItem") }).unwrap();
    let result = client.batch_write(puts("items", "w", 1), ReturnConsumedCapacity::None).await.result.unwrap();
    assert_eq!(result.unprocessed.len(), 1);
    let events = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["total_timeout"]);
}

#[tokio::test(start_paused = true)]
async fn a_projection_that_hides_the_size_of_what_was_read_is_no_throttling() {
    let (client, mut request) =
        client_with_large_partition(ClientConfig { batch_max_rounds: 1, ..config() }, 100).await;
    request.get_mut("items").unwrap().projection_expression = Some("sk".into());
    let started = Instant::now();
    let call = client.batch_get(request, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!((result.items["items"].len(), result.unprocessed.len()), (100, 0));
    assert_eq!(call.stats.requests, 6);
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(5 * 10), "no hot loop: {waited:?}");
    assert!(waited <= Duration::from_millis(5 * 11), "nor the backoff after throttling: {waited:?}");
}

/// One table is read, and the other stays unprocessed for as long as it is throttled.
#[tokio::test(start_paused = true)]
async fn keys_of_a_throttled_table_back_off_when_the_other_tables_were_read() {
    let retry = RetryConfig { throttle_base_delay: 1e6, throttle_max_delay: 1e6, ..config().retry };
    let client = client_with_table(ClientConfig { batch_max_rounds: 3, retry, ..config() }).await;
    create_table(&client, "orders").await;
    let mut writes = puts("items", "i", 30);
    writes.extend(puts("orders", "o", 5));
    client.batch_write(writes, ReturnConsumedCapacity::None).await.result.unwrap();
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchGetItem".into()),
            table: Some("orders".into()),
            kind: FaultKind::Unprocessed,
            times: None,
            after: 0,
        })
        .unwrap();
    client.events().drain(1000);
    let mut request = keys("items", "i", 30);
    request.extend(keys("orders", "o", 5));
    let started = Instant::now();
    let call = client.batch_get(request, ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!((result.items["items"].len(), result.unprocessed["orders"].keys.len()), (30, 5));
    assert_eq!(call.stats.requests, 4, "the round that read items is none of the three");
    assert!(started.elapsed() > Duration::from_secs(10), "the two rounds after it back off as after throttling");
    let events = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchUnprocessed, "round"), ["1", "1", "2"]);
    assert_eq!(of(&events, EventKind::BatchUnprocessed, "count"), ["5", "5", "5"]);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), ["batch_max_rounds"]);
}

#[tokio::test(start_paused = true)]
async fn managed_batches_add_up_the_capacity_of_each_index_and_table() {
    let client = active_client(&[table_input("things", true)]).await;
    let writes = (0..30)
        .map(|index| {
            let item = item([("pk", AttributeValue::s(format!("k{index}"))), ("g", AttributeValue::s("g"))]);
            ("things".to_owned(), WriteRequest::Put(item))
        })
        .collect();
    let result = client.batch_write(writes, ReturnConsumedCapacity::Indexes).await.result.unwrap();
    let [capacity] = result.consumed_capacity.as_slice() else { panic!("{:?}", result.consumed_capacity) };
    assert_eq!(capacity.capacity_units, 60.0);
    assert_eq!(capacity.table.unwrap().capacity_units, 30.0, "of two requests");
    let index = capacity.global_secondary_indexes["by_g"];
    assert_eq!((index.capacity_units, index.write_capacity_units, index.read_capacity_units), (30.0, 30.0, 0.0));
    let local = Capacity { capacity_units: 2.0, read_capacity_units: 2.0, write_capacity_units: 0.0 };
    let report = ConsumedCapacity {
        table_name: "t".into(),
        local_secondary_indexes: BTreeMap::from([("by_time".to_owned(), local)]),
        ..Default::default()
    };
    let mut totals = BTreeMap::new();
    merge_capacity(&mut totals, vec![report.clone(), report]);
    assert_eq!(totals["t"].local_secondary_indexes["by_time"].read_capacity_units, 4.0);
    assert_eq!(totals["t"].table, None);
}

#[tokio::test(start_paused = true)]
async fn closed_clients_refuse_calls() {
    let client = client_with_table(config()).await;
    client.close();
    assert!(client.is_closed());
    assert_eq!(client.put_item(put("a")).await.result.unwrap_err(), Error::Shutdown);
}

#[tokio::test(start_paused = true)]
async fn calls_made_before_close_run_though_they_start_after_it() {
    let client = client_with_table(config()).await;
    // The binding admits a call when it is made; the runtime may start it after a close().
    let made = admitted(client.put_item(put("a")));
    let managed = admitted(client.batch_write(
        vec![("items".to_owned(), WriteRequest::Put(item([("pk", AttributeValue::s("b"))])))],
        ReturnConsumedCapacity::None,
    ));
    client.close();
    made.await.result.unwrap();
    let result = managed.await.result.unwrap();
    assert!(result.unprocessed.is_empty() && result.error.is_none(), "{result:?}");
    // A call made after it is refused.
    assert_eq!(client.put_item(put("c")).await.result.unwrap_err(), Error::Shutdown);
}

#[tokio::test(start_paused = true)]
async fn the_concurrent_chunks_of_a_batch_made_before_close_run_though_they_start_after_it() {
    // Through `with_backend`, the chunks are spawned tasks: they carry the batch's admission.
    let memory = MemoryBackend::default();
    let client =
        Client::with_backend(Arc::new(memory.clone()), ClientConfig { batch_concurrency: 2, ..config() }).unwrap();
    create_table(&client, "items").await;
    let managed = admitted(client.batch_write(puts("items", "a", 60), ReturnConsumedCapacity::None));
    client.close();
    let call = managed.await;
    let result = call.result.unwrap();
    assert!(result.unprocessed.is_empty() && result.error.is_none(), "{result:?}");
    assert_eq!(call.stats.requests, 3, "three chunks of at most 25");
    assert!(admitted(stored(&client, "a59")).await.is_some(), "read as a call made before close");
}

#[tokio::test(start_paused = true)]
async fn waiting_for_tables() {
    let client = client_with_table(config()).await;
    let description = client.wait_for_table("items", true, Duration::from_secs(5)).await.unwrap();
    assert_eq!(description.unwrap().table_status, crate::types::TableStatus::Active);
    let error = client.wait_for_table("missing", true, Duration::from_secs(1)).await.unwrap_err();
    assert!(error.to_string().contains("did not become ACTIVE within 1 seconds"));
    client.delete_table("items").await.result.unwrap();
    assert!(client.wait_for_table("items", false, Duration::from_secs(1)).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_slow_describe_ends_the_wait_for_a_table_at_its_timeout() {
    let client = client_with_table(config()).await;
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("DescribeTable".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_secs(3)),
            times: None,
            after: 0,
        })
        .unwrap();
    let started = tokio::time::Instant::now();
    let error = client.wait_for_table("items", true, Duration::from_millis(100)).await.unwrap_err();
    assert!(error.to_string().contains("did not become ACTIVE within 0.1 seconds"), "{error}");
    assert!(started.elapsed() <= Duration::from_millis(101), "waited {:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn a_wait_for_a_table_with_a_zero_timeout_checks_once() {
    let client = client_with_table(config()).await;
    client.wait_for_table("items", true, Duration::from_secs(5)).await.unwrap();
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("DescribeTable".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_millis(50)),
            times: None,
            after: 0,
        })
        .unwrap();
    // The describe answers after the (zero) deadline, as DynamoDB's always does.
    let description = client.wait_for_table("items", true, Duration::ZERO).await.unwrap();
    assert_eq!(description.unwrap().table_status, crate::types::TableStatus::Active);
    let error = client.wait_for_table("missing", true, Duration::ZERO).await.unwrap_err();
    assert!(error.to_string().contains("did not become ACTIVE within 0 seconds"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn an_outage_does_not_end_the_wait_for_a_table_once_dynamodb_answered() {
    let outage = |after, times| Fault {
        operation: Some("DescribeTable".into()),
        table: None,
        kind: FaultKind::Error { code: "InternalServerError".into(), message: "down".into() },
        times,
        after,
    };
    let client = client_with_table(config()).await;
    let memory = client.memory_backend().unwrap();

    // The table is not there yet, then two describes fail after their three attempts, then it is created.
    memory.inject_fault(outage(1, Some(6))).unwrap();
    let (waited, ()) = tokio::join!(client.wait_for_table("later", true, Duration::from_secs(60)), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        create_table(&client, "later").await;
    });
    assert_eq!(waited.unwrap().unwrap().table_status, crate::types::TableStatus::Active);
    assert!(memory.pending_faults().is_empty());

    // Without an answer before it, an outage or a wrong endpoint is reported at once.
    memory.inject_fault(outage(0, Some(3))).unwrap();
    let error = client.wait_for_table("items", true, Duration::from_secs(60)).await.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Internal), "{error}");

    // One that lasts to the end is in the error.
    memory.inject_fault(outage(1, None)).unwrap();
    let error = client.wait_for_table("missing", true, Duration::from_secs(5)).await.unwrap_err();
    assert!(error.to_string().contains("within 5 seconds (the last look at it failed: "), "{error}");
    assert!(error.to_string().contains("down"), "{error}");
}

#[test]
fn invalid_config_is_rejected_before_any_io() {
    let error = Client::memory(ClientConfig { event_capacity: 0, ..ClientConfig::default() }, None).unwrap_err();
    assert_eq!(error, Error::Config("event_capacity must be at least 1".into()));
}

#[test]
fn request_tokens_look_like_uuids() {
    let token = request_token();
    assert_eq!(token.len(), 36);
    assert_eq!(token.matches('-').count(), 4);
}

#[tokio::test(start_paused = true)]
async fn partiql_writes_count_write_capacity() {
    let client = client_with_table(config()).await;
    let statement = |text: &str| ExecuteStatementInput {
        statement: text.into(),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    for key in ["a", "b", "c"] {
        let call = client.execute_statement(statement(&format!("INSERT INTO items VALUE {{'pk': '{key}'}}"))).await;
        call.result.unwrap();
    }
    client.execute_statement(statement("SELECT * FROM items WHERE pk = 'a'")).await.result.unwrap();
    let insert = |key: &str| ParameterizedStatement {
        statement: format!("INSERT INTO items VALUE {{'pk': '{key}'}}"),
        ..Default::default()
    };
    let batch = BatchExecuteStatementInput {
        statements: vec![insert("d"), insert("e")],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    client.batch_execute_statement(batch).await.result.unwrap();
    let snapshot = client.metrics().snapshot();
    let units = |name: &str| {
        let (_, metrics) = snapshot.operations.iter().find(|(operation, _)| *operation == name).unwrap();
        (metrics.read_capacity_units, metrics.write_capacity_units)
    };
    assert_eq!(units("ExecuteStatement"), (0.5, 3.0), "three INSERTs and an eventually consistent SELECT");
    assert_eq!(units("BatchExecuteStatement"), (0.0, 2.0));
}

#[test]
fn capacity_without_a_split_counts_as_the_request_says() {
    let total = |units: f64| ConsumedCapacity { table_name: "t".into(), capacity_units: units, ..Default::default() };
    assert_eq!(split(&[total(2.0)], true), (0.0, 2.0));
    assert_eq!(split(&[total(2.0)], false), (2.0, 0.0));
    let reported =
        ConsumedCapacity { capacity_units: 3.0, read_capacity_units: 1.0, write_capacity_units: 2.0, ..total(0.0) };
    assert_eq!(split(std::slice::from_ref(&reported), false), (1.0, 2.0), "a reported split is kept");
    assert_eq!(split(&[reported, total(1.0)], true), (1.0, 3.0));
}

#[tokio::test(start_paused = true)]
async fn writes_that_were_never_sent_are_sent_again() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();

    // An increment would apply twice if an attempt that reached DynamoDB were sent again; one
    // that never left the process is safe to send again, and applies once.
    backend.inject_fault(refuse("UpdateItem", 2)).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 3);
    assert_eq!(stored(&client, "a").await.unwrap()["n"], AttributeValue::n(1));

    // A failed condition after such attempts is the write's own answer, not an unknown outcome.
    backend.inject_fault(refuse("PutItem", 1)).unwrap();
    let call = client
        .put_item(PutItemInput { condition_expression: Some("attribute_not_exists(pk)".into()), ..put("a") })
        .await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ConditionalCheckFailed));

    // When every attempt fails to connect, the write was not applied: the last attempt's
    // transport error, retryable, and no unknown outcome.
    kinds(&client);
    backend.inject_fault(refuse("UpdateItem", 3)).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    let error = call.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, .. }), "{error:?}");
    assert!(error.is_retryable() && !error.may_have_been_applied());
    assert_eq!(call.stats.attempts, 3);
    assert!(!kinds(&client).contains(&EventKind::RequestOutcomeUnknown));
    assert_eq!(stored(&client, "a").await.unwrap()["n"], AttributeValue::n(1));

    // An attempt that was sent before them still leaves the outcome unknown.
    backend.inject_fault(lose("PutItem")).unwrap();
    backend.inject_fault(refuse("PutItem", 1)).unwrap();
    let call = client
        .put_item(PutItemInput { condition_expression: Some("attribute_not_exists(pk)".into()), ..put("b") })
        .await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
}

/// A table keyed by `pk`, with a global index `by_g` on `g` (INCLUDE `label`) when `indexed`.
fn table_input(name: &str, indexed: bool) -> CreateTableInput {
    let mut attribute_definitions = vec![AttributeDefinition { name: "pk".into(), attribute_type: ScalarType::S }];
    let mut global_secondary_indexes = vec![];
    if indexed {
        attribute_definitions.push(AttributeDefinition { name: "g".into(), attribute_type: ScalarType::S });
        global_secondary_indexes.push(index("by_g", "g"));
    }
    CreateTableInput {
        table_name: name.into(),
        attribute_definitions,
        key_schema: KeySchema { partition_key: "pk".into(), sort_key: None },
        local_secondary_indexes: vec![],
        global_secondary_indexes,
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

fn index(name: &str, key: &str) -> crate::types::GlobalSecondaryIndex {
    crate::types::GlobalSecondaryIndex {
        index_name: name.into(),
        key_schema: KeySchema { partition_key: key.into(), sort_key: None },
        projection: crate::types::Projection {
            projection_type: crate::types::ProjectionType::Include,
            non_key_attributes: vec!["label".into(), "count".into()],
        },
        provisioned_throughput: None,
        on_demand_throughput: None,
    }
}

fn add_index(table: &str, name: &str, key: &str) -> UpdateTableInput {
    UpdateTableInput {
        table_name: table.into(),
        attribute_definitions: vec![AttributeDefinition { name: key.into(), attribute_type: ScalarType::S }],
        global_secondary_index_updates: vec![crate::types::GlobalSecondaryIndexUpdate::Create(index(name, key))],
        ..Default::default()
    }
}

fn unknown_message<T: std::fmt::Debug>(call: &Call<T>) -> String {
    match &call.result {
        Err(Error::OutcomeUnknown { message, .. }) => message.clone(),
        other => panic!("expected an unknown outcome, got {other:?}"),
    }
}

async fn active_client(tables: &[CreateTableInput]) -> Client {
    let client = Client::memory(config(), None).unwrap();
    client.events().set_enabled(EventKind::ALL);
    for input in tables {
        client.create_table(input.clone()).await.result.unwrap();
        client.wait_for_table(&input.table_name, true, Duration::from_secs(5)).await.unwrap();
    }
    client
}

#[tokio::test(start_paused = true)]
async fn a_table_an_attempt_created_settles_a_lost_create_table_response() {
    let client = active_client(&[]).await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(lose("CreateTable")).unwrap();
    let call = client.create_table(table_input("counters", true)).await;
    let description = call.result.unwrap();
    assert_eq!(description.table_name, "counters");
    assert_eq!(call.stats.attempts, 2);
    assert!(kinds(&client).contains(&EventKind::TableCreated));

    // Another table of that name was not created by the call: its refusal stands.
    backend.inject_fault(lose("CreateTable")).unwrap();
    let call = client.create_table(table_input("counters", false)).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ResourceInUse));

    // Without a lost response, the table exists already.
    let call = client.create_table(table_input("counters", true)).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ResourceInUse));

    // When the table cannot be described, nobody knows whose it is.
    backend.inject_fault(lose("CreateTable")).unwrap();
    backend.inject_fault(fail("DescribeTable", "AccessDeniedException", 1)).unwrap();
    let call = client.create_table(table_input("tallies", false)).await;
    assert!(unknown_message(&call).contains("describing the table to find out failed"), "{:?}", call.result);
    assert!(kinds(&client).contains(&EventKind::RequestOutcomeUnknown));
}

/// A client of the AWS adapter that gets these answers.
async fn canned_client(answers: Vec<(u16, Value)>) -> (Client, Canned) {
    let (backend, canned) = Canned::backend(answers).await;
    (Client::with_backend(Arc::new(backend), config()).unwrap(), canned)
}

/// DynamoDB's description of [`table_input`] without indexes, in `status`.
fn described(name: &str, status: &str) -> (u16, Value) {
    let table = json!({
        "TableName": name,
        "TableStatus": status,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    });
    (200, json!({"Table": table}))
}

#[tokio::test(start_paused = true)]
async fn a_table_being_deleted_is_not_the_one_a_lost_create_table_made() {
    for (status, ours) in [("DELETING", false), ("CREATING", true), ("ACTIVE", true)] {
        let answers = vec![
            refused(500, "InternalServerError"),
            refused(400, "ResourceInUseException"),
            described("things", status),
        ];
        let (client, canned) = canned_client(answers).await;
        let result = client.create_table(table_input("things", false)).await.result;
        assert_eq!(canned.requests().len(), 3);
        if ours {
            assert_eq!(result.unwrap().table_status.as_str(), status);
        } else {
            assert_eq!(result.unwrap_err().kind(), Some(ErrorKind::ResourceInUse));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn on_demand_limits_an_index_does_not_show_were_not_set() {
    let limits = |read: Option<i64>, write: Option<i64>| crate::types::OnDemandThroughput {
        max_read_request_units: read,
        max_write_request_units: write,
    };
    // (requested, described, whether the description shows what was requested)
    let cases = [
        (limits(Some(100), Some(50)), json!(null), false),
        (limits(Some(100), Some(50)), json!({"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 40}), false),
        (limits(Some(100), Some(50)), json!({"MaxReadRequestUnits": 90, "MaxWriteRequestUnits": 50}), false),
        (limits(Some(100), Some(50)), json!({"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 50}), true),
        (limits(Some(100), None), json!({"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 50}), true),
        (limits(Some(-1), None), json!(null), true),
        (limits(Some(-1), None), json!({"MaxReadRequestUnits": 100}), false),
    ];
    for of_index in [true, false] {
        for (requested, shown, applied) in &cases {
            let (_, mut description) = described("things", "ACTIVE");
            let mut index = json!({"IndexName": "by_g", "IndexStatus": "ACTIVE"});
            let holder = if of_index { &mut index } else { &mut description["Table"] };
            holder["OnDemandThroughput"] = shown.clone();
            description["Table"]["GlobalSecondaryIndexes"] = json!([index]);
            let answers =
                vec![refused(500, "InternalServerError"), refused(400, "ValidationException"), (200, description)];
            let (client, _) = canned_client(answers).await;
            let mut input = UpdateTableInput { table_name: "things".into(), ..Default::default() };
            if of_index {
                input.global_secondary_index_updates.push(GlobalSecondaryIndexUpdate::Update {
                    index_name: "by_g".into(),
                    provisioned_throughput: None,
                    on_demand_throughput: Some(*requested),
                });
            } else {
                input.on_demand_throughput = Some(*requested);
            }
            let result = client.update_table(input).await.result;
            if *applied {
                assert!(result.is_ok(), "{requested:?} {shown} {result:?}");
            } else {
                assert_eq!(result.unwrap_err().kind(), Some(ErrorKind::Validation), "{requested:?} {shown}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_table_gone_after_a_lost_delete_table_response_was_deleted() {
    let client = active_client(&[table_input("old", false)]).await;
    client.memory_backend().unwrap().inject_fault(lose("DeleteTable")).unwrap();
    let call = client.delete_table("old").await;
    let description = call.result.unwrap();
    assert_eq!((description.table_name.as_str(), description.table_status), ("old", TableStatus::Deleting));
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(client.delete_table("old").await.result.unwrap_err().kind(), Some(ErrorKind::ResourceNotFound));
}

#[tokio::test(start_paused = true)]
async fn an_update_table_an_attempt_applied_is_settled_by_describing_the_table() {
    let client = active_client(&[table_input("things", true)]).await;
    let backend = client.memory_backend().unwrap();
    // The first attempt adds the index; the next one is refused while it is being created.
    backend.inject_fault(lose("UpdateTable")).unwrap();
    let call = client.update_table(add_index("things", "by_h", "h")).await;
    let description = call.result.unwrap();
    assert!(description.global_secondary_indexes.iter().any(|index| index.index_name == "by_h"));
    assert_eq!(call.stats.attempts, 2);
    client.wait_for_table("things", true, Duration::from_secs(5)).await.unwrap();

    // The first attempt deletes the index; the next one does not find it.
    backend.inject_fault(lose("UpdateTable")).unwrap();
    let delete = UpdateTableInput {
        table_name: "things".into(),
        global_secondary_index_updates: vec![crate::types::GlobalSecondaryIndexUpdate::Delete {
            index_name: "by_h".into(),
        }],
        ..Default::default()
    };
    assert!(client.update_table(delete).await.result.is_ok());

    // An index of that name with another key was not the call's: the refusal stands.
    backend.inject_fault(lose("UpdateTable")).unwrap();
    let call = client.update_table(add_index("things", "by_g", "h")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Validation));

    // While the table is still changing, a refusal may be the earlier attempt's doing.
    client.update_table(add_index("things", "by_i", "i")).await.result.unwrap();
    backend.inject_fault(lose("UpdateTable")).unwrap();
    let call = client.update_table(add_index("things", "by_j", "j")).await;
    assert!(unknown_message(&call).contains("still changing"), "{:?}", call.result);
}

#[tokio::test(start_paused = true)]
async fn a_lost_update_time_to_live_response_is_settled_by_describing_time_to_live() {
    let client = active_client(&[table_input("things", false)]).await;
    let backend = client.memory_backend().unwrap();
    let ttl = |enabled: bool, attribute: &str| UpdateTimeToLiveInput {
        table_name: "things".into(),
        enabled,
        attribute_name: attribute.into(),
    };
    backend.inject_fault(lose("UpdateTimeToLive")).unwrap();
    let call = client.update_time_to_live(ttl(true, "expires")).await;
    assert_eq!(call.result.unwrap().status, TimeToLiveStatus::Enabled);
    assert_eq!(call.stats.attempts, 2);

    // Enabled on another attribute: not the call's doing.
    backend.inject_fault(lose("UpdateTimeToLive")).unwrap();
    let call = client.update_time_to_live(ttl(true, "other")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Validation));

    // An hour later (DynamoDB allows one change of Time to Live an hour).
    backend.with_table("things", |table| table.ttl_changed_at = Some(0.0));
    backend.inject_fault(lose("UpdateTimeToLive")).unwrap();
    let call = client.update_time_to_live(ttl(false, "expires")).await;
    assert_eq!(call.result.unwrap().status, TimeToLiveStatus::Disabled);
}

#[tokio::test(start_paused = true)]
async fn backups_and_restores_are_not_sent_again_after_an_attempt_that_may_have_been_applied() {
    let client = active_client(&[table_input("things", false)]).await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(lose("CreateBackup")).unwrap();
    let call = client.create_backup("things", "nightly").await;
    assert!(unknown_message(&call).contains("look for backup nightly in the backups of table things"));
    assert_eq!(call.stats.attempts, 1);
    let listed = client
        .list_backups(ListBackupsInput { table_name: Some("things".into()), ..Default::default() })
        .await
        .result
        .unwrap();
    assert_eq!(listed.backups.len(), 1, "one backup");
    let arn = listed.backups[0].details.backup_arn.clone();

    backend.inject_fault(lose("RestoreTableFromBackup")).unwrap();
    let restore = RestoreTableFromBackupInput {
        target_table_name: "copy".into(),
        backup_arn: arn.clone(),
        overrides: Default::default(),
    };
    let call = client.restore_table_from_backup(restore).await;
    assert!(unknown_message(&call).contains("describe table copy"));
    assert_eq!(call.stats.attempts, 1);

    // A backup gone after a lost response may have been deleted by the call: its description
    // is gone too.
    backend.inject_fault(lose("DeleteBackup")).unwrap();
    let call = client.delete_backup(&arn).await;
    assert!(unknown_message(&call).contains("no longer exists"));
    assert_eq!(call.stats.attempts, 2);

    // Tags apply once however often they are sent.
    let arn = client.describe_table("things").await.result.unwrap().table_arn.unwrap();
    backend.inject_fault(lose("TagResource")).unwrap();
    let tags = BTreeMap::from([("team".to_owned(), "data".to_owned())]);
    assert!(client.tag_resource(&arn, tags.clone()).await.result.is_ok());
    assert_eq!(client.list_tags_of_resource(&arn).await.result.unwrap().tags, tags);
}

#[tokio::test(start_paused = true)]
async fn a_lost_last_attempt_of_a_table_operation_is_settled_by_describing_the_table() {
    // One attempt: the lost one is the last, and no later attempt answers.
    let config = ClientConfig { retry: RetryConfig { max_attempts: 1, ..config().retry }, ..config() };
    let client = Client::memory(config, None).unwrap();
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(lose("CreateTable")).unwrap();
    let call = client.create_table(table_input("things", true)).await;
    assert_eq!(call.result.unwrap().table_name, "things");
    client.wait_for_table("things", true, Duration::from_secs(5)).await.unwrap();

    // The lost attempt was refused (another table of that name): nothing to settle, and sending
    // it again is safe.
    backend.inject_fault(lose("CreateTable")).unwrap();
    let call = client.create_table(table_input("things", false)).await;
    assert!(matches!(call.result, Err(Error::Transport { retryable: true, .. })), "{:?}", call.result);

    backend.inject_fault(lose("UpdateTable")).unwrap();
    assert!(client.update_table(add_index("things", "by_h", "h")).await.result.is_ok());
    client.wait_for_table("things", true, Duration::from_secs(5)).await.unwrap();

    backend.inject_fault(lose("UpdateTimeToLive")).unwrap();
    let ttl = UpdateTimeToLiveInput { table_name: "things".into(), enabled: true, attribute_name: "expires".into() };
    assert_eq!(client.update_time_to_live(ttl).await.result.unwrap().status, TimeToLiveStatus::Enabled);

    let backup = client.create_backup("things", "nightly").await.result.unwrap();
    backend.inject_fault(lose("DeleteBackup")).unwrap();
    let call = client.delete_backup(&backup.backup_arn).await;
    assert!(unknown_message(&call).contains("no longer exists"), "{:?}", call.result);

    backend.inject_fault(lose("DeleteTable")).unwrap();
    let call = client.delete_table("things").await;
    assert_eq!(call.result.unwrap().table_status, TableStatus::Deleting);

    // No table after a lost CreateTable is no proof that nothing was created (DescribeTable is
    // eventually consistent): the outcome is unknown.
    backend
        .inject_fault(Fault {
            operation: Some("CreateTable".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = client.create_table(table_input("others", false)).await;
    assert!(unknown_message(&call).contains("describing the table to find out failed"), "{:?}", call.result);

    // A lost UpdateTimeToLive that applied nothing: the retryable error stands.
    client.create_table(table_input("others", false)).await.result.unwrap();
    client.wait_for_table("others", true, Duration::from_secs(5)).await.unwrap();
    backend.inject_fault(fail("UpdateTimeToLive", "InternalServerError", 1)).unwrap();
    let ttl = UpdateTimeToLiveInput { table_name: "others".into(), enabled: true, attribute_name: "expires".into() };
    assert_eq!(client.update_time_to_live(ttl).await.result.unwrap_err().kind(), Some(ErrorKind::Internal));
}

#[tokio::test(start_paused = true)]
async fn table_operations_in_progress_settle_after_close() {
    let client = Client::memory(config(), None).unwrap();
    let backend = client.memory_backend().unwrap();
    // The first attempt creates the table and its response is lost; the second one times out
    // (applying nothing) while the client closes; the third finds the table.
    backend.inject_fault(lose("CreateTable")).unwrap();
    backend
        .inject_fault(Fault {
            operation: Some("CreateTable".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_secs(5)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.create_table(table_input("things", false)).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    client.close();
    let call = call.await.unwrap();
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 3);
    assert_eq!(client.describe_table("things").await.result.unwrap_err(), Error::Shutdown);
}

fn latency(operation: &str, seconds: u64, times: u32) -> Fault {
    Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Latency(Duration::from_secs(seconds)),
        times: Some(times),
        after: 0,
    }
}

fn with_total_timeout(total_timeout: f64, max_attempts: u32) -> ClientConfig {
    ClientConfig {
        retry: RetryConfig { max_attempts, total_timeout: Some(total_timeout), ..config().retry },
        ..config()
    }
}

fn gave_up_reasons(client: &Client) -> Vec<String> {
    client
        .events()
        .drain(1000)
        .into_iter()
        .filter(|event| matches!(event.kind, EventKind::RequestGaveUp | EventKind::BatchIncomplete))
        .filter_map(|event| event.fields.iter().find(|(name, _)| *name == "reason").map(|(_, value)| value.clone()))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn total_timeout_caps_the_last_attempt_and_ends_the_retries() {
    // Attempts of 1 second each, 2.5 seconds in all: two whole attempts, a third cut at what is
    // left, and no fourth, though max_attempts allows ten.
    let client = client_with_table(with_total_timeout(2.5, 10)).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 5, 10)).unwrap();
    let started = Instant::now();
    let input =
        GetItemInput { table_name: "items".into(), key: item([("pk", AttributeValue::s("a"))]), ..Default::default() };
    let call = client.get_item(input).await;
    assert_eq!(started.elapsed(), Duration::from_millis(2500));
    assert_eq!(call.stats.attempts, 3);
    let error = call.result.unwrap_err();
    assert!(matches!(error, Error::Transport { retryable: true, .. }), "{error:?}");
    assert!(error.to_string().contains("left of total_timeout (2.5 seconds)"), "{error}");
    assert_eq!(gave_up_reasons(&client), ["total_timeout"]);
    client.memory_backend().unwrap().clear_faults();

    // Without it, the attempts run out first.
    let client = client_with_table(config()).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(throttle("PutItem", 10)).unwrap();
    assert_eq!(client.put_item(put("a")).await.stats.attempts, 3);
    assert_eq!(gave_up_reasons(&client), ["max_attempts"]);
}

#[tokio::test(start_paused = true)]
async fn a_call_deadline_ends_a_call_as_total_timeout_does() {
    // total_timeout of 10 seconds, a call deadline of 2.5: the deadline ends the call.
    let client = client_with_table(with_total_timeout(10.0, 10)).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 5, 10)).unwrap();
    let get = || GetItemInput {
        table_name: "items".into(),
        key: item([("pk", AttributeValue::s("a"))]),
        ..Default::default()
    };
    let started = Instant::now();
    let call = with_deadline(started + Duration::from_millis(2500), client.get_item(get())).await;
    assert_eq!(started.elapsed(), Duration::from_millis(2500));
    assert_eq!(call.stats.attempts, 3);
    let error = call.result.unwrap_err();
    assert!(error.to_string().contains("left of the call's deadline"), "{error}");
    assert_eq!(gave_up_reasons(&client), ["deadline"]);

    // An earlier total_timeout wins.
    let client = client_with_table(with_total_timeout(0.5, 10)).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 5, 10)).unwrap();
    let started = Instant::now();
    let call = with_deadline(started + Duration::from_secs(5), client.get_item(get())).await;
    assert_eq!(started.elapsed(), Duration::from_millis(500));
    assert!(call.result.unwrap_err().to_string().contains("total_timeout (0.5 seconds)"));
    assert_eq!(gave_up_reasons(&client), ["total_timeout"]);

    // A deadline that passed already: nothing is sent.
    let client = client_with_table(config()).await;
    let call = with_deadline(Instant::now(), client.put_item(put("a"))).await;
    assert_eq!(call.stats.attempts, 0);
    let error = call.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, retryable: true, .. }), "{error:?}");
    assert!(error.to_string().contains("not sent: the call's deadline passed"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_call_deadline_ends_the_rounds_of_a_managed_batch() {
    let client = client_with_table(config()).await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: None,
            after: 0,
        })
        .unwrap();
    let requests = vec![("items".to_owned(), WriteRequest::Put(item([("pk", AttributeValue::s("a"))])))];
    let started = Instant::now();
    let call =
        with_deadline(started + Duration::from_millis(50), client.batch_write(requests, ReturnConsumedCapacity::None))
            .await;
    assert!(started.elapsed() <= Duration::from_millis(50), "{:?}", started.elapsed());
    assert_eq!(call.result.unwrap().unprocessed.len(), 1);
    assert_eq!(gave_up_reasons(&client), ["deadline"]);
}

#[tokio::test(start_paused = true)]
async fn a_write_cut_by_total_timeout_has_an_unknown_outcome() {
    // The attempt that total_timeout ends may have been applied: an increment is not sent again
    // and its outcome is unknown, whatever attempts are left.
    let client = client_with_table(with_total_timeout(0.5, 10)).await;
    client.put_item(put("a")).await.result.unwrap();
    client.memory_backend().unwrap().inject_fault(latency("UpdateItem", 5, 1)).unwrap();
    let started = Instant::now();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert_eq!(started.elapsed(), Duration::from_millis(500));
    assert!(matches!(&call.result, Err(Error::OutcomeUnknown { message, .. }) if message.contains("total_timeout")));
    assert_eq!(call.stats.attempts, 1);

    // A transaction, sent again with its token, ends the same way when no time is left.
    client.memory_backend().unwrap().inject_fault(latency("TransactWriteItems", 5, 10)).unwrap();
    let input = TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put {
            target: TransactTarget { table_name: "items".into(), ..Default::default() },
            item: item([("pk", AttributeValue::s("t"))]),
        }],
        ..Default::default()
    };
    let call = client.transact_write_items(input).await;
    assert!(matches!(call.result, Err(Error::OutcomeUnknown { .. })), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn throttled_calls_stop_retrying_at_total_timeout() {
    let client = client_with_table(ClientConfig {
        retry: RetryConfig {
            max_attempts: 100,
            base_delay: 0.05,
            max_delay: 0.05,
            total_timeout: Some(0.2),
            ..config().retry
        },
        ..config()
    })
    .await;
    // Backoff delays are random: many calls cover many draws. Tokio's timer rounds a sleep up to
    // the next millisecond, so a backoff that ends just before the deadline can wake exactly at
    // it; the call then ends there with its last error, and never later.
    for _ in 0..300 {
        kinds(&client);
        client.memory_backend().unwrap().inject_fault(throttle("PutItem", 1000)).unwrap();
        let started = Instant::now();
        let call = client.put_item(put("a")).await;
        assert!(started.elapsed() <= Duration::from_millis(200), "{:?}", started.elapsed());
        assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
        assert!(call.stats.attempts < 100);
        assert_eq!(gave_up_reasons(&client), ["total_timeout"]);
        client.memory_backend().unwrap().clear_faults();
    }
}

#[tokio::test(start_paused = true)]
async fn a_backoff_that_ends_past_total_timeout_raises_the_last_error() {
    // The clock jumps past the deadline while the backoff sleeps (a late wake-up on a loaded
    // machine): the call ends with the throttling error, not a transport error that sent nothing.
    let client = client_with_table(ClientConfig {
        retry: RetryConfig {
            max_attempts: 10,
            base_delay: 0.05,
            max_delay: 0.05,
            total_timeout: Some(0.2),
            ..config().retry
        },
        ..config()
    })
    .await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(throttle("PutItem", 1000)).unwrap();
    let (call, ()) =
        tokio::join!(client.put_item(put("a")), async { tokio::time::advance(Duration::from_secs(1)).await });
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
    assert_eq!(call.stats.attempts, 1);
    assert_eq!(gave_up_reasons(&client), ["total_timeout"]);
    client.memory_backend().unwrap().clear_faults();
}

#[tokio::test(start_paused = true)]
async fn managed_batches_end_their_rounds_at_total_timeout() {
    // Rounds wait at least 10 ms each: with 15 ms in all, the second round is the last.
    let client = client_with_table(ClientConfig { batch_max_rounds: 8, ..with_total_timeout(0.015, 4) }).await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(100),
            after: 0,
        })
        .unwrap();
    let started = Instant::now();
    let call = client.batch_write(puts("items", "k", 30), ReturnConsumedCapacity::None).await;
    assert!(started.elapsed() <= Duration::from_millis(15), "{:?}", started.elapsed());
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed.len(), 30);
    assert!(call.stats.requests < 8 * 2, "{:?}", call.stats);
    assert_eq!(gave_up_reasons(&client), ["total_timeout", "total_timeout"]);
    client.memory_backend().unwrap().clear_faults();
}

fn retry(retry: RetryConfig) -> ClientConfig {
    ClientConfig { retry, ..config() }
}

#[tokio::test(start_paused = true)]
async fn a_spent_retry_budget_stops_retries_until_successes_refill_it() {
    // 20 tokens: four retries after throttling (5 each), then none.
    let client = client_with_table(retry(RetryConfig { max_attempts: 10, budget: Some(20), ..config().retry })).await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(throttle("PutItem", 100)).unwrap();
    let call = client.put_item(put("a")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::Throttling));
    assert_eq!(call.stats.attempts, 5);
    assert_eq!(client.retry_budget().unwrap().available(), 0);
    assert_eq!(gave_up_reasons(&client), ["retry_budget"]);
    let call = client.put_item(put("a")).await;
    assert_eq!(call.stats.attempts, 1, "no token left: no retry");
    assert_eq!(gave_up_reasons(&client), ["retry_budget"]);
    backend.clear_faults();

    // Each success gives one token back; five of them pay for one retry after throttling.
    for _ in 0..5 {
        client.put_item(put("a")).await.result.unwrap();
    }
    assert_eq!(client.retry_budget().unwrap().available(), 5);
    backend.inject_fault(throttle("PutItem", 100)).unwrap();
    assert_eq!(client.put_item(put("a")).await.stats.attempts, 2);
    backend.clear_faults();
}

#[tokio::test(start_paused = true)]
async fn a_call_that_succeeds_after_retries_gives_their_tokens_back() {
    let client = client_with_table(retry(RetryConfig { budget: Some(100), ..config().retry })).await;
    let backend = client.memory_backend().unwrap();
    // A 5xx retry takes 14 tokens, and the success gives them back.
    backend
        .inject_fault(Fault {
            operation: Some("GetItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let input =
        GetItemInput { table_name: "items".into(), key: item([("pk", AttributeValue::s("a"))]), ..Default::default() };
    let call = client.get_item(input.clone()).await;
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(client.retry_budget().unwrap().available(), 100);
    // A call that fails after its retries keeps them.
    backend
        .inject_fault(Fault {
            operation: Some("GetItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(3),
            after: 0,
        })
        .unwrap();
    assert!(client.get_item(input).await.result.is_err());
    assert_eq!(client.retry_budget().unwrap().available(), 100 - 2 * RETRY_COST);

    // Without a budget, every call retries up to max_attempts.
    let unbounded = client_with_table(retry(RetryConfig { budget: None, max_attempts: 50, ..config().retry })).await;
    assert!(unbounded.retry_budget().is_none());
    unbounded.memory_backend().unwrap().inject_fault(throttle("PutItem", 49)).unwrap();
    assert_eq!(unbounded.put_item(put("a")).await.stats.attempts, 50);
}

#[tokio::test(start_paused = true)]
async fn throttling_backs_off_longer_than_other_errors() {
    let delays = RetryConfig {
        max_attempts: 21,
        base_delay: 0.0,
        max_delay: 0.0,
        throttle_base_delay: 1.0,
        throttle_max_delay: 1.0,
        budget: None,
        ..config().retry
    };
    let client = client_with_table(retry(delays)).await;
    let backend = client.memory_backend().unwrap();
    // Twenty delays of up to a second each (about ten in all).
    backend.inject_fault(throttle("PutItem", 20)).unwrap();
    let started = Instant::now();
    assert!(client.put_item(put("a")).await.result.is_ok());
    let throttled = started.elapsed();
    assert!(throttled > Duration::from_secs(2) && throttled <= Duration::from_secs(20), "{throttled:?}");
    // Other errors keep base_delay and max_delay (here none).
    backend
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let started = Instant::now();
    assert!(client.put_item(put("a")).await.result.is_ok());
    assert_eq!(started.elapsed(), Duration::ZERO);

    // Rounds of unprocessed batch items wait like throttled requests.
    backend
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(7),
            after: 0,
        })
        .unwrap();
    let started = Instant::now();
    let result = client.batch_write(puts("items", "u", 3), ReturnConsumedCapacity::None).await.result.unwrap();
    assert!(result.unprocessed.is_empty());
    assert!(started.elapsed() > Duration::from_millis(500), "{:?}", started.elapsed());
}

fn get(key: &str) -> GetItemInput {
    GetItemInput { table_name: "items".into(), key: item([("pk", AttributeValue::s(key))]), ..Default::default() }
}

#[tokio::test(start_paused = true)]
async fn max_connections_bounds_the_requests_in_flight() {
    let client = client_with_table(ClientConfig { max_connections: Some(2), timeout: 10.0, ..config() }).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 1, 5)).unwrap();
    let started = Instant::now();
    // Five calls of a second each, two at a time: three seconds, and no attempt timed out
    // (an attempt's timer starts when it has a slot).
    let calls = tokio::join!(
        client.get_item(get("a")),
        client.get_item(get("b")),
        client.get_item(get("c")),
        client.get_item(get("d")),
        client.get_item(get("e")),
    );
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    for call in [calls.0, calls.1, calls.2, calls.3, calls.4] {
        assert!(call.result.is_ok(), "{:?}", call.result);
        assert_eq!(call.stats.attempts, 1);
    }
    let events = client.events().drain(1000);
    let waits: Vec<&str> = events
        .iter()
        .filter(|event| event.kind == EventKind::RequestQueued)
        .filter_map(|event| event.fields.iter().find(|(name, _)| *name == "wait_ms").map(|(_, value)| value.as_str()))
        .collect();
    assert_eq!(waits, ["1000", "1000", "2000"]);

    // Without a limit, all five run at once.
    let unbounded = client_with_table(ClientConfig { max_connections: None, ..config() }).await;
    unbounded.memory_backend().unwrap().inject_fault(latency("GetItem", 1, 3)).unwrap();
    let started = Instant::now();
    let _ = tokio::join!(unbounded.get_item(get("a")), unbounded.get_item(get("b")), unbounded.get_item(get("c")));
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn a_wait_for_a_slot_ends_after_the_attempts_timeout_without_total_timeout() {
    // Without total_timeout a saturated client still bounds a call: one slot, calls of 2 s, a
    // timeout of 3 s. The second call waits 2 s and runs; the third waits 3 s for a slot and
    // fails without sending anything.
    let client = client_with_table(ClientConfig {
        max_connections: Some(1),
        timeout: 3.0,
        ..retry(RetryConfig { max_attempts: 1, ..config().retry })
    })
    .await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 2, 3)).unwrap();
    let started = Instant::now();
    let (first, second, third) =
        tokio::join!(client.get_item(get("a")), client.get_item(get("b")), client.get_item(get("c")));
    assert_eq!(started.elapsed(), Duration::from_secs(4));
    assert!(first.result.is_ok(), "{:?}", first.result);
    assert!(second.result.is_ok(), "{:?}", second.result);
    let error = third.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, retryable: true, .. }), "{error:?}");
    assert!(error.to_string().contains("max_connections slots (1) was free within timeout (3 seconds)"), "{error}");
    assert_eq!(third.stats.attempts, 0);
    // The worst saturation is no less visible than a wait that ended with a slot.
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::RequestQueued, "wait_ms"), ["2000", "3000"]);
    assert_eq!(of(&events, EventKind::RequestGaveUp, "reason"), ["max_connections"]);
    assert_eq!(of(&events, EventKind::RequestGaveUp, "attempts"), ["0"]);
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_gets_no_slot_within_its_timeout_ends_with_the_error_it_retried() {
    // One slot, a timeout of 3 s. The put fails at once and backs off; meanwhile two gets of
    // 2 s each take the slot in turn, so the put's retry waits from about 0 s to 3 s and gives
    // up with the error it retried.
    let client = client_with_table(ClientConfig {
        max_connections: Some(1),
        timeout: 3.0,
        ..retry(RetryConfig { max_attempts: 3, base_delay: 0.01, max_delay: 0.01, ..config().retry })
    })
    .await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(fail_with("PutItem", "InternalServerError", "internal", 1)).unwrap();
    backend.inject_fault(latency("GetItem", 2, 2)).unwrap();
    let (put, first, second) =
        tokio::join!(client.put_item(put("p")), client.get_item(get("a")), client.get_item(get("b")));
    assert!(first.result.is_ok() && second.result.is_ok(), "{:?} {:?}", first.result, second.result);
    let error = put.result.unwrap_err();
    assert!(error.to_string().contains("InternalServerError"), "{error}");
    assert_eq!(put.stats.attempts, 1);
    assert_eq!(gave_up_reasons(&client), ["max_connections"]);
    assert!(stored(&client, "p").await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_wait_for_a_slot_ends_at_total_timeout() {
    let client =
        client_with_table(ClientConfig { max_connections: Some(1), timeout: 10.0, ..with_total_timeout(1.0, 3) }).await;
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(latency("GetItem", 5, 1)).unwrap();
    let started = Instant::now();
    let (first, second) = tokio::join!(client.get_item(get("a")), client.get_item(get("b")));
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert!(matches!(&first.result, Err(Error::Transport { sent: true, .. })), "{:?}", first.result);
    // The second call never got a slot: nothing was sent.
    let error = second.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, retryable: true, .. }), "{error:?}");
    assert!(error.to_string().contains("max_connections"), "{error}");
    assert_eq!(second.stats.attempts, 0);
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::RequestQueued, "wait_ms"), ["1000"]);
    assert_eq!(of(&events, EventKind::RequestGaveUp, "reason"), ["total_timeout", "total_timeout"]);
}

#[tokio::test(start_paused = true)]
async fn a_spent_retry_budget_ends_a_batchs_rounds_of_failed_requests() {
    // One attempt per request, 14 tokens: the failed request is sent again once (a retry that
    // takes the tokens), then the batch stops and reports the writes unprocessed.
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig { max_attempts: 1, budget: Some(14), ..config().retry })
    })
    .await;
    kinds(&client);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(100),
            after: 0,
        })
        .unwrap();
    let call = client.batch_write(puts("items", "f", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed.len(), 3);
    assert!(result.error.is_some());
    assert_eq!(call.stats.requests, 2);
    assert_eq!(client.retry_budget().unwrap().available(), 0);
    // Each request gives up after its one attempt; then the batch for want of tokens.
    assert_eq!(gave_up_reasons(&client), ["max_attempts", "max_attempts", "retry_budget"]);
    client.memory_backend().unwrap().clear_faults();

    // A resend that succeeds gives its tokens back, as a call that succeeds after a retry does.
    client.retry_budget().unwrap().refill(100);
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let call = client.batch_write(puts("items", "r", 3), ReturnConsumedCapacity::None).await;
    assert!(call.result.unwrap().unprocessed.is_empty());
    assert_eq!(call.stats.requests, 2);
    assert_eq!(client.retry_budget().unwrap().available(), 14);

    // Unprocessed items are answers, not failures: their rounds take no tokens.
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("BatchWriteItem".into()),
            table: None,
            kind: FaultKind::Unprocessed,
            times: Some(3),
            after: 0,
        })
        .unwrap();
    let result = client.batch_write(puts("items", "u", 3), ReturnConsumedCapacity::None).await.result.unwrap();
    assert!(result.unprocessed.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_spent_retry_budget_ends_a_batch_reads_rounds_of_failed_requests() {
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig { max_attempts: 1, budget: Some(14), ..config().retry })
    })
    .await;
    let internal = |times| Fault {
        operation: Some("BatchGetItem".into()),
        table: None,
        kind: FaultKind::Error { code: "InternalServerError".into(), message: "internal".into() },
        times: Some(times),
        after: 0,
    };
    // A resend that succeeds gives its tokens back.
    client.memory_backend().unwrap().inject_fault(internal(1)).unwrap();
    let call = client.batch_get(keys("items", "k", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert!(result.unprocessed.is_empty() && result.error.is_none());
    assert_eq!(call.stats.requests, 2);
    assert_eq!(client.retry_budget().unwrap().available(), 14);

    // With the budget spent, the batch stops and reports the keys unprocessed.
    kinds(&client);
    client.memory_backend().unwrap().inject_fault(internal(100)).unwrap();
    let call = client.batch_get(keys("items", "k", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed.values().map(|keys| keys.keys.len()).sum::<usize>(), 3);
    assert!(result.error.is_some());
    assert_eq!(call.stats.requests, 2);
    assert_eq!(client.retry_budget().unwrap().available(), 0);
    assert_eq!(gave_up_reasons(&client), ["max_attempts", "max_attempts", "retry_budget"]);
    client.memory_backend().unwrap().clear_faults();
}

#[tokio::test(start_paused = true)]
async fn a_slot_granted_past_total_timeout_starts_no_attempt() {
    // The first call frees its slot at 0.5 s, but the clock jumps past the 1 s deadline before
    // the waiting call runs again (a late wake-up): it sends nothing.
    let client =
        client_with_table(ClientConfig { max_connections: Some(1), timeout: 10.0, ..with_total_timeout(1.0, 3) }).await;
    client
        .memory_backend()
        .unwrap()
        .inject_fault(Fault {
            operation: Some("GetItem".into()),
            table: None,
            kind: FaultKind::Latency(Duration::from_millis(500)),
            times: Some(1),
            after: 0,
        })
        .unwrap();
    let (first, second, ()) = tokio::join!(client.get_item(get("a")), client.put_item(put("b")), async {
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
    });
    assert!(first.result.is_ok(), "{:?}", first.result);
    let error = second.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, .. }), "{error:?}");
    assert_eq!(second.stats.attempts, 0);
    assert!(stored(&client, "b").await.is_none());
}

/// The next `times` calls of `operation` fail with `code` and `message`.
fn fail_with(operation: &str, code: &str, message: &str, times: u32) -> Fault {
    Fault {
        operation: Some(operation.into()),
        table: None,
        kind: FaultKind::Error { code: code.into(), message: message.into() },
        times: Some(times),
        after: 0,
    }
}

const SIGNATURE_EXPIRED: &str =
    "Signature expired: 20261216T010000Z is now earlier than 20261216T010500Z (20261216T011000Z - 5 min.)";

#[tokio::test(start_paused = true)]
async fn a_clock_skew_error_ends_a_managed_batch() {
    // The request's own call retries a clock skew error once; a new round would only meet it
    // again (and retry it again): the batch ends with its writes unprocessed and the error.
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig { max_attempts: 4, budget: None, ..config().retry })
    })
    .await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(fail_with("BatchWriteItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 100)).unwrap();
    // Two chunks of writes: the first fails, the second is never sent.
    let call = client.batch_write(puts("items", "s", 30), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed.len(), 30);
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ClockSkew));
    assert_eq!((call.stats.requests, call.stats.attempts), (1, 2), "one request, retried once");
    assert!(!result.error.as_ref().unwrap().is_retryable(), "refused after the clock was corrected");
    backend.clear_faults();

    // Reads alike: two chunks of keys, one request.
    backend.inject_fault(fail_with("BatchGetItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 100)).unwrap();
    let call = client.batch_get(keys("items", "k", 150), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed["items"].keys.len(), 150);
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ClockSkew));
    assert_eq!((call.stats.requests, call.stats.attempts), (1, 2));
    assert!(!result.error.as_ref().unwrap().is_retryable());
    backend.clear_faults();

    // A retryable error of a later chunk does not replace the clock skew error that ended it.
    let mut kept = Some(Error::from(ServiceError::new("InvalidSignatureException", SIGNATURE_EXPIRED)));
    assert_eq!(kept.as_ref().and_then(Error::kind), Some(ErrorKind::ClockSkew));
    keep_error(&mut kept, Some(Error::from(ServiceError::new("ThrottlingException", "slow down"))));
    assert_eq!(kept.as_ref().and_then(Error::kind), Some(ErrorKind::ClockSkew));
}

#[tokio::test(start_paused = true)]
async fn a_clock_skew_error_its_call_did_not_retry_is_sent_again_once_in_a_batch() {
    // max_attempts=1: the request's call does not retry, so the next round does, once.
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig { max_attempts: 1, budget: None, ..config().retry })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(fail_with("BatchWriteItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 1)).unwrap();
    let call = client.batch_write(puts("items", "o", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert!(result.unprocessed.is_empty() && result.error.is_none(), "{result:?}");
    assert_eq!(call.stats.requests, 2);

    // Refused again: the clock is still off, and the batch ends.
    backend.inject_fault(fail_with("BatchWriteItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 100)).unwrap();
    let call = client.batch_write(puts("items", "t", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!(result.unprocessed.len(), 3);
    assert_eq!(result.error.as_ref().and_then(Error::kind), Some(ErrorKind::ClockSkew));
    assert_eq!(call.stats.requests, 2);
    assert!(!result.error.as_ref().unwrap().is_retryable(), "the resend was refused too");
    backend.clear_faults();

    // A call that did not retry its clock skew error leaves it retryable: the next request is
    // signed with the corrected clock.
    backend.inject_fault(fail_with("PutItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 1)).unwrap();
    let error = client.put_item(put("u")).await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ClockSkew));
    assert!(error.is_retryable());
    backend.clear_faults();

    // A batch whose request ran out of attempts before it could retry its clock skew error
    // (throttled first) sends it again once.
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig {
            max_attempts: 2,
            budget: None,
            base_delay: 0.0,
            throttle_base_delay: 0.0,
            throttle_max_delay: 0.0,
            ..config().retry
        })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(fail_with("BatchWriteItem", "ThrottlingException", "slow down", 1)).unwrap();
    backend.inject_fault(fail_with("BatchWriteItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 1)).unwrap();
    let call = client.batch_write(puts("items", "v", 3), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert!(result.unprocessed.is_empty() && result.error.is_none(), "{result:?}");
    assert_eq!(call.stats.requests, 2);
}

#[tokio::test(start_paused = true)]
async fn a_clock_skew_error_after_a_lost_response_leaves_the_outcome_unknown() {
    // The first attempt may have been applied; the clock skew refusals of the next ones say
    // nothing about it, also once retrying them cannot help.
    let client = client_with_table(retry(RetryConfig { max_attempts: 5, budget: None, ..config().retry })).await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(lose("PutItem")).unwrap();
    backend.inject_fault(fail_with("PutItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 5)).unwrap();
    let error = client.put_item(put("lost")).await.result.unwrap_err();
    assert!(matches!(error, Error::OutcomeUnknown { .. }), "{error:?}");
    backend.clear_faults();
}

#[tokio::test(start_paused = true)]
async fn a_refusal_after_a_lost_response_leaves_the_outcome_unknown() {
    // An expired token, a table or permission taken away, a limit: they refuse this attempt, and
    // say nothing about the earlier one, which wrote the item.
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let codes = [
        "ExpiredTokenException",
        "UnrecognizedClientException",
        "AccessDeniedException",
        "ResourceNotFoundException",
        "LimitExceededException",
        "ItemCollectionSizeLimitExceededException",
        "SomethingNewException",
    ];
    for code in codes {
        kinds(&client);
        backend.inject_fault(lose("PutItem")).unwrap();
        backend.inject_fault(fail("PutItem", code, 1)).unwrap();
        let call = client.put_item(put(code)).await;
        assert!(unknown_message(&call).contains(code), "{:?}", call.result);
        assert_eq!(kinds(&client), [EventKind::RequestRetry, EventKind::RequestOutcomeUnknown], "{code}");
        assert!(stored(&client, code).await.is_some());

        let transaction = || TransactWriteItemsInput {
            transact_items: vec![TransactWriteItem::Put {
                target: TransactTarget { table_name: "items".into(), ..Default::default() },
                item: put(&format!("tx-{code}")).item,
            }],
            ..Default::default()
        };
        backend.inject_fault(lose("TransactWriteItems")).unwrap();
        backend.inject_fault(fail("TransactWriteItems", code, 1)).unwrap();
        assert!(unknown_message(&client.transact_write_items(transaction()).await).contains(code));

        // Without an earlier attempt that may have been applied, the refusal is the answer.
        backend.inject_fault(fail("PutItem", code, 1)).unwrap();
        let error = client.put_item(put("refused")).await.result.unwrap_err();
        assert_eq!(error.as_service().map(|service| service.code.as_str()), Some(code));
        backend.inject_fault(refuse("PutItem", 1)).unwrap();
        backend.inject_fault(fail("PutItem", code, 1)).unwrap();
        let error = client.put_item(put("refused")).await.result.unwrap_err();
        assert_eq!(error.as_service().map(|service| service.code.as_str()), Some(code));
    }
    assert!(stored(&client, "refused").await.is_none());
}

#[tokio::test(start_paused = true)]
async fn an_invalid_request_after_a_lost_response_is_an_answer_unless_the_item_may_be_the_reason() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let lost_then_invalid = |operation: &str| {
        backend.inject_fault(lose(operation)).unwrap();
        backend.inject_fault(fail(operation, "ValidationException", 1)).unwrap();
    };
    lost_then_invalid("PutItem");
    assert_eq!(client.put_item(put("a")).await.result.unwrap_err().kind(), Some(ErrorKind::Validation));
    lost_then_invalid("UpdateItem");
    let call = client.update_item(update("a", "SET m = :v", AttributeValue::s("x"))).await;
    assert!(unknown_message(&call).contains("ValidationException"), "{:?}", call.result);
}

#[tokio::test(start_paused = true)]
async fn an_update_that_writes_nothing_has_no_unknown_outcome() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    client.put_item(put("a")).await.result.unwrap();
    let check = |key: &str, condition: &str| UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", AttributeValue::s(key))]),
        condition_expression: Some(condition.into()),
        expression_attribute_names: BTreeMap::from([("#pk".to_owned(), "pk".to_owned())]),
        ..Default::default()
    };
    let exists = "attribute_exists(#pk) AND attribute_not_exists(gone)";
    backend.inject_fault(lose("UpdateItem")).unwrap();
    backend.inject_fault(throttle("UpdateItem", 10)).unwrap();
    let error = client.update_item(check("a", exists)).await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Throttling), "{error:?}");
    backend.clear_faults();
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let error = client.update_item(check("missing", exists)).await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ConditionalCheckFailed), "no earlier attempt can have caused it");
    // One that may create the item writes.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    backend.inject_fault(throttle("UpdateItem", 10)).unwrap();
    unknown_item(&client.update_item(check("new", "attribute_not_exists(#pk)")).await);
    backend.clear_faults();
    assert!(stored(&client, "new").await.is_some());
}

#[tokio::test(start_paused = true)]
async fn a_transaction_that_only_checks_has_no_unknown_outcome() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    client.put_item(put("a")).await.result.unwrap();
    let target = || TransactTarget {
        table_name: "items".into(),
        condition_expression: Some("attribute_exists(pk)".into()),
        ..Default::default()
    };
    let check = || TransactWriteItem::ConditionCheck { target: target(), key: item([("pk", AttributeValue::s("a"))]) };
    let write = || TransactWriteItem::Put { target: target(), item: item([("pk", AttributeValue::s("a"))]) };
    for (items, unknown) in [(vec![check()], false), (vec![check(), write()], true)] {
        backend.inject_fault(lose("TransactWriteItems")).unwrap();
        backend.inject_fault(fail("TransactWriteItems", "AccessDeniedException", 1)).unwrap();
        let input = TransactWriteItemsInput { transact_items: items, ..Default::default() };
        let error = client.transact_write_items(input).await.result.unwrap_err();
        assert_eq!(matches!(error, Error::OutcomeUnknown { .. }), unknown, "{error:?}");
        backend.clear_faults();
    }
    let exists = "EXISTS(SELECT * FROM items WHERE pk = 'a')";
    backend.inject_fault(lose("ExecuteTransaction")).unwrap();
    backend.inject_fault(fail("ExecuteTransaction", "AccessDeniedException", 1)).unwrap();
    let input = ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement { statement: exists.into(), ..Default::default() }],
        ..Default::default()
    };
    let error = client.execute_transaction(input).await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::AccessDenied), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn a_refusal_after_a_lost_response_of_a_table_operation_is_settled_by_describing_the_table() {
    let client = active_client(&[table_input("old", false), table_input("kept", false)]).await;
    let backend = client.memory_backend().unwrap();
    for (operation, code) in [("CreateTable", "ExpiredTokenException"), ("DeleteTable", "LimitExceededException")] {
        backend.inject_fault(lose(operation)).unwrap();
        backend.inject_fault(fail(operation, code, 1)).unwrap();
    }
    assert_eq!(client.create_table(table_input("made", false)).await.result.unwrap().table_name, "made");
    assert_eq!(client.delete_table("old").await.result.unwrap().table_status, TableStatus::Deleting);

    // The table shows that nothing was applied: the refusal stands. Without a table, nobody knows.
    for operation in ["CreateTable", "DeleteTable"] {
        backend.inject_fault(fail(operation, "InternalServerError", 1)).unwrap();
        backend.inject_fault(fail(operation, "AccessDeniedException", 1)).unwrap();
    }
    let error = client.delete_table("kept").await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::AccessDenied));
    let message = unknown_message(&client.create_table(table_input("never", false)).await);
    assert!(message.contains("a later attempt was refused (AccessDeniedException"), "{message}");

    // A request that is invalid as it is applied nothing at the first attempt either.
    backend.inject_fault(fail("CreateTable", "InternalServerError", 1)).unwrap();
    backend.inject_fault(fail("CreateTable", "ValidationException", 1)).unwrap();
    let error = client.create_table(table_input("invalid", false)).await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Validation), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn a_clock_skew_error_is_retried_once_at_once() {
    let client = client_with_table(retry(RetryConfig { max_attempts: 5, budget: Some(100), ..config().retry })).await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    // The SDK corrected its clock from the refusal's Date: the next attempt is signed right.
    backend.inject_fault(fail_with("PutItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 1)).unwrap();
    let started = Instant::now();
    let call = client.put_item(put("a")).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!((call.stats.attempts, call.stats.throttles), (2, 0));
    assert_eq!(started.elapsed(), Duration::ZERO, "retried at once");
    assert_eq!(kinds(&client), [EventKind::RequestRetry]);
    assert_eq!(client.retry_budget().unwrap().available(), 100, "the success gave the retry's tokens back");

    // A second refusal in the same call: the clock is still off, and the call says so.
    backend.inject_fault(fail_with("PutItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 5)).unwrap();
    let call = client.put_item(put("a")).await;
    let error = call.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ClockSkew));
    assert_eq!(call.stats.attempts, 2, "one retry only, although max_attempts is 5");
    assert!(!error.is_retryable(), "the retry did not help: retrying again cannot either");
    assert!(error.to_string().contains("the host's clock differs from DynamoDB's"), "{error}");
    assert!(!error.may_have_been_applied());
    assert_eq!(client.retry_budget().unwrap().available(), 100 - RETRY_COST, "the retry took tokens");
    backend.clear_faults();

    // A write that must not be sent twice is retried: a refused signature applied nothing.
    client
        .put_item(PutItemInput {
            item: item([("pk", AttributeValue::s("n")), ("n", AttributeValue::n(0))]),
            ..put("n")
        })
        .await
        .result
        .unwrap();
    backend.inject_fault(fail_with("UpdateItem", "InvalidSignatureException", SIGNATURE_EXPIRED, 1)).unwrap();
    let call = client.update_item(update("n", "ADD n :v", AttributeValue::n(1))).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(stored(&client, "n").await.unwrap()["n"], AttributeValue::n(1));

    // Other signature errors stay access denied, and are not retried.
    backend
        .inject_fault(fail_with(
            "PutItem",
            "InvalidSignatureException",
            "The request signature we calculated does not match the signature you provided.",
            1,
        ))
        .unwrap();
    let call = client.put_item(put("a")).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::AccessDenied));
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn too_many_control_plane_operations_are_retried_as_after_throttling() {
    let delays = RetryConfig {
        max_attempts: 3,
        base_delay: 0.0,
        max_delay: 0.0,
        throttle_base_delay: 1.0,
        throttle_max_delay: 1.0,
        budget: Some(100),
        ..config().retry
    };
    let client = client_with_table(retry(delays)).await;
    client.wait_for_table("items", true, Duration::from_secs(5)).await.unwrap();
    let backend = client.memory_backend().unwrap();
    let input = UpdateTimeToLiveInput { table_name: "items".into(), attribute_name: "expires".into(), enabled: true };
    backend
        .inject_fault(fail_with(
            "UpdateTimeToLive",
            "LimitExceededException",
            "Subscriber limit exceeded: Only 10 tables can be created, updated, or deleted simultaneously",
            2,
        ))
        .unwrap();
    let started = Instant::now();
    let call = client.update_time_to_live(input.clone()).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!((call.stats.attempts, call.stats.throttles), (3, 0), "not counted as throttled");
    assert!(started.elapsed() > Duration::ZERO, "throttling's backoff, not base_delay's (0)");
    // Two retries of a throttling retry's 5 tokens; the success gives the last one's back.
    assert_eq!(client.retry_budget().unwrap().available(), 100 - THROTTLING_RETRY_COST);
    backend
        .inject_fault(fail_with(
            "UpdateTimeToLive",
            "LimitExceededException",
            "Subscriber limit exceeded: Only 10 tables can be created, updated, or deleted simultaneously",
            3,
        ))
        .unwrap();
    let call = client.update_time_to_live(input).await;
    assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::LimitExceeded));
    assert_eq!(client.retry_budget().unwrap().available(), 100 - 3 * THROTTLING_RETRY_COST);

    // One index at a time takes minutes (ensure_tables() waits for it): not retried.
    backend
        .inject_fault(fail_with(
            "UpdateTable",
            "LimitExceededException",
            "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table",
            1,
        ))
        .unwrap();
    let call = client.update_table(UpdateTableInput { table_name: "items".into(), ..Default::default() }).await;
    let error = call.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::LimitExceeded));
    assert!(!error.is_retryable());
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn replicated_write_conflicts_are_retried_and_applied_nothing() {
    let client = client_with_table(retry(RetryConfig { budget: Some(100), ..config().retry })).await;
    let backend = client.memory_backend().unwrap();
    client
        .put_item(PutItemInput {
            item: item([("pk", AttributeValue::s("a")), ("n", AttributeValue::n(0))]),
            ..put("a")
        })
        .await
        .result
        .unwrap();
    let conflict = "Conflict with a write of the item in another Region";
    // A write that would apply twice is sent again: the conflict applied nothing.
    backend.inject_fault(fail_with("UpdateItem", "ReplicatedWriteConflictException", conflict, 1)).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(stored(&client, "a").await.unwrap()["n"], AttributeValue::n(1), "applied once");

    backend.inject_fault(fail_with("UpdateItem", "ReplicatedWriteConflictException", conflict, 3)).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    let error = call.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::ReplicatedWriteConflict));
    assert!(error.is_retryable() && !error.may_have_been_applied());
    assert_eq!(call.stats.attempts, 3);
    assert_eq!(client.retry_budget().unwrap().available(), 100, "a conflict takes nothing from the budget");
}

fn transact_put(key: &str) -> TransactWriteItemsInput {
    let target = TransactTarget { table_name: "items".into(), ..Default::default() };
    TransactWriteItemsInput {
        transact_items: vec![TransactWriteItem::Put { target, item: item([("pk", AttributeValue::s(key))]) }],
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn conflicts_on_one_item_leave_the_retry_budget_to_the_other_calls() {
    // A budget of one retry: conflicts, of transactions and single writes, need none of it.
    let client = client_with_table(retry(RetryConfig { budget: Some(RETRY_COST), ..config().retry })).await;
    let backend = client.memory_backend().unwrap();
    let conflict = "TransactionConflictException";
    backend
        .inject_fault(fail_with("TransactWriteItems", conflict, "Transaction is ongoing for the item", 300))
        .unwrap();
    backend.inject_fault(fail_with("UpdateItem", conflict, "Transaction is ongoing for the item", 300)).unwrap();
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..100 {
        let (transactions, updates) = (client.clone(), client.clone());
        calls.spawn(async move {
            let call = transactions.transact_write_items(transact_put("hot")).await;
            (call.result.map(|_| ()), call.stats.attempts)
        });
        calls.spawn(async move {
            let call = updates.update_item(update("hot", "SET n = :v", AttributeValue::n(1))).await;
            (call.result.map(|_| ()), call.stats.attempts)
        });
    }
    while let Some(call) = calls.join_next().await {
        let (result, attempts) = call.unwrap();
        assert!(result.unwrap_err().is_conflict());
        assert_eq!(attempts, 3, "max_attempts bounds the retries, not the budget");
    }
    assert_eq!(client.retry_budget().unwrap().available(), RETRY_COST);
    assert!(gave_up_reasons(&client).iter().all(|reason| reason == "max_attempts"));

    // A call on another item still retries.
    backend.inject_fault(fail_with("PutItem", "InternalServerError", "internal", 1)).unwrap();
    let call = client.put_item(put("cold")).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 2);
}

#[tokio::test(start_paused = true)]
async fn conflicts_are_retried_with_a_spent_budget_and_an_outage_is_not() {
    let client = client_with_table(retry(RetryConfig { budget: Some(RETRY_COST), ..config().retry })).await;
    let budget = client.retry_budget().unwrap();
    assert!(budget.take(RETRY_COST));
    let backend = client.memory_backend().unwrap();
    // The budget bounds the server errors a transaction meets among its conflicts.
    backend.inject_fault(fail_with("TransactWriteItems", "TransactionConflictException", "conflict", 1)).unwrap();
    backend.inject_fault(fail_with("TransactWriteItems", "InternalServerError", "internal", 1)).unwrap();
    kinds(&client);
    let call = client.transact_write_items(transact_put("a")).await;
    assert_eq!(call.stats.attempts, 2, "the conflict was retried, the 500 was not");
    assert!(call.result.is_err());
    assert_eq!(gave_up_reasons(&client), ["retry_budget"]);

    // A success gives back the tokens of the last retry that took some, also when a conflict
    // came after it.
    budget.refill(RETRY_COST);
    backend.inject_fault(fail_with("TransactWriteItems", "InternalServerError", "internal", 1)).unwrap();
    backend.inject_fault(fail_with("TransactWriteItems", "TransactionConflictException", "conflict", 1)).unwrap();
    let call = client.transact_write_items(transact_put("a")).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 3);
    assert_eq!(budget.available(), RETRY_COST);
}

#[tokio::test(start_paused = true)]
async fn a_batch_resend_after_a_conflict_keeps_the_tokens_of_the_one_before_it() {
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 5,
        ..retry(RetryConfig { max_attempts: 1, budget: Some(100), ..config().retry })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    // Round 1 is throttled (its resend takes 5 tokens), round 2 meets a conflict (none), round 3
    // succeeds and gives the 5 back.
    for operation in ["BatchWriteItem", "BatchGetItem"] {
        backend.inject_fault(fail_with(operation, "ThrottlingException", "slow down", 1)).unwrap();
        backend.inject_fault(fail_with(operation, "ReplicatedWriteConflictException", "conflict", 1)).unwrap();
    }
    let call = client.batch_write(puts("items", "k", 3), ReturnConsumedCapacity::None).await;
    assert!(call.result.unwrap().unprocessed.is_empty());
    assert_eq!(call.stats.requests, 3);
    assert_eq!(client.retry_budget().unwrap().available(), 100);
    let call = client.batch_get(keys("items", "k", 3), ReturnConsumedCapacity::None).await;
    assert_eq!(call.stats.requests, 3);
    assert_eq!(client.retry_budget().unwrap().available(), 100);
}

#[tokio::test(start_paused = true)]
async fn throttling_reasons_reach_the_error_and_the_events() {
    let client = client_with_table(retry(RetryConfig { max_attempts: 2, ..config().retry })).await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    backend
        .inject_fault(Fault {
            operation: Some("PutItem".into()),
            table: Some("items".into()),
            kind: FaultKind::Throttled {
                code: "ThrottlingException".into(),
                message: "Throughput exceeds the current capacity for one or more partitions.".into(),
                reasons: vec!["TableWriteKeyRangeThroughputExceeded".into()],
            },
            times: Some(2),
            after: 0,
        })
        .unwrap();
    let call = client.put_item(put("a")).await;
    let error = call.result.unwrap_err();
    let service = error.as_service().unwrap();
    assert_eq!(service.kind, ErrorKind::Throttling);
    let arn = "arn:aws:dynamodb:us-east-1:000000000000:table/items";
    assert_eq!(
        service.throttling_reasons,
        [crate::error::ThrottlingReason {
            reason: "TableWriteKeyRangeThroughputExceeded".into(),
            resource: Some(arn.into())
        }]
    );
    assert!(error.to_string().ends_with("(throttling reasons: TableWriteKeyRangeThroughputExceeded)"), "{error}");
    let reasons: Vec<String> = client
        .events()
        .drain(1000)
        .into_iter()
        .filter(|event| event.kind == EventKind::RequestThrottled)
        .filter_map(|event| event.fields.iter().find(|(name, _)| *name == "reasons").map(|(_, value)| value.clone()))
        .collect();
    let expected = format!("TableWriteKeyRangeThroughputExceeded {arn}");
    assert_eq!(reasons, [expected.clone(), expected]);
}

#[tokio::test(start_paused = true)]
async fn a_call_cancelled_in_its_backoff_gives_back_the_tokens_of_the_retry_it_never_sent() {
    // Long delays: a backoff jittered under the timer's millisecond would send the retry first.
    let config = RetryConfig { budget: Some(100), throttle_base_delay: 1e4, throttle_max_delay: 1e4, ..config().retry };
    let client = client_with_table(retry(config)).await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(throttle("PutItem", 100)).unwrap();
    for _ in 0..30 {
        // Cancelled (dropped) while it waits to send its first retry.
        let cancelled = tokio::time::timeout(Duration::from_micros(1), client.put_item(put("a"))).await;
        assert!(cancelled.is_err());
    }
    assert_eq!(client.retry_budget().unwrap().available(), 100, "no retry was sent: no token is spent");
    backend.clear_faults();
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_never_gets_a_slot_gives_its_tokens_back() {
    // As above, with a budget: the put's retry waits for the slot until its timeout and is never
    // sent, so the 14 tokens it took come back.
    let client = client_with_table(ClientConfig {
        max_connections: Some(1),
        timeout: 3.0,
        ..retry(RetryConfig { max_attempts: 3, base_delay: 0.01, max_delay: 0.01, budget: Some(100), ..config().retry })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(fail_with("PutItem", "InternalServerError", "internal", 1)).unwrap();
    backend.inject_fault(latency("GetItem", 2, 2)).unwrap();
    let (sent, _, _) = tokio::join!(client.put_item(put("p")), client.get_item(get("a")), client.get_item(get("b")));
    assert_eq!(sent.stats.attempts, 1);
    assert_eq!(client.retry_budget().unwrap().available(), 100);

    // Cancelled (dropped) while it waits for the slot: the same.
    backend.inject_fault(fail_with("PutItem", "InternalServerError", "internal", 1)).unwrap();
    backend.inject_fault(latency("GetItem", 2, 1)).unwrap();
    let (cancelled, _) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(1), client.put_item(put("p"))),
        client.get_item(get("a"))
    );
    assert!(cancelled.is_err());
    assert_eq!(client.retry_budget().unwrap().available(), 100);
}

#[tokio::test(start_paused = true)]
async fn a_batch_cancelled_in_its_backoff_gives_back_the_tokens_of_the_resend() {
    let config = RetryConfig { max_attempts: 1, budget: Some(100), ..config().retry };
    let client = client_with_table(retry(config)).await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(throttle("BatchWriteItem", 100)).unwrap();
    backend.inject_fault(throttle("BatchGetItem", 100)).unwrap();
    for _ in 0..10 {
        let writes = client.batch_write(puts("items", "k", 10), ReturnConsumedCapacity::None);
        assert!(tokio::time::timeout(Duration::from_micros(1), writes).await.is_err());
        let reads = client.batch_get(keys("items", "k", 10), ReturnConsumedCapacity::None);
        assert!(tokio::time::timeout(Duration::from_micros(1), reads).await.is_err());
    }
    assert_eq!(client.retry_budget().unwrap().available(), 100, "no resend was sent: no token is spent");
    backend.clear_faults();
}

#[tokio::test(start_paused = true)]
async fn a_batch_resend_that_never_gets_a_slot_gives_its_tokens_back() {
    // One slot: the batch's request is throttled, and two gets of 2 s each take the slot in turn
    // during the backoff, so the resend waits for it past the timeout of 3 s and is not sent.
    let client = client_with_table(ClientConfig {
        max_connections: Some(1),
        timeout: 3.0,
        ..retry(RetryConfig { max_attempts: 1, budget: Some(100), ..config().retry })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(throttle("BatchWriteItem", 1)).unwrap();
    backend.inject_fault(latency("GetItem", 2, 2)).unwrap();
    let (batch, _, _) = tokio::join!(
        client.batch_write(puts("items", "k", 10), ReturnConsumedCapacity::None),
        client.get_item(get("a")),
        client.get_item(get("b"))
    );
    // The next round sends it again, and its success gives that resend's tokens back.
    assert!(batch.result.unwrap().unprocessed.is_empty());
    assert_eq!((batch.stats.requests, batch.stats.attempts), (3, 2), "one request got no slot");
    assert_eq!(client.retry_budget().unwrap().available(), 100, "the resend that got no slot kept no token");
}

#[tokio::test(start_paused = true)]
async fn a_batch_cancelled_while_its_resend_is_in_flight_keeps_the_tokens() {
    let client = client_with_table(ClientConfig {
        timeout: 10.0,
        ..retry(RetryConfig {
            max_attempts: 1,
            budget: Some(100),
            throttle_base_delay: 0.01,
            throttle_max_delay: 0.01,
            ..config().retry
        })
    })
    .await;
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(throttle("BatchWriteItem", 1)).unwrap();
    backend.inject_fault(latency("BatchWriteItem", 5, 1)).unwrap();
    let batch = client.batch_write(puts("items", "k", 10), ReturnConsumedCapacity::None);
    assert!(tokio::time::timeout(Duration::from_millis(500), batch).await.is_err());
    assert_eq!(client.retry_budget().unwrap().available(), 100 - THROTTLING_RETRY_COST, "the resend was sent");
}

/// Runs into the time limit of its attempt, `sent` or not.
fn stuck(sent: bool) -> impl Future<Output = Result<WriteItemOutput>> {
    Attempt::sending(move || sent);
    std::future::pending()
}

#[tokio::test(start_paused = true)]
async fn an_attempt_that_timed_out_before_it_was_sent_is_retried_and_leaves_no_unknown_outcome() {
    // As an ADD, which is never sent twice when it may have been applied.
    let client = client_with_table(config()).await;
    kinds(&client);
    let once = || Safety::once("sending it again could apply it twice".to_owned());
    let unsent = client.run(Operation::PutItem, Some("items"), once(), || async { stuck(false).await }).await;
    assert_eq!(unsent.stats.attempts, 3);
    let error = unsent.result.unwrap_err();
    assert!(matches!(error, Error::Transport { sent: false, retryable: true, .. }), "{error:?}");
    assert!(error.to_string().contains("not sent: no connection within 1 seconds (timeout)"), "{error}");
    assert_eq!(gave_up_reasons(&client), ["max_attempts"]);

    let sent = client.run(Operation::PutItem, Some("items"), once(), || async { stuck(true).await }).await;
    assert_eq!(sent.stats.attempts, 1);
    assert!(matches!(sent.result, Err(Error::OutcomeUnknown { .. })), "{:?}", sent.result);

    // A backend that says nothing may have sent it.
    let silent = client.run(Operation::PutItem, Some("items"), once(), std::future::pending::<Result<_>>).await;
    assert_eq!(silent.stats.attempts, 1);
    assert!(matches!(silent.result, Err(Error::OutcomeUnknown { .. })), "{:?}", silent.result);
}

#[tokio::test(start_paused = true)]
async fn a_transaction_canceled_for_throttling_counts_as_throttled() {
    let client = client_with_table(config()).await;
    kinds(&client);
    let canceled = || {
        Error::Service(Box::new(ServiceError {
            cancellation_reasons: ["None", "ThrottlingError"]
                .map(|code| CancellationReason { code: code.into(), message: None, item: None })
                .into(),
            ..ServiceError::new("TransactionCanceledException", "canceled")
        }))
    };
    let call = client
        .run(Operation::TransactWriteItems, None, Safety::transaction(), || {
            std::future::ready(Err::<TransactWriteItemsOutput, _>(canceled()))
        })
        .await;
    assert_eq!((call.stats.attempts, call.stats.throttles), (3, 3));
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::RequestThrottled, "reasons"), ["ThrottlingError"; 3]);
    assert_eq!(of(&events, EventKind::RequestThrottled, "code"), ["TransactionCanceledException"; 3]);
}

#[tokio::test(start_paused = true)]
async fn chunks_kept_back_by_the_deadline_say_so_without_retry_timeouts_too() {
    let retry = RetryConfig { retry_timeouts: false, total_timeout: Some(0.5), ..config().retry };
    let client = client_with_table(ClientConfig { retry, ..config() }).await;
    kinds(&client);
    let backend = client.memory_backend().unwrap();
    backend.inject_fault(latency("BatchWriteItem", 5, 1)).unwrap();
    let call = client.batch_write(puts("items", "a", 60), ReturnConsumedCapacity::None).await;
    assert_eq!(call.result.unwrap().unprocessed.len(), 60);
    let events: Vec<_> = client.events().drain(1000);
    let expected = ["retry_timeouts", "total_timeout", "total_timeout"];
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), expected);

    backend.inject_fault(latency("BatchGetItem", 5, 1)).unwrap();
    client.batch_get(keys("items", "a", 250), ReturnConsumedCapacity::None).await.result.unwrap();
    let events: Vec<_> = client.events().drain(1000);
    assert_eq!(of(&events, EventKind::BatchIncomplete, "reason"), expected);
}

#[tokio::test(start_paused = true)]
async fn partiql_transactions_are_sent_again_with_a_token_made_for_them() {
    let client = client_with_table(config()).await;
    client
        .put_item(PutItemInput {
            item: item([("pk", AttributeValue::s("a")), ("n", AttributeValue::n(0))]),
            ..put("a")
        })
        .await
        .result
        .unwrap();
    client.memory_backend().unwrap().inject_fault(lose("ExecuteTransaction")).unwrap();
    let statement = "UPDATE items SET n = n + 1 WHERE pk = 'a'";
    let input = ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement { statement: statement.into(), ..Default::default() }],
        ..Default::default()
    };
    let call = client.execute_transaction(input).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(stored(&client, "a").await.unwrap()["n"], AttributeValue::n(1), "applied once");
}

#[tokio::test(start_paused = true)]
async fn old_values_of_updates_and_statements_after_a_lost_answer_are_unknown() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let row = |n: i64| item([("pk", AttributeValue::s("a")), ("n", AttributeValue::n(n))]);
    let statement = |text: &str| ExecuteStatementInput { statement: text.into(), ..Default::default() };
    client.put_item(PutItemInput { item: row(1), ..put("a") }).await.result.unwrap();

    // The second attempt returns, as the old item, what the first one wrote.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let input =
        UpdateItemInput { return_values: ReturnValues::AllOld, ..update("a", "SET n = :v", AttributeValue::n(2)) };
    let call = client.update_item(input).await;
    assert_eq!((unknown_item(&call), call.stats.attempts), (Some(row(2)), 2));

    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("UPDATE items SET n = 3 WHERE pk = 'a' RETURNING ALL OLD *")).await;
    assert_eq!((unknown_item(&call), call.stats.attempts), (Some(row(3)), 2));

    // One that returns nothing of the item is sent again, and answered.
    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("UPDATE items SET n = 4 WHERE pk = 'a'")).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 2);
    assert_eq!(stored(&client, "a").await, Some(row(4)));

    // New values are the same however often the update was applied.
    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("UPDATE items SET n = 5 WHERE pk = 'a' RETURNING ALL NEW *")).await;
    assert_eq!(call.result.unwrap().items, [row(5)]);
    assert_eq!(call.stats.attempts, 2);

    // A refusal may be about the item as it is by now, so it says nothing of the first attempt.
    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    backend.inject_fault(fail("ExecuteStatement", "ValidationException", 1)).unwrap();
    let call = client.execute_statement(statement("UPDATE items SET n = 6 WHERE pk = 'a'")).await;
    assert_eq!((unknown_item(&call), call.stats.attempts), (None, 2));
    assert_eq!(stored(&client, "a").await, Some(row(6)));

    // The first attempt removed the value that the second one would return, or wrote it.
    for (text, old) in [
        ("UPDATE items REMOVE n WHERE pk = 'a' RETURNING MODIFIED OLD *", None),
        ("UPDATE items SET n = 7 WHERE pk = 'a' RETURNING MODIFIED OLD *", Some(item([("n", AttributeValue::n(7))]))),
        ("UPDATE items SET n = set_delete(n, <<7>>) WHERE pk = 'a' RETURNING MODIFIED OLD *", None),
    ] {
        let stored = item([("pk", AttributeValue::s("a")), ("n", AttributeValue::Ns(vec![7.into()]))]);
        client.put_item(PutItemInput { item: stored, ..put("a") }).await.result.unwrap();
        backend.inject_fault(lose("ExecuteStatement")).unwrap();
        let call = client.execute_statement(statement(text)).await;
        assert_eq!((unknown_item(&call), call.stats.attempts), (old, 2), "{text}");
    }

    // The first attempt deleted the item: the second one finds nothing to return.
    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let call = client.execute_statement(statement("DELETE FROM items WHERE pk = 'a' RETURNING ALL OLD *")).await;
    assert_eq!((unknown_item(&call), call.stats.attempts), (None, 2));
}

/// The description of [`table_input`]'s table, with `fields` changed.
fn described_with(indexed: bool, fields: Value) -> (u16, Value) {
    let (status, mut description) = described("things", "ACTIVE");
    let table = description["Table"].as_object_mut().unwrap();
    if indexed {
        table["AttributeDefinitions"].as_array_mut().unwrap().push(json!({"AttributeName": "g", "AttributeType": "S"}));
        table.insert("GlobalSecondaryIndexes".into(), json!([described_index("g", "INCLUDE", &["count", "label"])]));
    }
    table.extend(fields.as_object().unwrap().clone());
    (status, description)
}

fn described_index(key: &str, projection: &str, attributes: &[&str]) -> Value {
    json!({
        "IndexName": "by_g", "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}], "IndexStatus": "ACTIVE",
        "Projection": {"ProjectionType": projection, "NonKeyAttributes": attributes},
    })
}

#[tokio::test(start_paused = true)]
async fn a_table_that_differs_from_the_request_was_not_made_by_a_lost_create_table() {
    let definitions = |kind: &str| json!([{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "g", "AttributeType": kind}]);
    let local = json!([described_index("pk", "ALL", &[])]);
    let cases = [
        (true, json!({}), true),
        (false, json!({}), false),
        (true, json!({"KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}]}), false),
        (true, json!({"AttributeDefinitions": definitions("S")}), true),
        (true, json!({"AttributeDefinitions": definitions("N")}), false),
        (true, json!({"GlobalSecondaryIndexes": [described_index("h", "INCLUDE", &["label", "count"])]}), false),
        (true, json!({"GlobalSecondaryIndexes": [described_index("g", "INCLUDE", &["label"])]}), false),
        (true, json!({"GlobalSecondaryIndexes": [described_index("g", "ALL", &[])]}), false),
        (true, json!({"GlobalSecondaryIndexes": [described_index("g", "ALL", &["label", "count"])]}), false),
        (true, json!({"LocalSecondaryIndexes": local}), false),
    ];
    for (indexed, fields, ours) in cases {
        let answers = vec![
            refused(500, "InternalServerError"),
            refused(400, "ResourceInUseException"),
            described_with(indexed, fields.clone()),
        ];
        let (client, _) = canned_client(answers).await;
        let result = client.create_table(table_input("things", true)).await.result;
        if ours {
            assert!(result.is_ok(), "{fields} {result:?}");
        } else {
            assert_eq!(result.unwrap_err().kind(), Some(ErrorKind::ResourceInUse), "{indexed} {fields}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_the_description_does_not_show_was_not_made_by_a_lost_update_table() {
    use crate::types::{ProvisionedThroughput, SseSpecification, StreamSpecification, StreamViewType, TableClass};
    let request = || UpdateTableInput { table_name: "things".into(), ..Default::default() };
    let index_update = |update| UpdateTableInput { global_secondary_index_updates: vec![update], ..request() };
    let units = ProvisionedThroughput { read_capacity_units: 5, write_capacity_units: 6 };
    let units_json = |read: i64| json!({"ReadCapacityUnits": read, "WriteCapacityUnits": 6});
    let of_index = |fields: Value| {
        let mut index = described_index("g", "INCLUDE", &["label", "count"]);
        index.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
        json!({"GlobalSecondaryIndexes": [index]})
    };
    let stream = |enabled: bool, view_type: Option<StreamViewType>| UpdateTableInput {
        stream_specification: Some(StreamSpecification { enabled, view_type }),
        ..request()
    };
    let streaming = |view: &str| json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": view}});
    let capacity = GlobalSecondaryIndexUpdate::Update {
        index_name: "by_g".into(),
        provisioned_throughput: Some(units),
        on_demand_throughput: None,
    };
    let create = |key: &str| index_update(GlobalSecondaryIndexUpdate::Create(index("by_g", key)));
    let delete = || index_update(GlobalSecondaryIndexUpdate::Delete { index_name: "by_g".into() });
    let sse = SseSpecification { enabled: true, sse_type: None, kms_master_key_id: None };
    // (the request, what the description shows, whether that is what was requested)
    let cases = [
        (
            UpdateTableInput { billing_mode: Some(BillingMode::Provisioned), ..request() },
            [
                (json!({"BillingModeSummary": {"BillingMode": "PROVISIONED"}}), true),
                (json!({"BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"}}), false),
            ],
        ),
        (
            UpdateTableInput { provisioned_throughput: Some(units), ..request() },
            [
                (json!({"ProvisionedThroughput": units_json(5)}), true),
                (json!({"ProvisionedThroughput": units_json(4)}), false),
            ],
        ),
        (
            index_update(capacity),
            [
                (of_index(json!({"ProvisionedThroughput": units_json(5)})), true),
                (of_index(json!({"ProvisionedThroughput": units_json(4)})), false),
            ],
        ),
        (create("g"), [(of_index(json!({})), true), (json!({}), false)]),
        (
            create("h"),
            [
                (json!({"GlobalSecondaryIndexes": [described_index("h", "INCLUDE", &["count", "label"])]}), true),
                (of_index(json!({})), false),
            ],
        ),
        (
            create("g"),
            [
                (of_index(json!({"Projection": {"ProjectionType": "ALL"}})), false),
                (of_index(json!({"Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["count"]}})), false),
            ],
        ),
        (delete(), [(json!({}), true), (of_index(json!({})), false)]),
        (
            stream(true, Some(StreamViewType::NewImage)),
            [(streaming("NEW_IMAGE"), true), (streaming("OLD_IMAGE"), false)],
        ),
        (stream(true, None), [(streaming("OLD_IMAGE"), true), (json!({}), false)]),
        (stream(false, None), [(json!({}), true), (streaming("OLD_IMAGE"), false)]),
        (
            stream(false, None),
            [(json!({"StreamSpecification": {"StreamEnabled": false}}), true), (streaming("NEW_IMAGE"), false)],
        ),
        (
            UpdateTableInput { table_class: Some(TableClass::StandardInfrequentAccess), ..request() },
            [
                (json!({"TableClassSummary": {"TableClass": "STANDARD_INFREQUENT_ACCESS"}}), true),
                (json!({"TableClassSummary": {"TableClass": "STANDARD"}}), false),
            ],
        ),
        (
            UpdateTableInput { deletion_protection_enabled: Some(true), ..request() },
            [(json!({"DeletionProtectionEnabled": true}), true), (json!({}), false)],
        ),
        // Descriptions do not show encryption as it was requested.
        (
            UpdateTableInput { sse_specification: Some(sse), ..request() },
            [(json!({"SSEDescription": {"Status": "ENABLED"}}), false), (json!({}), false)],
        ),
    ];
    for (request, shown) in cases {
        for (fields, applied) in shown {
            // Refused after a 500, and no answer at all.
            let refusals = [refused(400, "ValidationException"), refused(500, "InternalServerError")];
            for (refusal, kind) in refusals.into_iter().zip([ErrorKind::Validation, ErrorKind::Internal]) {
                let mut answers = vec![refused(500, "InternalServerError"), refusal.clone()];
                if kind == ErrorKind::Internal {
                    answers.push(refusal);
                }
                answers.push(described_with(false, fields.clone()));
                let (client, _) = canned_client(answers).await;
                let result = client.update_table(request.clone()).await.result;
                if applied {
                    assert!(result.is_ok(), "{request:?} {fields} {result:?}");
                } else {
                    assert_eq!(result.unwrap_err().kind(), Some(kind), "{request:?} {fields}");
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn deletes_that_no_attempt_answered_are_settled_by_what_is_left() {
    let lost = || vec![refused(500, "InternalServerError"); 3];
    let after = |answer: (u16, Value)| [lost(), vec![answer]].concat();

    // The table is still there: nothing was deleted, and the error can be retried.
    let (client, canned) = canned_client(after(described("things", "ACTIVE"))).await;
    let error = client.delete_table("things").await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Internal));
    assert!(error.is_retryable());
    assert_eq!(canned.requests().last().unwrap().0, "DescribeTable");
    // It goes, or is gone.
    let (client, _) = canned_client(after(described("things", "DELETING"))).await;
    assert_eq!(client.delete_table("things").await.result.unwrap().table_status, TableStatus::Deleting);
    let (client, _) = canned_client(after(refused(400, "ResourceNotFoundException"))).await;
    assert_eq!(client.delete_table("things").await.result.unwrap().table_status, TableStatus::Deleting);
    // Nobody can tell.
    let (client, _) = canned_client(after(refused(400, "AccessDeniedException"))).await;
    let call = client.delete_table("things").await;
    assert!(unknown_message(&call).contains("describing the table to find out failed"), "{:?}", call.result);

    let backup = |status: &str| {
        let details = json!({
            "BackupArn": "arn:b", "BackupName": "b", "BackupStatus": status, "BackupType": "USER",
            "BackupCreationDateTime": 1.5,
        });
        (200, json!({"BackupDescription": {"BackupDetails": details}}))
    };
    let (client, canned) = canned_client(after(backup("AVAILABLE"))).await;
    let error = client.delete_backup("arn:b").await.result.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Internal));
    assert_eq!(canned.requests().last().unwrap().0, "DescribeBackup");
    for answer in [backup("DELETED"), refused(400, "BackupNotFoundException")] {
        let (client, _) = canned_client(after(answer)).await;
        let call = client.delete_backup("arn:b").await;
        assert!(unknown_message(&call).contains("no longer exists"), "{:?}", call.result);
    }
    // Refused for another reason than a backup that is gone.
    let answers = vec![refused(500, "InternalServerError"), refused(400, "BackupInUseException"), backup("AVAILABLE")];
    let (client, _) = canned_client(answers).await;
    let error = client.delete_backup("arn:b").await.result.unwrap_err();
    assert_eq!(error.as_service().unwrap().code, "BackupInUseException");
    let (client, _) = canned_client(after(refused(400, "AccessDeniedException"))).await;
    let call = client.delete_backup("arn:b").await;
    assert!(unknown_message(&call).contains("describing the backup to find out failed"), "{:?}", call.result);
}

#[tokio::test(start_paused = true)]
async fn each_attempt_of_an_update_stores_a_version_of_its_own() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let update = || UpdateItemInput {
        table_name: "items".into(),
        key: item([("pk", "a".into())]),
        update_expression: Some("SET v = :v, shown = :shown, note = :note".into()),
        expression_attribute_values: BTreeMap::from([
            (":v".to_owned(), AttributeValue::from("00112233445566ff")),
            (":shown".to_owned(), AttributeValue::from("V#00112233445566ff#a")),
            (":note".to_owned(), AttributeValue::from("ff")),
        ])
        .into_iter()
        .collect(),
        ..Default::default()
    };
    for (lost, version, expected) in [
        (0, Some("00112233445566ff"), "00112233445566ff"),
        (1, Some("00112233445566ff"), "0011223344556600"),
        (2, Some("00112233445566ff"), "0011223344556601"),
        (2, None, "00112233445566ff"),
    ] {
        for _ in 0..lost {
            backend.inject_fault(lose("UpdateItem")).unwrap();
        }
        client.update_item_versioned(update(), version).await.result.unwrap();
        let stored = stored(&client, "a").await.unwrap();
        assert_eq!(stored["v"], AttributeValue::from(expected));
        assert_eq!(stored["shown"], AttributeValue::from(format!("V#{expected}#a").as_str()));
        assert_eq!(stored["note"], AttributeValue::from("ff"));
    }
    assert_eq!(renewed_version("7", 1), None);
    assert_eq!(renewed_version("not hex", 1), None);
    assert_eq!(renewed_version("vé", 1), None);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_outcome_carries_the_item_that_the_next_attempts_condition_found() {
    // An application finds out from it whether its write was applied, without another read.
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    let set = |from: i64, to: i64| UpdateItemInput {
        condition_expression: Some("n = :from".into()),
        expression_attribute_values: BTreeMap::from([
            (":v".to_owned(), AttributeValue::n(to)),
            (":from".to_owned(), AttributeValue::n(from)),
        ]),
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..update("a", "SET n = :v", AttributeValue::n(0))
    };
    client.update_item(update("a", "SET n = :v", AttributeValue::n(1))).await.result.unwrap();
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(set(1, 2)).await;
    assert_eq!(unknown_item(&call), stored(&client, "a").await);
    assert!(unknown_message(&call).contains("condition may have failed because of it"), "{:?}", call.result);

    // PartiQL's, too.
    backend.inject_fault(lose("ExecuteStatement")).unwrap();
    let statement = ExecuteStatementInput {
        statement: "UPDATE items SET n = 3 WHERE pk = 'a' AND n = 2".into(),
        return_values_on_condition_check_failure: ReturnValuesOnConditionCheckFailure::AllOld,
        ..Default::default()
    };
    let call = client.execute_statement(statement).await;
    assert_eq!(unknown_item(&call), stored(&client, "a").await);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_that_the_lost_attempt_may_have_caused_leaves_the_outcome_unknown() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    client.put_item(put("a")).await.result.unwrap();
    let statement =
        || ExecuteStatementInput { statement: "UPDATE items SET n = 3 WHERE pk = 'a'".into(), ..Default::default() };
    // A ValidationException may be about what the first attempt left.
    for operation in ["UpdateItem", "ExecuteStatement"] {
        backend.inject_fault(lose(operation)).unwrap();
        backend.inject_fault(fail(operation, "ValidationException", 1)).unwrap();
        let message = if operation == "UpdateItem" {
            unknown_message(&client.update_item(update("a", "SET n = :v", AttributeValue::n(3))).await)
        } else {
            unknown_message(&client.execute_statement(statement()).await)
        };
        assert!(message.contains("no later attempt answered whether it was (ValidationException"), "{message}");
    }
    // A write that would count twice is not sent again.
    backend.inject_fault(lose("UpdateItem")).unwrap();
    let call = client.update_item(update("a", "ADD n :v", AttributeValue::n(1))).await;
    assert!(unknown_message(&call).contains("sending the write again could apply it twice"), "{:?}", call.result);
    assert_eq!(call.stats.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn throttled_calls_are_retried_without_retry_timeouts() {
    let client = client_with_table(retry(RetryConfig { retry_timeouts: false, ..config().retry })).await;
    client.memory_backend().unwrap().inject_fault(throttle("PutItem", 2)).unwrap();
    let call = client.put_item(put("a")).await;
    assert!(call.result.is_ok(), "DynamoDB answered: {:?}", call.result);
    assert_eq!(call.stats.attempts, 3);
}

#[tokio::test(start_paused = true)]
async fn a_lookup_that_fails_says_what_ended_the_call() {
    let client = active_client(&[table_input("things", false)]).await;
    let backend = client.memory_backend().unwrap();
    let protect = || UpdateTableInput {
        table_name: "things".into(),
        deletion_protection_enabled: Some(true),
        ..Default::default()
    };
    for (second, times, ended) in [
        ("ResourceInUseException", 1, "a later attempt was refused (ResourceInUseException"),
        ("InternalServerError", 2, "no later attempt answered whether it was (InternalServerError"),
    ] {
        backend.inject_fault(lose("UpdateTable")).unwrap();
        backend.inject_fault(fail("UpdateTable", second, times)).unwrap();
        backend.inject_fault(fail("DescribeTable", "AccessDeniedException", 1)).unwrap();
        let call = client.update_table(protect()).await;
        let message = unknown_message(&call);
        assert!(message.contains(ended) && message.contains("AccessDeniedException"), "{message}");
        assert!(backend.pending_faults().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_table_whose_index_is_being_built_is_still_changing() {
    // Its status is ACTIVE again long before a new index of a large table is filled.
    let index = |status: &str, backfilling: bool| {
        json!([{
            "IndexName": "by_g",
            "IndexStatus": status,
            "Backfilling": backfilling,
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }])
    };
    for (indexes, unknown) in
        [(index("CREATING", false), true), (index("ACTIVE", true), true), (index("ACTIVE", false), false)]
    {
        let (status, mut answer) = described("things", "ACTIVE");
        answer["Table"]["GlobalSecondaryIndexes"] = indexes;
        // An attempt that may have been applied, one that is refused, and the lookup.
        let answers =
            vec![refused(500, "InternalServerError"), refused(400, "ResourceInUseException"), (status, answer)];
        let (client, _) = canned_client(answers).await;
        let protect = UpdateTableInput {
            table_name: "things".into(),
            deletion_protection_enabled: Some(true),
            ..Default::default()
        };
        let call = client.update_table(protect).await;
        if unknown {
            assert!(unknown_message(&call).contains("still changing"));
        } else {
            assert_eq!(call.result.unwrap_err().kind(), Some(ErrorKind::ResourceInUse));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_wait_for_a_slot_ends_at_the_earlier_of_timeout_and_total_timeout() {
    for (timeout, total_timeout, reason) in [(1.0, 3.0, "max_connections"), (3.0, 1.0, "total_timeout")] {
        let config = ClientConfig { max_connections: Some(1), timeout, ..with_total_timeout(total_timeout, 1) };
        let client = client_with_table(config).await;
        kinds(&client);
        // Another call holds the slot for longer than either.
        let _held = client.inner.slots.clone().unwrap().acquire_owned().await.unwrap();
        let started = Instant::now();
        let call = client.get_item(get("a")).await;
        assert!(matches!(call.result, Err(Error::Transport { sent: false, .. })), "{:?}", call.result);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert_eq!(gave_up_reasons(&client), [reason]);
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_a_deletion_does_not_end_with_a_table_that_is_there() {
    let client = client_with_table(config()).await;
    let error = client.wait_for_table("items", false, Duration::from_secs(1)).await.unwrap_err();
    assert!(error.to_string().contains("did not be deleted within 1 seconds"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn listing_tags_counts_its_attempts() {
    let client = client_with_table(config()).await;
    let arn = client.describe_table("items").await.result.unwrap().table_arn.unwrap();
    client.memory_backend().unwrap().inject_fault(throttle("ListTagsOfResource", 1)).unwrap();
    let call = client.list_tags_of_resource(&arn).await;
    assert!(call.result.is_ok(), "{:?}", call.result);
    assert_eq!((call.stats.attempts, call.stats.throttles, call.stats.requests), (2, 1, 1));
}

#[tokio::test(start_paused = true)]
async fn partiql_transactions_count_the_capacity_they_write_as_written() {
    let client = client_with_table(config()).await;
    let transaction = |statement: &str| ExecuteTransactionInput {
        transact_statements: vec![ParameterizedStatement { statement: statement.into(), ..Default::default() }],
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    client.execute_transaction(transaction("INSERT INTO items VALUE {'pk': 'a'}")).await.result.unwrap();
    client.execute_transaction(transaction("SELECT * FROM items WHERE pk = 'a'")).await.result.unwrap();
    let snapshot = client.metrics().snapshot();
    let (_, metrics) = snapshot.operations.iter().find(|(name, _)| *name == "ExecuteTransaction").unwrap();
    assert_eq!((metrics.read_capacity_units, metrics.write_capacity_units), (2.0, 2.0));
}

#[test]
fn a_batch_that_stops_says_why() {
    let reasons =
        ["total_timeout", "deadline", "retry_budget", "not_retried", "retry_timeouts", "stopped", "max_rounds"];
    let messages: BTreeSet<String> = reasons.iter().map(|reason| incomplete(7, "writes", 3, reason)).collect();
    assert_eq!(messages.len(), reasons.len(), "each has words of its own: {messages:?}");
    assert!(messages.iter().all(|message| message.starts_with("7 writes ")), "{messages:?}");
}

#[test]
fn a_reported_split_is_kept_and_added_up() {
    let report = |read: f64, write: f64| ConsumedCapacity {
        table_name: "t".into(),
        capacity_units: read + write,
        read_capacity_units: read,
        write_capacity_units: write,
        ..Default::default()
    };
    assert_eq!(split(&[report(2.0, 0.0)], true), (2.0, 0.0), "reads of a write");
    assert_eq!(split(&[report(0.0, 2.0)], false), (0.0, 2.0));
    let mut totals = BTreeMap::new();
    merge_capacity(&mut totals, vec![report(1.0, 2.0), report(3.0, 4.0)]);
    assert_eq!(totals["t"], report(4.0, 6.0));
}

#[tokio::test(start_paused = true)]
async fn a_batch_says_that_it_got_no_slot() {
    // Another call holds the only slot for good. The batch has a deadline, which it tells of
    // itself; that the client is saturated is for the request to say.
    let config = ClientConfig { max_connections: Some(1), timeout: 1.0, ..with_total_timeout(60.0, 1) };
    let client = client_with_table(ClientConfig { batch_max_rounds: 1, ..config }).await;
    kinds(&client);
    let _held = client.inner.slots.clone().unwrap().acquire_owned().await.unwrap();
    let call = client.batch_write(puts("items", "s", 2), ReturnConsumedCapacity::None).await;
    let result = call.result.unwrap();
    assert_eq!((result.unprocessed.len(), call.stats.attempts), (2, 0));
    let reasons = gave_up_reasons(&client);
    assert_eq!(reasons.first().map(String::as_str), Some("max_connections"), "{reasons:?}");
}

#[tokio::test(start_paused = true)]
async fn an_unknown_outcome_says_which_attempt_got_no_answer() {
    let client = client_with_table(config()).await;
    let backend = client.memory_backend().unwrap();
    for _ in 0..3 {
        backend.inject_fault(lose("PutItem")).unwrap();
    }
    let message = unknown_message(&client.put_item(put("a")).await);
    assert!(message.contains("the last attempt may have been applied"), "{message}");

    // Lost, then refused for a reason that says nothing about the first attempt.
    backend.inject_fault(lose("PutItem")).unwrap();
    backend.inject_fault(fail("PutItem", "AccessDeniedException", 1)).unwrap();
    let message = unknown_message(&client.put_item(put("a")).await);
    assert!(message.contains("no later attempt answered whether it was (AccessDeniedException"), "{message}");
}

#[tokio::test(start_paused = true)]
async fn a_batchs_resend_gives_back_what_it_took() {
    let client = client_with_table(ClientConfig {
        batch_max_rounds: 8,
        ..retry(RetryConfig { max_attempts: 1, budget: Some(100), ..config().retry })
    })
    .await;
    let budget = client.retry_budget().unwrap();
    assert!(budget.take(50));
    client.memory_backend().unwrap().inject_fault(fail("BatchWriteItem", "InternalServerError", 1)).unwrap();
    let call = client.batch_write(puts("items", "r", 3), ReturnConsumedCapacity::None).await;
    assert!(call.result.unwrap().unprocessed.is_empty());
    assert_eq!((call.stats.requests, budget.available()), (2, 50));
}

#[tokio::test(start_paused = true)]
async fn partiql_writes_count_as_written_without_a_reported_split() {
    // DynamoDB reports CapacityUnits alone for some answers.
    let consumed = json!([{"TableName": "items", "CapacityUnits": 3.0}]);
    let answer = || (200, json!({"Responses": [{}], "ConsumedCapacity": consumed.clone()}));
    let (client, _canned) = canned_client(vec![answer(), answer(), answer(), answer(), answer()]).await;
    let statements = |text: &str| vec![ParameterizedStatement { statement: text.into(), ..Default::default() }];
    let transaction = |text: &str| ExecuteTransactionInput {
        transact_statements: statements(text),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
        ..Default::default()
    };
    let batch = |text: &str| BatchExecuteStatementInput {
        statements: statements(text),
        return_consumed_capacity: ReturnConsumedCapacity::Total,
    };
    let (insert, select) = ("INSERT INTO items VALUE {'pk': 'a'}", "SELECT * FROM items WHERE pk = 'a'");
    client.batch_execute_statement(batch(insert)).await.result.unwrap();
    client.batch_execute_statement(batch(select)).await.result.unwrap();
    client.execute_transaction(transaction(insert)).await.result.unwrap();
    client.execute_transaction(transaction(&format!("EXISTS({select} AND v = 1)"))).await.result.unwrap();
    client.execute_transaction(transaction(select)).await.result.unwrap();
    let snapshot = client.metrics().snapshot();
    let units = |name: &str| {
        let (_, metrics) = snapshot.operations.iter().find(|(operation, _)| *operation == name).unwrap();
        (metrics.read_capacity_units, metrics.write_capacity_units)
    };
    assert_eq!(units("BatchExecuteStatement"), (3.0, 3.0));
    assert_eq!(units("ExecuteTransaction"), (3.0, 6.0), "an EXISTS alone counts as a write, as a ConditionCheck does");
}
