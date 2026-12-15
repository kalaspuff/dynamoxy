//! PartiQL: statements and parameters through the in-memory backend's `ExecuteStatement`,
//! `BatchExecuteStatement` and `ExecuteTransaction`, on seeded tables.
//!
//! Input: one line per part, its first character saying which:
//!
//! ```text
//! S SELECT * FROM items WHERE pk = ?     a statement
//! ? S user#1                             a parameter of the statement before (src/lib.rs: parse_value)
//! M e                                    how to run them: e (each with ExecuteStatement, default),
//!                                        b (one BatchExecuteStatement) or t (one ExecuteTransaction)
//! L 2                                    Limit of ExecuteStatement (and follow NextToken)
//! ```
//!
//! Tables: `items` (pk S, sk N; local index `by_rank` on rank N, global index `by_status` on
//! status S and sk) and `docs` (pk S), with a few items.
//!
//! Properties: no panic, no stack overflow (2 MiB of stack), errors are DynamoDB's with a
//! message (never internal), and the global index holds exactly the items that have its keys.
#![no_main]

use std::collections::{BTreeMap, BTreeSet};

use dynamoxy_core::backend::Backend;
use dynamoxy_core::backend::memory::MemoryBackend;
use dynamoxy_core::error::ErrorKind;
use dynamoxy_core::types::*;
use dynamoxy_core::value::{AttributeValue, Item};
use dynamoxy_fuzz::{assert_refusal, on_runtime_stack, parse_value, ready, sample_item};
use libfuzzer_sys::fuzz_target;

/// What PartiQL statements may fail with besides validation.
const ALLOWED: &[ErrorKind] = &[
    ErrorKind::ConditionalCheckFailed,
    ErrorKind::DuplicateItem,
    ErrorKind::TransactionCanceled,
    ErrorKind::ResourceNotFound,
    ErrorKind::IdempotentParameterMismatch,
];

fn definition(name: &str, attribute_type: ScalarType) -> AttributeDefinition {
    AttributeDefinition { name: name.into(), attribute_type }
}

fn keys(partition: &str, sort: Option<&str>) -> KeySchema {
    KeySchema { partition_key: partition.into(), sort_key: sort.map(str::to_owned) }
}

fn table(name: &str, definitions: Vec<AttributeDefinition>, key_schema: KeySchema) -> CreateTableInput {
    CreateTableInput {
        table_name: name.into(),
        attribute_definitions: definitions,
        key_schema,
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
    }
}

fn seeded() -> MemoryBackend {
    let backend = MemoryBackend::default();
    let mut items = table(
        "items",
        vec![
            definition("pk", ScalarType::S),
            definition("sk", ScalarType::N),
            definition("status", ScalarType::S),
            definition("rank", ScalarType::N),
        ],
        keys("pk", Some("sk")),
    );
    items.local_secondary_indexes = vec![LocalSecondaryIndex {
        index_name: "by_rank".into(),
        key_schema: keys("pk", Some("rank")),
        projection: Projection { projection_type: ProjectionType::KeysOnly, non_key_attributes: vec![] },
    }];
    items.global_secondary_indexes = vec![GlobalSecondaryIndex {
        index_name: "by_status".into(),
        key_schema: keys("status", Some("sk")),
        projection: Projection { projection_type: ProjectionType::All, non_key_attributes: vec![] },
        provisioned_throughput: None,
        on_demand_throughput: None,
    }];
    backend.create_table_active(items, None).expect("the items table");
    backend
        .create_table_active(table("docs", vec![definition("pk", ScalarType::S)], keys("pk", None)), None)
        .expect("the docs table");
    let sample = sample_item();
    let put = |table: &str, item: Item| {
        let input = PutItemInput { table_name: table.into(), item, ..PutItemInput::default() };
        ready(backend.put_item(input)).expect("a seed item");
    };
    for (pk, sk) in [("user#1", 1), ("user#1", 2), ("user#2", 1)] {
        let mut item = sample.clone();
        item.insert("pk".into(), AttributeValue::s(pk));
        item.insert("sk".into(), AttributeValue::n(sk));
        if sk == 2 {
            item.remove("status");
        }
        put("items", item);
    }
    put("docs", BTreeMap::from([("pk".to_owned(), AttributeValue::s("doc#1"))]));
    backend
}

struct Input {
    statements: Vec<ParameterizedStatement>,
    mode: char,
    limit: Option<u32>,
}

fn parse_input(text: &str) -> Input {
    let mut input = Input { statements: Vec::new(), mode: 'e', limit: None };
    for line in text.lines() {
        let Some(tag) = line.chars().next() else { continue };
        let rest = line[tag.len_utf8()..].strip_prefix(' ').unwrap_or(&line[tag.len_utf8()..]);
        match tag {
            'S' => input.statements.push(ParameterizedStatement { statement: rest.to_owned(), ..Default::default() }),
            '?' => {
                if let (Some(statement), Some(value)) = (input.statements.last_mut(), parse_value(rest)) {
                    statement.parameters.push(value);
                }
            }
            'M' => input.mode = rest.chars().next().unwrap_or('e'),
            'L' => input.limit = rest.parse().ok(),
            _ => {}
        }
    }
    input
}

fn scan(backend: &MemoryBackend, index: Option<&str>) -> BTreeSet<String> {
    let input = ScanInput { table_name: "items".into(), index_name: index.map(str::to_owned), ..ScanInput::default() };
    let output = ready(backend.scan(input)).expect("a scan");
    output
        .items
        .iter()
        .filter(|item| index.is_some() || matches!(item.get("status"), Some(AttributeValue::S(_))))
        .map(|item| format!("{:?}/{:?}", item.get("pk"), item.get("sk")))
        .collect()
}

fn check(input: Input) {
    let backend = seeded();
    match input.mode {
        'b' => {
            let request = BatchExecuteStatementInput { statements: input.statements, ..Default::default() };
            match ready(backend.batch_execute_statement(request)) {
                Ok(output) => {
                    for response in output.responses {
                        if let Some(error) = response.error {
                            assert!(!error.code.is_empty(), "a statement error without a code");
                        }
                    }
                }
                Err(error) => assert_refusal(&error, ALLOWED),
            }
        }
        't' => {
            let request = ExecuteTransactionInput { transact_statements: input.statements, ..Default::default() };
            if let Err(error) = ready(backend.execute_transaction(request)) {
                assert_refusal(&error, ALLOWED);
            }
        }
        _ => {
            for statement in input.statements {
                let mut request = ExecuteStatementInput {
                    statement: statement.statement,
                    parameters: statement.parameters,
                    limit: input.limit,
                    ..Default::default()
                };
                // Follow a few pages: a token must lead on, never fail.
                for page in 0..4 {
                    match ready(backend.execute_statement(request.clone())) {
                        Ok(output) => match output.next_token {
                            Some(token) => request.next_token = Some(token),
                            None => break,
                        },
                        Err(error) => {
                            assert!(page == 0, "page {page} failed: {error}");
                            assert_refusal(&error, ALLOWED);
                            break;
                        }
                    }
                }
            }
        }
    }
    // Writes keep the global index: it holds exactly the items with a string status.
    assert_eq!(scan(&backend, Some("by_status")), scan(&backend, None), "the global index differs from the table");
}

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else { return };
    let input = parse_input(text);
    on_runtime_stack(move || check(input));
});
