//! Helpers of the fuzz targets: the text formats of their inputs, the properties every target
//! checks, and the reference implementation the `number` target compares `Number` with.
//!
//! The inputs are text, so that a seed is readable and can be written by hand (`fuzz/seeds/`),
//! and a crash file shows what failed. Each target documents its format.

pub mod reference;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use dynamoxy_core::error::{Error, ErrorKind};
use dynamoxy_core::value::{AttributeValue, Item, Number};

/// The stack of the runtime's threads (Tokio's 2 MiB): every input runs on a thread this size,
/// where a deep recursion overflows as it would in an application.
pub const STACK_SIZE: usize = 2 * 1024 * 1024;

/// Runs `check` on a thread with [`STACK_SIZE`] of stack, re-raising its panic.
pub fn on_runtime_stack(check: impl FnOnce() + Send + 'static) {
    let thread = std::thread::Builder::new().stack_size(STACK_SIZE).spawn(check).expect("a thread starts");
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}

/// Polls a future of the in-memory backend to its end: without injected faults its operations
/// never wait, so the first poll finishes them.
pub fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("an operation of the in-memory backend waited"),
    }
}

/// Checks that `error` is how dynamoxy refuses a request: a validation error, or an error of
/// DynamoDB's that `allowed` lists, with a message that says what is wrong. An internal error,
/// a transport error or an empty message is a finding.
pub fn assert_refusal(error: &Error, allowed: &[ErrorKind]) {
    let message = error.to_string();
    assert!(!message.trim().is_empty(), "a refusal without a message: {error:?}");
    match error {
        Error::Validation(_) => {}
        Error::Service(service) => assert!(
            service.kind == ErrorKind::Validation || allowed.contains(&service.kind),
            "unexpected error {:?}: {message}",
            service.kind
        ),
        other => panic!("unexpected error: {other:?}"),
    }
}

/// Parses one value of the inputs' value language:
///
/// `S text`, `N 1.5`, `B bytes`, `BOOL true`, `NULL`, `SS a,b`, `NS 1,2`, `BS a,b`,
/// `L value|value` and `M name=value;name=value` (one level of nesting by separators).
/// `None` for a value that does not parse (an invalid number, an unknown type).
pub fn parse_value(text: &str) -> Option<AttributeValue> {
    let (kind, rest) = text.split_once(' ').unwrap_or((text, ""));
    Some(match kind {
        "S" => AttributeValue::S(rest.to_owned()),
        "N" => AttributeValue::N(Number::parse(rest).ok()?),
        "B" => AttributeValue::B(rest.as_bytes().to_vec()),
        "BOOL" => AttributeValue::Bool(rest == "true"),
        "NULL" => AttributeValue::Null,
        "SS" => AttributeValue::Ss(rest.split(',').map(str::to_owned).collect()),
        "NS" => AttributeValue::Ns(rest.split(',').map(Number::parse).collect::<Result<_, _>>().ok()?),
        "BS" => AttributeValue::Bs(rest.split(',').map(|part| part.as_bytes().to_vec()).collect()),
        "L" if rest.is_empty() => AttributeValue::L(Vec::new()),
        "L" => AttributeValue::L(rest.split('|').map(parse_value).collect::<Option<_>>()?),
        "M" if rest.is_empty() => AttributeValue::M(Item::new()),
        "M" => AttributeValue::M(
            rest.split(';')
                .map(|pair| {
                    let (name, value) = pair.split_once('=')?;
                    Some((name.to_owned(), parse_value(value)?))
                })
                .collect::<Option<_>>()?,
        ),
        _ => return None,
    })
}

/// Values the targets give placeholders an input uses without defining them.
pub fn sample_value(placeholder: &str) -> AttributeValue {
    let samples = [
        AttributeValue::s("user#1"),
        AttributeValue::n(5),
        AttributeValue::s("a"),
        AttributeValue::n_str("-1.5"),
        AttributeValue::Ss(vec!["a".into(), "b".into()]),
        AttributeValue::Ns(vec![Number::from(1), Number::from(2)]),
        AttributeValue::L(vec![AttributeValue::n(1), AttributeValue::s("x")]),
        AttributeValue::M(BTreeMap::from([("a".to_owned(), AttributeValue::n(1))])),
        AttributeValue::b(b"\x00\x01".to_vec()),
        AttributeValue::Bool(true),
        AttributeValue::Null,
        AttributeValue::s(""),
    ];
    let hash = placeholder.bytes().fold(0usize, |hash, byte| hash.wrapping_mul(31).wrapping_add(byte.into()));
    samples[hash % samples.len()].clone()
}

/// The placeholders `sigil` starts in `text` (`#name`, `:value`).
pub fn placeholders(text: &str, sigil: char) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(sigil) {
        let after = &rest[start + 1..];
        let length = after.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(after.len());
        if length > 0 {
            found.push(format!("{sigil}{}", &after[..length]));
        }
        rest = &after[length..];
    }
    found
}

/// The item the targets evaluate expressions against: every type, nested documents, and names
/// that need placeholders.
pub fn sample_item() -> Item {
    let s = AttributeValue::s;
    let n = AttributeValue::n;
    let map = |pairs: Vec<(&str, AttributeValue)>| {
        AttributeValue::M(pairs.into_iter().map(|(name, value)| (name.to_owned(), value)).collect())
    };
    BTreeMap::from([
        ("pk".to_owned(), s("user#1")),
        ("sk".to_owned(), n(5)),
        ("status".to_owned(), s("active")),
        ("rank".to_owned(), n(3)),
        ("name".to_owned(), s("Ada")),
        ("count".to_owned(), AttributeValue::n_str("1.5")),
        ("tags".to_owned(), AttributeValue::Ss(vec!["a".into(), "b".into()])),
        ("scores".to_owned(), AttributeValue::Ns(vec![Number::from(1), Number::from(-2)])),
        ("blobs".to_owned(), AttributeValue::Bs(vec![b"x".to_vec()])),
        ("bin".to_owned(), AttributeValue::b(b"\x00\xff".to_vec())),
        ("flag".to_owned(), AttributeValue::Bool(false)),
        ("nothing".to_owned(), AttributeValue::Null),
        ("a.b".to_owned(), s("dotted")),
        (
            "list".to_owned(),
            AttributeValue::L(vec![
                n(1),
                s("x"),
                map(vec![("b", AttributeValue::Bool(true))]),
                AttributeValue::L(vec![]),
            ]),
        ),
        // Sets in a list: emptying one removes the element, and ADD past the end appends one.
        (
            "sets".to_owned(),
            AttributeValue::L(vec![
                AttributeValue::Ss(vec!["a".into()]),
                AttributeValue::Ss(vec!["a".into(), "b".into()]),
            ]),
        ),
        (
            "doc".to_owned(),
            map(vec![
                ("a", AttributeValue::L(vec![n(1), map(vec![("c", s("deep"))])])),
                ("m", map(vec![])),
                ("n", n(10)),
            ]),
        ),
    ])
}
