//! `Number`: parsing, canonical text, ordering, addition and subtraction, and item sizes, against
//! the reference in `src/reference.rs`.
//!
//! Input: two number texts separated by a newline (`1.50\n-2e3`); without one, the second is `1`.
#![no_main]

use std::cmp::Ordering;

use dynamoxy_core::value::{AttributeValue, Item, Number, NumberError, item_size, value_size};
use dynamoxy_fuzz::reference::{Decimal, Refusal};
use libfuzzer_sys::fuzz_target;

fn refusal(error: &NumberError) -> Refusal {
    match error {
        NumberError::Invalid(_) => Refusal::Invalid,
        NumberError::TooPrecise => Refusal::TooPrecise,
        NumberError::Overflow => Refusal::Overflow,
        NumberError::Underflow => Refusal::Underflow,
    }
}

/// `Number::parse(text)` against the reference; the number when both take it.
fn parsed(text: &str) -> Option<(Number, Decimal)> {
    let actual = Number::parse(text);
    let Some(expected) = Decimal::parse(text) else {
        assert!(matches!(actual, Err(NumberError::Invalid(_))), "{text:?}: {actual:?}, but it is not a number");
        return None;
    };
    let refusals = expected.refusals();
    match actual {
        Err(error) => {
            assert!(refusals.contains(&refusal(&error)), "{text:?} refused with {error:?}, expected {refusals:?}");
            assert!(!error.to_string().is_empty());
            None
        }
        Ok(number) => {
            assert!(refusals.is_empty(), "{text:?} taken as {number:?}, expected {refusals:?}");
            assert_eq!(number.as_str(), expected.canonical(), "canonical text of {text:?}");
            assert_eq!(Number::parse(number.as_str()).as_ref(), Ok(&number), "{number:?} parses as itself");
            assert_eq!(number.significant_digits(), expected.significant_digits(), "digits of {text:?}");
            assert_eq!(number.is_zero(), expected.is_zero());
            let size = size_of(&expected.canonical());
            assert_eq!(value_size(&AttributeValue::N(number.clone())), size, "size of {text:?}");
            let item = Item::from([("n".to_owned(), AttributeValue::N(number.clone()))]);
            assert_eq!(item_size(&item), 1 + size);
            Some((number, expected))
        }
    }
}

/// The bytes DynamoDB counts for a number, from its canonical text: 1, plus a byte per two
/// significant digits before the decimal point and per two after it, plus 1 if negative; zero 1
/// (measured byte-exact by dynoxide-rs, src/types.rs, number_size).
fn size_of(canonical: &str) -> usize {
    let negative = canonical.starts_with('-');
    let magnitude = canonical.trim_start_matches('-');
    let (integer, fraction) = magnitude.split_once('.').unwrap_or((magnitude, ""));
    let integer = integer.trim_start_matches('0');
    let (integer, fraction) = if fraction.is_empty() {
        (integer.trim_end_matches('0').len(), 0)
    } else if integer.is_empty() {
        (0, fraction.trim_start_matches('0').len())
    } else {
        (integer.len(), fraction.len())
    };
    if integer + fraction == 0 {
        return 1;
    }
    integer.div_ceil(2) + fraction.div_ceil(2) + 1 + usize::from(negative)
}

/// The result of an operation against the reference's.
fn check_result(what: &str, actual: Result<Number, NumberError>, expected: Decimal) {
    let refusals = expected.refusals();
    match actual {
        Ok(number) => {
            assert!(refusals.is_empty(), "{what} = {number:?}, expected {refusals:?}");
            assert_eq!(number.as_str(), expected.canonical(), "{what}");
        }
        Err(error) => {
            assert!(refusals.contains(&refusal(&error)), "{what} refused with {error:?}, expected {refusals:?}")
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else { return };
    let (left, right) = text.split_once('\n').unwrap_or((text, "1"));
    let (Some((a, ref_a)), Some((b, ref_b))) = (parsed(left), parsed(right)) else { return };
    assert_eq!(a.cmp(&b), ref_a.cmp_value(&ref_b), "{a:?} <=> {b:?}");
    assert_eq!(a == b, ref_a.cmp_value(&ref_b) == Ordering::Equal);
    check_result(&format!("{a:?} + {b:?}"), a.checked_add(&b), ref_a.add(&ref_b));
    check_result(&format!("{a:?} - {b:?}"), a.checked_sub(&b), ref_a.sub(&ref_b));
});
