//! Item sizes, computed with DynamoDB's rules ("Item sizes and formats" in the developer guide).
//!
//! Sizes drive the 400 KB item limit, the 1 MB page limit of Query and Scan, and the consumed
//! capacity the in-memory backend reports.

use super::{AttributeValue, Item};

/// Largest item DynamoDB stores: 400 KB, attribute names included.
pub const MAX_ITEM_SIZE: usize = 400 * 1024;

/// Most data one `BatchGetItem` response returns (16 MB); the keys past it come back unprocessed.
pub const BATCH_GET_RESPONSE_LIMIT: usize = 16 * 1024 * 1024;

/// Most data of a partition that one `BatchGetItem` request reads for each [`BATCH_GET_GROUP`] of its
/// keys (1 MiB, and the item that reaches it); the others come back unprocessed.
pub const BATCH_GET_PARTITION_LIMIT: usize = 1024 * 1024;

/// How many keys of a partition share one [`BATCH_GET_PARTITION_LIMIT`]. Not documented: groups of 16
/// explain every answer measured in eu-north-1 on 2026-12-23 (docs/parity, round 8, bg-*), such as
/// 22 of 30 items of 100 KB (11 of 16 and 11 of 14).
pub const BATCH_GET_GROUP: usize = 16;

/// Size of one value in bytes (without its attribute name).
///
/// Strings and binaries count their bytes; numbers 1 byte per two significant digits of their
/// integer part and of their fraction, plus 1, plus 1 if negative ([`super::Number::size_bytes`]);
/// booleans and nulls 1; lists and maps 3 bytes plus 1 byte and the size of each element (and
/// each key's length for maps); sets the sum of their elements.
pub fn value_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(text) => text.len(),
        AttributeValue::N(number) => number.size_bytes(),
        AttributeValue::B(bytes) => bytes.len(),
        AttributeValue::Bool(_) | AttributeValue::Null => 1,
        AttributeValue::L(values) => 3 + values.iter().map(|value| value_size(value) + 1).sum::<usize>(),
        AttributeValue::M(values) => {
            3 + values.iter().map(|(name, value)| name.len() + value_size(value) + 1).sum::<usize>()
        }
        AttributeValue::Ss(values) => values.iter().map(String::len).sum(),
        AttributeValue::Ns(values) => values.iter().map(super::Number::size_bytes).sum(),
        AttributeValue::Bs(values) => values.iter().map(Vec::len).sum(),
    }
}

/// Size of an item in bytes: attribute name lengths plus value sizes.
pub fn item_size(item: &Item) -> usize {
    item.iter().map(|(name, value)| name.len() + value_size(value)).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::item;

    #[test]
    fn sizes_follow_the_documented_rules() {
        assert_eq!(value_size(&AttributeValue::s("héllo")), 6);
        assert_eq!(value_size(&AttributeValue::n(12345)), 4);
        assert_eq!(value_size(&AttributeValue::Bool(true)), 1);
        assert_eq!(value_size(&AttributeValue::L(vec![AttributeValue::s("ab")])), 6);
        let doc = item([("pk", AttributeValue::s("user#1")), ("age", AttributeValue::n(42))]);
        assert_eq!(item_size(&doc), 2 + 6 + 3 + 2);
    }

    #[test]
    fn numbers_count_their_integer_and_fraction_digits_and_their_sign() {
        // Measured byte-exact against DynamoDB by dynoxide-rs (src/types.rs, number_size).
        let size = |text: &str| value_size(&AttributeValue::N(text.parse().unwrap()));
        for (text, expected) in [
            ("1", 2),
            ("12", 2),
            ("123", 3),
            ("1234", 3),
            ("12345", 4),
            ("123456789", 6),
            ("1234567890123456789", 11),
            ("12345678901234567890123456789012345678", 20),
            ("0042", 2),
            ("100", 2),
            ("1010", 3),
            ("0.0000001", 2),
            ("0", 1),
            ("1E125", 2),
            ("1E-100", 2),
            ("1.5", 3),
            ("1.200", 3),
            ("1.234", 4),
            ("3.14159", 5),
            ("100.5", 4),
            ("0.15", 2),
            ("-42", 3),
            ("-12345", 5),
            ("-1E125", 3),
            ("-0.15", 3),
            ("-0", 1),
        ] {
            assert_eq!(size(text), expected, "{text}");
        }
    }

    #[test]
    fn a_document_counts_3_bytes_and_1_for_each_member() {
        let member = AttributeValue::s("ab");
        assert_eq!(value_size(&AttributeValue::L(vec![])), 3);
        assert_eq!(value_size(&AttributeValue::L(vec![member.clone(), member.clone()])), 3 + 2 * (2 + 1));
        assert_eq!(value_size(&AttributeValue::M(Item::new())), 3);
        let map = item([("a", member.clone()), ("name", member)]);
        assert_eq!(value_size(&AttributeValue::M(map)), 3 + (1 + 2 + 1) + (4 + 2 + 1));
        assert_eq!(value_size(&AttributeValue::Bs(vec![vec![1, 2], vec![3]])), 3);
    }
}
