//! A reference implementation of DynamoDB's numbers, written from the documented rules rather
//! than from `dynamoxy_core::value::number`, on arbitrary-precision integers: the `number` target
//! checks `Number` against it.
//!
//! DynamoDB: numbers have up to 38 significant digits, and a magnitude between 1E-130 and
//! 9.9999999999999999999999999999999999999E+125 (or are zero); leading and trailing zeros are
//! trimmed, and the stored text has no exponent. The text grammar is that of Java's BigDecimal:
//! an optional sign, digits with an optional point (`5.`, `.5`), an optional exponent.

use std::cmp::Ordering;

use num_bigint::{BigInt, BigUint, Sign};

/// Why a number is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Not a number.
    Invalid,
    /// More than 38 significant digits.
    TooPrecise,
    /// Magnitude above 9.99...E+125.
    Overflow,
    /// Magnitude below 1E-130 (not zero).
    Underflow,
}

/// A number: `mantissa × 10^exponent`, the mantissa without trailing zeros (zero is `0 × 10^0`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decimal {
    mantissa: BigInt,
    exponent: BigInt,
}

fn all_digits(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit())
}

impl Decimal {
    fn new(mantissa: BigInt, exponent: BigInt) -> Self {
        let ten = BigInt::from(10);
        let (mut mantissa, mut exponent) = (mantissa, exponent);
        if mantissa == BigInt::ZERO {
            return Self { mantissa, exponent: BigInt::ZERO };
        }
        while (&mantissa % &ten) == BigInt::ZERO {
            mantissa /= &ten;
            exponent += 1;
        }
        Self { mantissa, exponent }
    }

    /// Parses the BigDecimal grammar; `None` for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        let (negative, body) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        let (significand, exponent) = match body.find(['e', 'E']) {
            Some(at) => (&body[..at], Some(&body[at + 1..])),
            None => (body, None),
        };
        let (integer, fraction) = significand.split_once('.').unwrap_or((significand, ""));
        if integer.is_empty() && fraction.is_empty() || !all_digits(integer) || !all_digits(fraction) {
            return None;
        }
        let exponent = match exponent {
            None => BigInt::ZERO,
            Some(text) => {
                let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
                if digits.is_empty() || !all_digits(digits) {
                    return None;
                }
                let magnitude: BigInt = digits.parse().ok()?;
                if text.starts_with('-') { -magnitude } else { magnitude }
            }
        };
        let digits = format!("{integer}{fraction}");
        let magnitude = BigUint::parse_bytes(digits.as_bytes(), 10)?;
        let sign = if negative { Sign::Minus } else { Sign::Plus };
        Some(Self::new(BigInt::from_biguint(sign, magnitude), exponent - BigInt::from(fraction.len())))
    }

    /// Whether the number is zero.
    pub fn is_zero(&self) -> bool {
        self.mantissa == BigInt::ZERO
    }

    /// Significant digits (1 for zero).
    pub fn significant_digits(&self) -> usize {
        self.mantissa.magnitude().to_string().len()
    }

    /// The refusals that apply to this value (DynamoDB documents no order among them).
    pub fn refusals(&self) -> Vec<Refusal> {
        if self.is_zero() {
            return Vec::new();
        }
        let mut found = Vec::new();
        if self.significant_digits() > 38 {
            found.push(Refusal::TooPrecise);
        }
        let adjusted = &self.exponent + BigInt::from(self.significant_digits()) - 1;
        if adjusted > BigInt::from(125) {
            found.push(Refusal::Overflow);
        }
        if adjusted < BigInt::from(-130) {
            found.push(Refusal::Underflow);
        }
        found
    }

    /// Plain notation without an exponent: what DynamoDB returns.
    pub fn canonical(&self) -> String {
        if self.is_zero() {
            return "0".to_owned();
        }
        let digits = self.mantissa.magnitude().to_string();
        let sign = if self.mantissa.sign() == Sign::Minus { "-" } else { "" };
        let exponent: i64 = (&self.exponent).try_into().expect("canonical() of a number within the limits");
        if exponent >= 0 {
            return format!("{sign}{digits}{}", "0".repeat(exponent as usize));
        }
        let point = digits.len() as i64 + exponent;
        if point <= 0 {
            format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
        } else {
            format!("{sign}{}.{}", &digits[..point as usize], &digits[point as usize..])
        }
    }

    fn aligned(&self, other: &Self) -> (BigInt, BigInt, BigInt) {
        let exponent = (&self.exponent).min(&other.exponent).clone();
        let scale = |value: &Self| {
            let shift: u32 = (&value.exponent - &exponent).try_into().expect("numbers within the limits");
            &value.mantissa * BigInt::from(10).pow(shift)
        };
        (scale(self), scale(other), exponent)
    }

    /// The exact sum.
    pub fn add(&self, other: &Self) -> Self {
        let (left, right, exponent) = self.aligned(other);
        Self::new(left + right, exponent)
    }

    /// The exact difference.
    pub fn sub(&self, other: &Self) -> Self {
        let (left, right, exponent) = self.aligned(other);
        Self::new(left - right, exponent)
    }

    /// Numeric order.
    pub fn cmp_value(&self, other: &Self) -> Ordering {
        let (left, right, _) = self.aligned(other);
        left.cmp(&right)
    }
}
