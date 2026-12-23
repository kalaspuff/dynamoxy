//! Exponential backoff with full jitter ("Exponential Backoff and Jitter", AWS Architecture Blog).

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::config::{RetryConfig, duration};

/// The delay before retry number `retry` (1 for the first retry): a random duration between zero
/// and `min(max_delay, base_delay * 2^(retry - 1))`.
pub fn backoff(config: &RetryConfig, retry: u32) -> Duration {
    jittered(config.base_delay, config.max_delay, retry)
}

/// [`backoff`] after throttling, and between rounds of unprocessed batch items:
/// `throttle_base_delay` and `throttle_max_delay` instead.
pub fn throttle_backoff(config: &RetryConfig, retry: u32) -> Duration {
    jittered(config.throttle_base_delay, config.throttle_max_delay, retry)
}

fn jittered(base_delay: f64, max_delay: f64, retry: u32) -> Duration {
    let exponent = retry.saturating_sub(1).min(30);
    let ceiling = (base_delay * f64::from(1u32 << exponent)).min(max_delay);
    duration(ceiling * fastrand::f64())
}

/// Tokens a retry after throttling takes from the retry budget (the AWS SDKs' value).
pub const THROTTLING_RETRY_COST: u32 = 5;
/// Tokens any other retry takes (timeouts, lost connections, 5xx; the AWS SDKs' value), except one
/// after a conflict, which takes none ([`crate::ServiceError::is_conflict`]).
pub const RETRY_COST: u32 = 14;

/// A client's retry budget: a bucket of tokens that retries take and successes give back, so
/// that a failing dependency does not see every call retried `max_attempts` times (the AWS
/// SDKs' standard retry mode).
#[derive(Debug)]
pub struct RetryBudget {
    capacity: u32,
    tokens: AtomicU32,
}

impl RetryBudget {
    /// A full budget of `capacity` tokens.
    pub fn new(capacity: u32) -> Self {
        Self { capacity, tokens: AtomicU32::new(capacity) }
    }

    /// Takes `cost` tokens; `false` (taking none) when fewer are left.
    pub fn take(&self, cost: u32) -> bool {
        self.tokens.try_update(Ordering::AcqRel, Ordering::Acquire, |tokens| tokens.checked_sub(cost)).is_ok()
    }

    /// Gives `amount` tokens back, up to the capacity.
    pub fn refill(&self, amount: u32) {
        let capacity = self.capacity;
        // The closure always returns Some: the update cannot fail.
        let _ = self.tokens.try_update(Ordering::AcqRel, Ordering::Acquire, |tokens| {
            Some(tokens.saturating_add(amount).min(capacity))
        });
    }

    /// Tokens left.
    pub fn available(&self) -> u32 {
        self.tokens.load(Ordering::Acquire)
    }

    /// Tokens of a full budget.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }
}

/// Tokens a retry took from a budget, given back when dropped before [`Refund::keep`]: a call
/// cancelled (dropped) while it waits to send a retry has not spent them.
#[must_use = "dropping a Refund gives the tokens back at once"]
pub struct Refund<'a> {
    budget: Option<&'a RetryBudget>,
    tokens: u32,
}

impl<'a> Refund<'a> {
    /// Gives `tokens` back to `budget` (if any) when dropped.
    pub fn new(budget: Option<&'a RetryBudget>, tokens: u32) -> Self {
        Self { budget, tokens }
    }

    /// The retry is being sent: it keeps its tokens.
    pub fn keep(mut self) {
        self.budget = None;
    }
}

impl Drop for Refund<'_> {
    fn drop(&mut self) {
        if let Some(budget) = self.budget {
            budget.refill(self.tokens);
        }
    }
}

/// Like [`backoff`], but never zero (for polling loops and unprocessed batch items, where an
/// immediate resend tends to be rejected again).
pub fn backoff_at_least(config: &RetryConfig, retry: u32, minimum: Duration) -> Duration {
    backoff(config, retry).max(minimum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_grow_and_are_capped() {
        let config = RetryConfig { max_attempts: 10, base_delay: 0.1, max_delay: 1.0, ..RetryConfig::default() };
        for retry in 1..=20 {
            let delay = backoff(&config, retry).as_secs_f64();
            let ceiling = (0.1 * 2f64.powi(retry as i32 - 1)).min(1.0);
            assert!(delay <= ceiling + 1e-9, "retry {retry}: {delay} > {ceiling}");
        }
        assert!(backoff_at_least(&config, 1, Duration::from_millis(5)) >= Duration::from_millis(5));
        let zero = RetryConfig { base_delay: 0.0, max_delay: 0.0, ..config };
        assert_eq!(backoff(&zero, 3), Duration::ZERO);
        // Delays past what a Duration holds are capped instead of panicking.
        let huge = RetryConfig { base_delay: 1e300, max_delay: 1e300, ..config };
        for retry in 1..=40 {
            assert!(backoff(&huge, retry) <= crate::config::MAX_DURATION);
        }
        // Throttling has delays of its own.
        let throttled = RetryConfig { throttle_base_delay: 1.0, throttle_max_delay: 20.0, ..config };
        for retry in 1..=10 {
            let ceiling = (2f64.powi(retry as i32 - 1)).min(20.0);
            assert!(throttle_backoff(&throttled, retry).as_secs_f64() <= ceiling + 1e-9);
        }
    }

    #[test]
    fn budgets_are_taken_and_refilled_up_to_their_capacity() {
        let budget = RetryBudget::new(20);
        assert!(budget.take(RETRY_COST));
        assert_eq!(budget.available(), 6);
        assert!(!budget.take(RETRY_COST), "too few left: nothing is taken");
        assert_eq!(budget.available(), 6);
        assert!(budget.take(THROTTLING_RETRY_COST));
        assert_eq!(budget.available(), 1);
        budget.refill(100);
        assert_eq!((budget.available(), budget.capacity()), (20, 20));
    }
}
