//! Client configuration, deserialized from the dictionaries that the Python layer builds
//! (`to_core()`): field names are the Python names, durations are float seconds.

use std::fmt;
use std::time::Duration;

use serde::Deserialize;

use crate::error::{Error, Result};

/// How failed requests are retried.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct RetryConfig {
    /// Attempts per request, including the first (1 disables retries).
    pub max_attempts: u32,
    /// Delay before the first retry, in seconds (doubles each time, with full jitter).
    pub base_delay: f64,
    /// Longest delay between attempts, in seconds.
    pub max_delay: f64,
    /// Retry requests that timed out, lost their connection or got an answer that cannot be read, or
    /// got no credentials because their source was slow or down.
    /// Such a write may already have been applied: writes that would apply twice are not sent again (see [`crate::client`]).
    pub retry_timeouts: bool,
    /// Time limit of a call across all its attempts and backoff, in seconds (`None`: only
    /// `max_attempts` and the attempts' timeouts bound it). No retry starts when its backoff
    /// would end past it, and the last attempt's timeout is capped at the time left. A managed
    /// batch (all its chunks and rounds) is one call.
    pub total_timeout: Option<f64>,
    /// Delay before the first retry after throttling, and before the second round of a managed
    /// batch's unprocessed items, in seconds (doubles each time, with full jitter).
    pub throttle_base_delay: f64,
    /// Longest delay after throttling and between rounds of unprocessed items, in seconds.
    pub throttle_max_delay: f64,
    /// Tokens of the client's retry budget (`None`: no budget). A retry after throttling takes
    /// [`crate::retry::THROTTLING_RETRY_COST`] tokens, one after a conflict
    /// ([`crate::ServiceError::is_conflict`]) or for want of valid credentials none, any other retry [`crate::retry::RETRY_COST`]; a call
    /// that succeeds at once gives one back, one that succeeds after retries the cost of its last
    /// retry that took any. When too few are left, calls stop
    /// retrying.
    pub budget: Option<u32>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay: 0.05,
            max_delay: 5.0,
            retry_timeouts: true,
            total_timeout: None,
            throttle_base_delay: 1.0,
            throttle_max_delay: 20.0,
            budget: Some(500),
        }
    }
}

impl RetryConfig {
    /// [`Self::total_timeout`] as a duration (capped at [`MAX_DURATION`]).
    pub fn total_timeout(&self) -> Option<Duration> {
        self.total_timeout.map(duration)
    }
}

/// Client settings.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ClientConfig {
    /// AWS region (default: the region of the AWS configuration chain).
    pub region: Option<String>,
    /// Endpoint URL (DynamoDB Local, MiniStack, VPC endpoints, ...).
    pub endpoint_url: Option<String>,
    /// Named profile of the AWS configuration files.
    pub profile: Option<String>,
    /// Static access key id (default: the AWS credential chain).
    pub access_key_id: Option<String>,
    /// Static secret access key.
    pub secret_access_key: Option<String>,
    /// Static session token.
    pub session_token: Option<String>,
    /// Time limit for establishing a connection, in seconds.
    pub connect_timeout: f64,
    /// Time limit of one attempt of a request, in seconds.
    pub timeout: f64,
    /// Retry policy.
    pub retry: RetryConfig,
    /// Rounds of `BatchWriteItem`/`BatchGetItem` for unprocessed items before giving up.
    pub batch_max_rounds: u32,
    /// Requests of one batch operation sent in parallel.
    pub batch_concurrency: usize,
    /// Operations slower than this (seconds) emit `request.slow`; 0 disables it.
    pub slow_operation_threshold: f64,
    /// Events buffered for the Python layer before new ones are dropped.
    pub event_capacity: usize,
    /// Requests the client has in flight at once (`None`: no limit). Each attempt takes a slot
    /// before its timer starts (waiting for one for at most `timeout`) and gives it back when it
    /// ends; since an HTTP connection carries one request at a time, this also bounds the
    /// client's connections.
    pub max_connections: Option<usize>,
    /// Seconds an idle HTTP connection stays in the pool before it is closed.
    pub connection_idle_timeout: f64,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            region: None,
            endpoint_url: None,
            profile: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            connect_timeout: 3.1,
            timeout: 10.0,
            retry: RetryConfig::default(),
            batch_max_rounds: 8,
            batch_concurrency: 4,
            slow_operation_threshold: 0.0,
            event_capacity: 10_000,
            max_connections: Some(128),
            connection_idle_timeout: 30.0,
        }
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redact = |value: &Option<String>| value.as_ref().map(|_| "<redacted>");
        f.debug_struct("ClientConfig")
            .field("region", &self.region)
            .field("endpoint_url", &self.endpoint_url)
            .field("profile", &self.profile)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &redact(&self.secret_access_key))
            .field("session_token", &redact(&self.session_token))
            .field("connect_timeout", &self.connect_timeout)
            .field("timeout", &self.timeout)
            .field("retry", &self.retry)
            .field("batch_max_rounds", &self.batch_max_rounds)
            .field("batch_concurrency", &self.batch_concurrency)
            .field("slow_operation_threshold", &self.slow_operation_threshold)
            .field("event_capacity", &self.event_capacity)
            .field("max_connections", &self.max_connections)
            .field("connection_idle_timeout", &self.connection_idle_timeout)
            .finish()
    }
}

/// The longest duration dynamoxy waits for anything (about 31 years): longer ones, such as a
/// `timeout` of `1e20` seconds, mean no limit in practice and are capped, since `Duration` and
/// `Instant` arithmetic panics past their range.
pub const MAX_DURATION: Duration = Duration::from_secs(1_000_000_000);

/// `seconds` as a duration: capped at [`MAX_DURATION`], and zero for negative or NaN values.
pub fn duration(seconds: f64) -> Duration {
    if seconds.is_nan() || seconds <= 0.0 {
        return Duration::ZERO;
    }
    Duration::try_from_secs_f64(seconds).map_or(MAX_DURATION, |duration| duration.min(MAX_DURATION))
}

fn positive(name: &str, value: f64) -> Result<()> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(Error::Config(format!("{name} must be a positive number of seconds, got {value}")))
    }
}

impl ClientConfig {
    /// Checks every field. Messages name the field and what is allowed.
    pub fn validate(&self) -> Result<()> {
        positive("timeout", self.timeout)?;
        positive("connect_timeout", self.connect_timeout)?;
        if self.retry.max_attempts == 0 {
            return Err(Error::Config("retry.max_attempts must be at least 1 (1 disables retries)".into()));
        }
        if !(self.retry.base_delay.is_finite() && self.retry.base_delay >= 0.0) {
            return Err(Error::Config(format!(
                "retry.base_delay must be a non-negative number of seconds, got {}",
                self.retry.base_delay
            )));
        }
        if !(self.retry.max_delay.is_finite() && self.retry.max_delay >= self.retry.base_delay) {
            return Err(Error::Config(format!(
                "retry.max_delay must be a number of seconds >= retry.base_delay, got {}",
                self.retry.max_delay
            )));
        }
        if !(self.retry.throttle_base_delay.is_finite() && self.retry.throttle_base_delay >= 0.0) {
            return Err(Error::Config(format!(
                "retry.throttle_base_delay must be a non-negative number of seconds, got {}",
                self.retry.throttle_base_delay
            )));
        }
        if !(self.retry.throttle_max_delay.is_finite()
            && self.retry.throttle_max_delay >= self.retry.throttle_base_delay)
        {
            return Err(Error::Config(format!(
                "retry.throttle_max_delay must be a number of seconds >= retry.throttle_base_delay, got {}",
                self.retry.throttle_max_delay
            )));
        }
        if let Some(budget) = self.retry.budget
            && budget < crate::retry::RETRY_COST
        {
            return Err(Error::Config(format!(
                "retry.budget must be at least {} (the tokens of one retry after an error other than throttling; None \
                 disables the budget), got {budget}",
                crate::retry::RETRY_COST
            )));
        }
        if let Some(total_timeout) = self.retry.total_timeout {
            positive("retry.total_timeout", total_timeout)?;
        }
        if self.batch_max_rounds == 0 {
            return Err(Error::Config("batch_max_rounds must be at least 1".into()));
        }
        if self.batch_concurrency == 0 {
            return Err(Error::Config("batch_concurrency must be at least 1".into()));
        }
        if !(self.slow_operation_threshold.is_finite() && self.slow_operation_threshold >= 0.0) {
            return Err(Error::Config(format!(
                "slow_operation_threshold must be a non-negative number of seconds, got {}",
                self.slow_operation_threshold
            )));
        }
        if self.max_connections == Some(0) {
            return Err(Error::Config("max_connections must be at least 1 (None removes the limit)".into()));
        }
        positive("connection_idle_timeout", self.connection_idle_timeout)?;
        if self.event_capacity == 0 {
            return Err(Error::Config("event_capacity must be at least 1".into()));
        }
        if self.access_key_id.is_some() != self.secret_access_key.is_some() {
            return Err(Error::Config("access_key_id and secret_access_key must be given together".into()));
        }
        if self.session_token.is_some() && self.access_key_id.is_none() {
            return Err(Error::Config("session_token requires access_key_id and secret_access_key".into()));
        }
        if let Some(endpoint) = &self.endpoint_url
            && endpoint
                .split_once("://")
                .map_or(endpoint.as_str(), |(_, rest)| rest)
                .split('/')
                .next()
                .unwrap_or_default()
                .contains('@')
        {
            // Not the URL: it would show the credentials.
            return Err(Error::Config(
                "endpoint_url must not hold credentials (user:password@): requests are signed with the client's AWS \
                 credentials, and the URL is logged"
                    .into(),
            ));
        }
        if let Some(endpoint) = &self.endpoint_url
            && !(endpoint.starts_with("http://") || endpoint.starts_with("https://"))
        {
            return Err(Error::Config(format!("endpoint_url must start with http:// or https://, got {endpoint:?}")));
        }
        if let Some(endpoint) = &self.endpoint_url
            && let Some(problem) = endpoint_problem(endpoint)
        {
            return Err(Error::Config(format!("endpoint_url {endpoint:?} cannot be used: {problem}")));
        }
        Ok(())
    }

    /// [`Self::timeout`] as a duration (capped at [`MAX_DURATION`]).
    pub fn timeout(&self) -> Duration {
        duration(self.timeout)
    }

    /// [`Self::connection_idle_timeout`] as a duration (capped at [`MAX_DURATION`]).
    pub fn connection_idle_timeout(&self) -> Duration {
        duration(self.connection_idle_timeout)
    }

    /// [`Self::connect_timeout`] as a duration (capped at [`MAX_DURATION`]).
    pub fn connect_timeout(&self) -> Duration {
        duration(self.connect_timeout)
    }
}

/// Why requests cannot be sent to `endpoint`, if they cannot: the SDK takes such a URL and fails
/// each request with it.
pub fn endpoint_problem(endpoint: &str) -> Option<String> {
    let uri: http::Uri = match endpoint.parse() {
        Ok(uri) => uri,
        Err(error) if endpoint.is_ascii() => return Some(error.to_string()),
        Err(error) => return Some(format!("{error} (a host name with other letters than ASCII needs its xn-- form)")),
    };
    if !matches!(uri.scheme_str(), Some("http" | "https")) {
        return Some("it must start with http:// or https://".into());
    }
    let Some(host) = uri.host().filter(|host| !host.is_empty()) else {
        return Some("it names no host".into());
    };
    let port = uri.authority().and_then(|authority| authority.as_str().rsplit_once(host)).map_or("", |(_, port)| port);
    if !port.is_empty() && uri.port_u16().is_none() {
        return Some(format!("{port:?} is no port"));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate_and_bad_values_are_rejected() {
        assert_eq!(ClientConfig::default().validate(), Ok(()));
        let config = ClientConfig { timeout: -1.0, ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("timeout must be a positive"));
        let config = ClientConfig { access_key_id: Some("a".into()), ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("given together"));
        let retry = RetryConfig { total_timeout: Some(0.0), ..RetryConfig::default() };
        let config = ClientConfig { retry, ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("retry.total_timeout must be a positive"));
        let config = ClientConfig { max_connections: Some(0), ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("max_connections must be at least 1"));
        let config = ClientConfig { connection_idle_timeout: 0.0, ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("connection_idle_timeout must be a positive"));
        let invalid =
            |retry: RetryConfig| ClientConfig { retry, ..ClientConfig::default() }.validate().unwrap_err().to_string();
        assert!(
            invalid(RetryConfig { budget: Some(13), ..RetryConfig::default() })
                .contains("retry.budget must be at least 14")
        );
        assert_eq!(
            ClientConfig {
                retry: RetryConfig { budget: Some(14), ..RetryConfig::default() },
                ..ClientConfig::default()
            }
            .validate(),
            Ok(())
        );
        assert!(
            invalid(RetryConfig { throttle_base_delay: -1.0, ..RetryConfig::default() })
                .contains("retry.throttle_base_delay must be a non-negative")
        );
        assert!(
            invalid(RetryConfig { throttle_base_delay: f64::NAN, ..RetryConfig::default() })
                .contains("retry.throttle_base_delay")
        );
        assert!(
            invalid(RetryConfig { throttle_base_delay: 2.0, throttle_max_delay: 1.0, ..RetryConfig::default() })
                .contains("retry.throttle_max_delay must be a number of seconds >= retry.throttle_base_delay")
        );
        let config = ClientConfig { endpoint_url: Some("localhost:4566".into()), ..ClientConfig::default() };
        assert!(config.validate().unwrap_err().to_string().contains("http://"));
        for endpoint in ["https://user:secret@dynamodb.example.com", "user:secret@localhost:4566"] {
            let config = ClientConfig { endpoint_url: Some(endpoint.into()), ..ClientConfig::default() };
            let message = config.validate().unwrap_err().to_string();
            assert!(message.contains("must not hold credentials"), "{message}");
            assert!(!message.contains("secret"), "{message}");
        }
        let config = ClientConfig { endpoint_url: Some("http://localhost:4566/a@b".into()), ..ClientConfig::default() };
        assert_eq!(config.validate(), Ok(()), "an @ in the path is not in the authority");
    }

    #[test]
    fn endpoints_that_no_request_can_reach_are_refused() {
        for (endpoint, problem) in [
            ("http://", "invalid"),
            ("http:///path", "invalid"),
            ("http://:8000", "names no host"),
            ("http://exa mple:80", "invalid uri character"),
            ("http://é.invalid", "xn--"),
            ("http://localhost:port", "is no port"),
            ("http://localhost:99999", "is no port"),
            ("https://localhost:", "is no port"),
        ] {
            let config = ClientConfig { endpoint_url: Some(endpoint.into()), ..ClientConfig::default() };
            let message = config.validate().unwrap_err().to_string();
            assert!(message.contains(problem), "{message}");
        }
        for endpoint in
            ["http://localhost:8000", "https://[::1]:8000/", "http://127.0.0.1", "https://a-b_c.example/x?y"]
        {
            assert_eq!(endpoint_problem(endpoint), None, "{endpoint}");
        }
    }

    #[test]
    fn durations_are_capped() {
        assert_eq!(duration(1.5), Duration::from_millis(1500));
        assert_eq!(duration(0.0), Duration::ZERO);
        assert_eq!(duration(-1.0), Duration::ZERO);
        assert_eq!(duration(f64::NAN), Duration::ZERO);
        for huge in [2e9, 1e19, 1e20, 1e300, f64::INFINITY] {
            assert_eq!(duration(huge), MAX_DURATION, "{huge}");
        }
        let config = ClientConfig { timeout: 1e20, connect_timeout: 1e300, ..ClientConfig::default() };
        assert_eq!(config.validate(), Ok(()));
        assert_eq!((config.timeout(), config.connect_timeout()), (MAX_DURATION, MAX_DURATION));
        assert!(std::time::Instant::now().checked_add(MAX_DURATION).is_some());
    }

    #[test]
    fn secrets_are_not_printed() {
        let config = ClientConfig {
            access_key_id: Some("AKIA".into()),
            secret_access_key: Some("very-secret".into()),
            ..ClientConfig::default()
        };
        let printed = format!("{config:?}");
        assert!(printed.contains("AKIA") && !printed.contains("very-secret"));
    }

    #[test]
    fn a_time_that_is_no_number_is_refused() {
        for bad in [f64::NAN, f64::INFINITY] {
            for retry in [
                RetryConfig { base_delay: bad, max_delay: bad, ..RetryConfig::default() },
                RetryConfig { max_delay: bad, ..RetryConfig::default() },
            ] {
                assert!(ClientConfig { retry, ..ClientConfig::default() }.validate().is_err(), "{bad}");
            }
            let config = ClientConfig { slow_operation_threshold: bad, ..ClientConfig::default() };
            assert!(config.validate().is_err(), "{bad}");
        }
        assert_eq!(
            ClientConfig::default().connection_idle_timeout(),
            Duration::from_secs_f64(ClientConfig::default().connection_idle_timeout)
        );
    }
}
