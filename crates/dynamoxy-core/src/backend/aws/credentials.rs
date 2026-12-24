//! The client's credentials: which ones a request is signed with, and when they are loaded again.
//!
//! [`Cache`] stands in for the SDK's identity cache, for credentials of the chain only (static ones
//! stay with the SDK's). The SDK's loads new credentials in the calls themselves, seconds before the
//! old ones expire: a source that is slow or down then holds up or fails every call, although the
//! credentials in hand are valid. It also keeps credentials that DynamoDB refused until they expire
//! (`ResolveCachedIdentity::invalidate` exists in aws-smithy-runtime-api 1.23; nothing calls it).
//! Here (ADR 0063):
//!
//! * Credentials are loaded again well before they expire ([`refresh_at`]), by a task that no call
//!   waits for. There is no timer: a call that finds the time has come starts the load, so an idle
//!   client asks nobody.
//! * When that fails, calls go on with what they have, and one of them tries again later
//!   ([`State::rest`]). They wait for a load, and fail with it, only without valid credentials.
//! * All calls share one load. It belongs to none of them: one that is cancelled or times out leaves
//!   it running for the others.
//! * Credentials that DynamoDB refuses are loaded again, at once the first time; when it refuses what
//!   came too, after a rest that grows from [`REFUSED_REST`] to [`MAX_REST`].

use std::fmt;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_credential_types::credential_feature::AwsCredentialFeature;
use aws_sdk_dynamodb::config::{ConfigBag, RuntimeComponents};
use aws_smithy_runtime_api::client::identity::{
    Identity, IdentityFuture, ResolveCachedIdentity, SharedIdentityResolver,
};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::credential_source::Exchange;
use crate::backend::Attempt;

/// The longest that credentials are loaded ahead of their expiry.
const LEAD: Duration = Duration::from_secs(15 * 60);
/// When one load ends that got no answer. The SDK's sources make up to three attempts within it;
/// for a `credential_process` it is the only limit.
const LOAD_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest rest between failed loads while the credentials in hand are valid.
const MAX_REST: Duration = Duration::from_secs(60);
/// The longest rest between failed loads that calls are waiting for.
const MAX_REST_WITHOUT: Duration = Duration::from_secs(2);
/// How long credentials that a source hands out after their expiry are used before it is asked again.
const EXPIRED_REST: Duration = Duration::from_secs(10);
/// The rest between the first and second load for a refusal by DynamoDB: it doubles with each up to
/// [`MAX_REST`]. Also when the source hands out others each time, as STS does: DynamoDB may refuse
/// them all (those of a region that the account has not enabled).
const REFUSED_REST: Duration = Duration::from_secs(10);
/// Without a load for a refusal for this long, the next one is the first again.
const REFUSED_CALM: Duration = Duration::from_secs(2 * 60);

/// Why credentials could not be loaded. The message is dynamoxy's own: what a source answered or
/// printed may hold secrets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadFailure {
    /// What happened, and what to do about it.
    pub message: String,
    /// Whether a later load may succeed with nothing changed.
    pub transient: bool,
}

impl fmt::Display for LoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LoadFailure {}

/// Where credentials come from.
#[async_trait]
pub trait Source: fmt::Debug + Send + Sync {
    /// Loads them, telling `exchange` of each request. `worked`: they were loaded before, so the
    /// configuration is right.
    async fn load(&self, exchange: &Exchange, worked: bool) -> Result<Credentials, LoadFailure>;
}

/// When credentials that are valid for `left` are to be loaded again, from now: [`LEAD`] before they
/// expire or halfway, whichever is later. Up to a fifth of the lead less, so that processes that
/// started together do not ask together.
fn refresh_at(left: Duration, jitter: f64) -> Duration {
    left.saturating_sub(LEAD.min(left / 2).mul_f64(1.0 - 0.2 * jitter)).max(Duration::from_millis(500))
}

/// The rest after the `failures`th failed load in a row: `first`, doubling.
fn backoff(first: Duration, failures: u32) -> Duration {
    first.saturating_mul(1 << failures.saturating_sub(1).min(16))
}

/// Credentials in hand.
struct Held {
    identity: Identity,
    /// Counts the credentials of a client: a refusal tells which ones it is about.
    number: u64,
    key: (String, Option<String>),
    /// Until when they are used without waiting for others (`None`: they do not expire).
    until: Option<SystemTime>,
    /// From when on others are loaded.
    refresh: Option<SystemTime>,
    /// They stay in use after their expiry while the source does not answer: the instance metadata
    /// service extends credentials that it cannot renew ("static stability" of the AWS SDKs).
    outlast: bool,
    /// DynamoDB refused them, and they were not loaded again yet.
    refused: bool,
}

impl fmt::Debug for Held {
    // Not the key, which holds the session token.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Held").field("number", &self.number).field("until", &self.until).finish_non_exhaustive()
    }
}

/// One load, which any number of calls wait for.
#[derive(Debug)]
struct Load {
    outcome: watch::Sender<Option<Result<(), LoadFailure>>>,
    started: SystemTime,
    exchange: Exchange,
    task: OnceLock<AbortHandle>,
}

#[derive(Debug, Default)]
struct State {
    held: Option<Held>,
    load: Option<Arc<Load>>,
    /// Failed loads since the last one that succeeded, and when the last load ended.
    failures: u32,
    /// Why the last one failed.
    failure: Option<String>,
    ended: Option<Instant>,
    /// Loads in a row because DynamoDB refused the credentials, and when the last one was asked for.
    reloads: u32,
    reloaded: Option<Instant>,
    /// Credentials seen so far.
    numbers: u64,
}

/// What a call needs before it can sign its request.
enum Need {
    Nothing,
    /// Others are due, but nobody has to wait for them.
    Refresh,
    /// There are none that can be used.
    Credentials,
}

impl State {
    fn need(&self, now: SystemTime) -> Need {
        let Some(held) = &self.held else { return Need::Credentials };
        if held.refused || (held.until.is_some_and(|until| now >= until) && !(held.outlast && self.failures > 0)) {
            Need::Credentials
        } else if held.refresh.is_some_and(|refresh| now >= refresh) && self.rest(now, false).is_zero() {
            Need::Refresh
        } else {
            Need::Nothing
        }
    }

    /// How long no load may start yet. After failures, a source gets time to recover, but is asked
    /// several times before the credentials in hand expire, and soon when calls wait (`waited`).
    fn rest(&self, now: SystemTime, waited: bool) -> Duration {
        let (Some(ended), 1..) = (self.ended, self.failures) else { return Duration::ZERO };
        let rest = if waited {
            backoff(Duration::from_millis(100), self.failures).min(MAX_REST_WITHOUT)
        } else {
            let until = self.held.as_ref().and_then(|held| held.until);
            let left = until.and_then(|until| until.duration_since(now).ok()).filter(|left| !left.is_zero());
            backoff(Duration::from_secs(1), self.failures).min(left.map_or(MAX_REST, |left| MAX_REST.min(left / 4)))
        };
        rest.saturating_sub(ended.elapsed())
    }

    /// Takes the credentials of a load that succeeded.
    fn hold(&mut self, credentials: Credentials, now: SystemTime) {
        let key = (credentials.access_key_id().to_owned(), credentials.session_token().map(str::to_owned));
        let same = self.held.as_ref().is_some_and(|held| held.key == key);
        let (until, refresh) = match credentials.expiry() {
            None => (None, None),
            Some(expiry) => match expiry.duration_since(now) {
                Ok(left) if !left.is_zero() => (Some(expiry), Some(now + refresh_at(left, fastrand::f64()))),
                // Expired by this host's clock, which may be ahead: DynamoDB decides.
                _ => (None, Some(now + EXPIRED_REST)),
            },
        };
        let features = credentials.get_property::<Vec<AwsCredentialFeature>>();
        let outlast = features.is_some_and(|features| features.contains(&AwsCredentialFeature::CredentialsImds));
        if !same {
            self.numbers += 1;
        }
        self.held = Some(Held {
            identity: credentials.into(),
            number: self.numbers,
            key,
            until,
            refresh,
            outlast,
            refused: false,
        });
    }
}

#[derive(Debug)]
struct Shared {
    source: Arc<dyn Source>,
    /// The host's clock, or a test's.
    now: fn() -> SystemTime,
    state: Mutex<State>,
    /// The process that the client belongs to.
    pid: u32,
}

impl Drop for Shared {
    // The client is gone: nobody needs what is still loading. Not in a child of fork(), where the
    // runtime of the task has no threads, and may be locked by one of them for good.
    fn drop(&mut self) {
        if self.pid != std::process::id() {
            return;
        }
        if let Some(task) = self.state.get_mut().load.as_ref().and_then(|load| load.task.get()) {
            task.abort();
        }
    }
}

/// Ends its load however its task ends: with an outcome, by a panic of a provider, or dropped with
/// the runtime.
struct Running {
    shared: Weak<Shared>,
    load: Arc<Load>,
    outcome: Option<Result<Credentials, LoadFailure>>,
}

impl Running {
    fn end(mut self, outcome: Result<Credentials, LoadFailure>) {
        self.outcome = Some(outcome);
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let interrupted = || LoadFailure { message: "loading them was interrupted".into(), transient: true };
        let mut outcome = self.outcome.take().unwrap_or_else(|| Err(interrupted()));
        let mut credentials = outcome.as_ref().ok().cloned();
        let failure = outcome.as_ref().err().map(|failure| failure.message.clone());
        if let Some(shared) = self.shared.upgrade() {
            let mut state = shared.state.lock();
            // Not a load that was given up for another.
            if state.load.as_ref().is_some_and(|load| Arc::ptr_eq(load, &self.load)) {
                state.load = None;
                state.ended = Some(Instant::now());
                state.failure = failure;
                if let Some(credentials) = credentials.take() {
                    state.failures = 0;
                    state.hold(credentials, (shared.now)());
                } else {
                    state.failures = state.failures.saturating_add(1);
                    if let Some(held) = &mut state.held {
                        held.refused = false;
                    }
                }
            } else {
                outcome = Err(interrupted());
            }
        }
        self.load.outcome.send_replace(Some(outcome.map(drop)));
    }
}

/// The credentials of a client's requests. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Cache(Arc<Shared>);

impl Cache {
    /// Credentials of `source`.
    pub fn new(source: impl Source + 'static) -> Self {
        Self::with_clock(source, SystemTime::now)
    }

    fn with_clock(source: impl Source + 'static, now: fn() -> SystemTime) -> Self {
        Self(Arc::new(Shared { source: Arc::new(source), now, state: Mutex::default(), pid: std::process::id() }))
    }

    /// DynamoDB refused the credentials numbered `number`. Whether to send the request again: the
    /// next attempt gets others, or waits until these were loaded again. Not while that rests,
    /// since the last load for a refusal did not help.
    pub fn refused(&self, number: u64) -> bool {
        let mut state = self.0.state.lock();
        let State { held, reloads, reloaded, .. } = &mut *state;
        let Some(held) = held else { return true };
        if held.number != number || held.refused {
            return true;
        }
        let since = reloaded.map_or(REFUSED_CALM, |reloaded| reloaded.elapsed());
        if since >= REFUSED_CALM {
            *reloads = 0;
        } else if since < backoff(REFUSED_REST, *reloads).min(MAX_REST) {
            return false;
        }
        held.refused = true;
        *reloads += 1;
        *reloaded = Some(Instant::now());
        true
    }

    /// Starts a load (`load`, which the state has already) after `rest`.
    fn start(&self, load: &Arc<Load>, rest: Duration, worked: bool) {
        let running = Running { shared: Arc::downgrade(&self.0), load: Arc::clone(load), outcome: None };
        let source = Arc::clone(&self.0.source);
        let task = tokio::spawn(async move {
            if !rest.is_zero() {
                tokio::time::sleep(rest).await;
            }
            let exchange = running.load.exchange.clone();
            let outcome = tokio::time::timeout(LOAD_TIMEOUT, source.load(&exchange, worked)).await;
            running.end(outcome.unwrap_or_else(|_| {
                let message = format!("not loaded within {} seconds: {}", LOAD_TIMEOUT.as_secs(), exchange.awaited());
                Err(LoadFailure { message, transient: true })
            }));
        });
        let _ = load.task.set(task.abort_handle());
    }

    /// The load to wait for: the one that runs, or a new one. The second value says that it ran
    /// already. `None` when no load is needed any more: another call's may have ended since this one
    /// looked at the state ([`Self::at_hand`]), which is why it is looked at again under the lock
    /// that the new load is started with.
    fn join(&self, waited: bool) -> Option<(Arc<Load>, bool)> {
        let now = (self.0.now)();
        let mut state = self.0.state.lock();
        match state.need(now) {
            Need::Credentials if waited => {}
            Need::Refresh if !waited => {}
            _ => return None,
        }
        // A load ends within `LOAD_TIMEOUT` unless the process was frozen with it (AWS Lambda between
        // two invocations): its connection is dead, so it is given up.
        let lost =
            |load: &Load| now.duration_since(load.started).is_ok_and(|age| age > LOAD_TIMEOUT + 2 * MAX_REST_WITHOUT);
        let given_up = state.load.take_if(|load| lost(load));
        if let Some(load) = &state.load {
            return Some((Arc::clone(load), true));
        }
        let load = Arc::new(Load {
            outcome: watch::Sender::new(None),
            started: now,
            exchange: Exchange::after(state.failure.take()),
            task: OnceLock::new(),
        });
        let rest = state.rest(now, waited);
        let worked = state.numbers > 0;
        state.load = Some(Arc::clone(&load));
        // Without the lock: a runtime that is shutting down drops the task, and ends the load, here.
        drop(state);
        if let Some(task) = given_up.as_ref().and_then(|load| load.task.get()) {
            task.abort();
        }
        self.start(&load, rest, worked);
        Some((load, false))
    }

    /// The credentials in hand, when a call can go on with them at once.
    fn at_hand(&self) -> Option<Identity> {
        let now = (self.0.now)();
        let state = self.0.state.lock();
        let need = state.need(now);
        let held = state.held.as_ref()?;
        if matches!(need, Need::Credentials) {
            return None;
        }
        let identity = held.identity.clone();
        Attempt::signs_with(held.number);
        let refresh = matches!(need, Need::Refresh) && state.load.is_none();
        drop(state);
        if refresh {
            self.join(false);
        }
        Some(identity)
    }

    /// Credentials for a call that has to wait for them.
    async fn awaited(&self) -> Result<Identity, LoadFailure> {
        let mut again = true;
        loop {
            if let Some(identity) = self.at_hand() {
                return Ok(identity);
            }
            let Some((load, joined)) = self.join(true) else { continue };
            let exchange = load.exchange.clone();
            Attempt::waits_for_credentials(move || exchange.awaited());
            let mut outcome = load.outcome.subscribe();
            // The load has the sender, and always sends.
            let outcome =
                outcome.wait_for(Option::is_some).await.map_or(Ok(()), |outcome| outcome.clone().unwrap_or(Ok(())));
            let Err(failure) = outcome else { continue };
            if let Some(identity) = self.at_hand() {
                return Ok(identity);
            }
            // A load that ran before this call came may have failed for what is over by now (the
            // process was frozen meanwhile): the call has one of its own.
            if !(joined && std::mem::take(&mut again)) {
                return Err(failure);
            }
        }
    }
}

impl ResolveCachedIdentity for Cache {
    // The resolver is not asked: it is the placeholder that `AwsBackend` configures, since the SDK
    // signs nothing without one.
    fn resolve_cached_identity<'a>(
        &'a self,
        _: SharedIdentityResolver,
        _: &'a RuntimeComponents,
        _: &'a ConfigBag,
    ) -> IdentityFuture<'a> {
        match self.at_hand() {
            Some(identity) => IdentityFuture::ready(Ok(identity)),
            None => IdentityFuture::new(async move { Ok(self.awaited().await?) }),
        }
    }
}

#[cfg(test)]
#[path = "credentials_tests.rs"]
mod tests;
