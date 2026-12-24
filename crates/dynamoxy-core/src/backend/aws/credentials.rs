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
//!   came too, after a rest that grows from [`REFUSED_REST`] to [`MAX_REST`]. A call that was refused
//!   waits for that, and fails with it; the others wait for [`GRACE`] at most.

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
use super::identity::source_of;
use crate::backend::{Attempt, Signed};
use crate::events::{Event, EventBus, EventKind};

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
/// How long calls that were not refused wait for the load that replaces refused credentials. Theirs would
/// most likely be refused too, so a short wait saves them a request; but DynamoDB decides, and the source
/// may be away.
const GRACE: Duration = Duration::from_secs(2);
/// The least time between two events about one outage of the source.
const REPORT_REST: Duration = Duration::from_secs(60);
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
    /// The message without what it quotes of an answer or a file, when it does: for events, which go to more
    /// places than the error of a call.
    unquoted: Option<String>,
}

impl LoadFailure {
    /// A failure whose message quotes nothing.
    pub fn new<M: Into<String>>(message: M, transient: bool) -> Self {
        Self { message: message.into(), transient, unquoted: None }
    }

    /// Says what the message is without its quotes.
    pub fn without_quotes(self, unquoted: impl Into<String>) -> Self {
        Self { unquoted: Some(unquoted.into()), ..self }
    }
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
    /// Tells them from the client's others: a refusal says which ones it is about.
    signed: Signed,
    key: (String, Option<String>),
    /// Which source of the chain gave them.
    source: &'static str,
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

impl Held {
    fn expired(&self, now: SystemTime) -> bool {
        self.until.is_some_and(|until| now >= until)
    }

    /// Seconds until they expire (0: they have); `None` when they never do.
    fn expires_in(&self, now: SystemTime) -> Option<u64> {
        // Those that came expired have no `until`, but a time to ask again.
        self.refresh
            .map(|_| self.until.and_then(|until| until.duration_since(now).ok()).map_or(0, |left| left.as_secs()))
    }
}

impl fmt::Debug for Held {
    // Not the key, which holds the session token.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Held").field("signed", &self.signed).field("until", &self.until).finish_non_exhaustive()
    }
}

/// One load, which any number of calls wait for.
#[derive(Debug)]
struct Load {
    outcome: watch::Sender<Option<Result<(), LoadFailure>>>,
    started: SystemTime,
    begun: Instant,
    exchange: Exchange,
    task: OnceLock<AbortHandle>,
}

#[derive(Debug)]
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
    /// The last ones held.
    signed: Signed,
    /// When the outage that lasts was last reported with an event.
    reported: Option<Instant>,
}

/// What a call needs before it can sign its request.
enum Need {
    Nothing,
    /// Others are due, but nobody has to wait for them.
    Refresh,
    /// There are none that can be used.
    Credentials,
}

impl Default for State {
    fn default() -> Self {
        let signed = Signed { number: 0, load: 0 };
        Self {
            held: None,
            load: None,
            failures: 0,
            failure: None,
            ended: None,
            reloads: 0,
            reloaded: None,
            signed,
            reported: None,
        }
    }
}

impl State {
    /// Whether a call can sign with the credentials in hand. `refused` are those that DynamoDB refused
    /// for it.
    fn usable(&self, now: SystemTime, refused: Option<Signed>) -> bool {
        self.held.as_ref().is_some_and(|held| {
            refused != Some(held.signed) && (!held.expired(now) || (held.outlast && self.failures > 0))
        })
    }

    /// Whether calls that were not refused wait for the load for those that were: not for long, and not
    /// for a source that failed.
    fn in_grace(&self) -> bool {
        self.failures == 0 && self.load.as_ref().is_none_or(|load| load.begun.elapsed() < GRACE)
    }

    fn need(&self, now: SystemTime, refused: Option<Signed>) -> Need {
        let Some(held) = &self.held else { return Need::Credentials };
        if !self.usable(now, refused) || (held.refused && self.in_grace()) {
            Need::Credentials
        } else if (held.refused || held.refresh.is_some_and(|refresh| now >= refresh))
            && self.rest(now, false).is_zero()
        {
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

    /// Ends the load that runs with what it `loaded`, and says what there is to report of it.
    fn end(
        &mut self,
        loaded: Result<Credentials, LoadFailure>,
        now: SystemTime,
    ) -> (Result<(), LoadFailure>, Option<Report>) {
        self.load = None;
        self.ended = Some(Instant::now());
        let outcome = loaded.and_then(|credentials| self.hold(credentials, now));
        self.failure = outcome.as_ref().err().map(|failure| failure.message.clone());
        let mut refused = false;
        let kind = if outcome.is_ok() {
            // Not with credentials that came expired: DynamoDB may refuse them all.
            let good = self.held.as_ref().is_some_and(|held| held.expires_in(now) != Some(0));
            self.reported.take_if(|_| good).map(|_| EventKind::CredentialsRecovered)
        } else {
            self.failures = self.failures.saturating_add(1);
            // DynamoDB decides again. The source had no say about the refusal, so the next one is worth a
            // load, too.
            refused = self.held.as_mut().is_some_and(|held| std::mem::take(&mut held.refused));
            if refused {
                self.reloaded = None;
            }
            // Calls without usable credentials fail, and say why themselves.
            let due = self.reported.is_none_or(|reported| reported.elapsed() >= REPORT_REST);
            (due && self.usable(now, None)).then(|| {
                self.reported = Some(Instant::now());
                EventKind::CredentialsRenewalFailed
            })
        };
        let report = kind.zip(self.held.as_ref()).map(|(kind, held)| Report {
            kind,
            source: held.source,
            failures: self.failures,
            expires_in: held.expires_in(now),
            error: outcome
                .as_ref()
                .err()
                .map_or_else(String::new, |failure| failure.unquoted.as_ref().unwrap_or(&failure.message).clone()),
            refused,
        });
        if outcome.is_ok() {
            self.failures = 0;
        }
        (outcome, report)
    }

    /// Takes the credentials of a load that succeeded. Not expired ones while those in hand are valid:
    /// the source has nothing better yet. ("Valid" by the same clock, so one that is ahead refuses none:
    /// the ones in hand had expired by it, too.)
    fn hold(&mut self, credentials: Credentials, now: SystemTime) -> Result<(), LoadFailure> {
        let expired = credentials.expiry().is_some_and(|expiry| expiry <= now);
        let valid = |held: &Held| !held.refused && held.until.is_some_and(|until| now < until);
        if expired && self.held.as_ref().is_some_and(valid) {
            let message = "the source handed out credentials that have expired already".to_owned();
            return Err(LoadFailure::new(message, true));
        }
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
        self.signed.load += 1;
        self.signed.number += u64::from(!same);
        self.held = Some(Held {
            source: source_of(&credentials),
            identity: credentials.into(),
            signed: self.signed,
            key,
            until,
            refresh,
            outlast,
            refused: false,
        });
        Ok(())
    }
}

/// What a client tells of the source of its credentials.
struct Report {
    kind: EventKind,
    source: &'static str,
    failures: u32,
    expires_in: Option<u64>,
    /// Why the load failed.
    error: String,
    /// DynamoDB refused the credentials in hand.
    refused: bool,
}

impl Report {
    fn event(self) -> Event {
        let Self { kind, source, failures, expires_in, error, refused } = self;
        let message = if kind == EventKind::CredentialsRecovered {
            "the AWS credentials were renewed again".to_owned()
        } else {
            let in_hand = match expires_in {
                _ if refused => "which DynamoDB refused".to_owned(),
                None => "which do not expire".to_owned(),
                Some(0) => "which have expired".to_owned(),
                Some(seconds) => format!("which expire in {seconds} s"),
            };
            format!("the AWS credentials could not be renewed; calls go on with those in hand, {in_hand}: {error}")
        };
        let mut event = Event::new(kind, message).field("source", source);
        if let Some(seconds) = expires_in {
            event = event.field("expires_in_s", seconds);
        }
        if kind == EventKind::CredentialsRenewalFailed {
            event = event.field("failures", failures).field("error", error);
        }
        event
    }
}

#[derive(Debug)]
struct Shared {
    source: Arc<dyn Source>,
    events: Arc<EventBus>,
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
        let interrupted = || LoadFailure::new("loading them was interrupted", true);
        let mut outcome = Err(interrupted());
        let mut report = None;
        let shared = self.shared.upgrade();
        if let Some(shared) = &shared {
            let mut state = shared.state.lock();
            // Not a load that was given up for another.
            if state.load.as_ref().is_some_and(|load| Arc::ptr_eq(load, &self.load)) {
                let loaded = self.outcome.take().unwrap_or_else(|| Err(interrupted()));
                (outcome, report) = state.end(loaded, (shared.now)());
            }
        }
        // Before the calls that wait go on, so that theirs is the first to deliver it.
        if let (Some(shared), Some(report)) = (shared, report) {
            shared.events.emit(report.kind, || report.event());
        }
        self.load.outcome.send_replace(Some(outcome));
    }
}

/// What a call waits for.
struct Waited {
    load: Arc<Load>,
    /// Whether it ran before the call came.
    joined: bool,
    /// Whether the call can go on with the credentials in hand, and only waits as others are likely better.
    usable: bool,
}

/// The credentials of a client's requests. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Cache(Arc<Shared>);

impl Cache {
    /// Credentials of `source`. `events` are told when renewing them fails while calls go on.
    pub fn new(source: impl Source + 'static, events: Arc<EventBus>) -> Self {
        Self::with_clock(source, events, SystemTime::now)
    }

    fn with_clock(source: impl Source + 'static, events: Arc<EventBus>, now: fn() -> SystemTime) -> Self {
        Self(Arc::new(Shared {
            source: Arc::new(source),
            events,
            now,
            state: Mutex::default(),
            pid: std::process::id(),
        }))
    }

    /// DynamoDB refused `credentials`. Whether to send the request again: the
    /// next attempt gets others, or waits until these were loaded again. Not while that rests,
    /// since the last load for a refusal did not help.
    pub fn refused(&self, credentials: Signed) -> bool {
        let mut state = self.0.state.lock();
        let State { held, reloads, reloaded, .. } = &mut *state;
        let Some(held) = held else { return true };
        if held.signed.number != credentials.number || held.refused {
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
                // What it waited for may be told with why the load before failed, and that with its quotes.
                let late = format!("not loaded within {} seconds", LOAD_TIMEOUT.as_secs());
                Err(LoadFailure::new(format!("{late}: {}", exchange.awaited()), true).without_quotes(
                    exchange.unanswered().map_or_else(|| late.clone(), |waiting| format!("{late}: {waiting}")),
                ))
            }));
        });
        let _ = load.task.set(task.abort_handle());
    }

    /// The load to wait for: the one that runs, or a new one. The second value says that it ran
    /// already. `None` when no load is needed any more: another call's may have ended since this one
    /// looked at the state ([`Self::at_hand`]), which is why it is looked at again under the lock
    /// that the new load is started with. `refused` are the credentials that DynamoDB refused for the
    /// call.
    fn join(&self, waited: bool, refused: Option<Signed>) -> Option<Waited> {
        let now = (self.0.now)();
        let mut state = self.0.state.lock();
        match state.need(now, refused) {
            Need::Credentials if waited => {}
            Need::Refresh if !waited => {}
            _ => return None,
        }
        // A load ends within `LOAD_TIMEOUT` unless the process was frozen with it (AWS Lambda between
        // two invocations): its connection is dead, so it is given up.
        let lost =
            |load: &Load| now.duration_since(load.started).is_ok_and(|age| age > LOAD_TIMEOUT + 2 * MAX_REST_WITHOUT);
        let given_up = state.load.take_if(|load| lost(load));
        let usable = state.usable(now, refused);
        if let Some(load) = &state.load {
            return Some(Waited { load: Arc::clone(load), joined: true, usable });
        }
        let load = Arc::new(Load {
            outcome: watch::Sender::new(None),
            started: now,
            begun: Instant::now(),
            exchange: Exchange::after(state.failure.take()),
            task: OnceLock::new(),
        });
        let rest = state.rest(now, waited);
        let worked = state.signed.load > 0;
        state.load = Some(Arc::clone(&load));
        // Without the lock: a runtime that is shutting down drops the task, and ends the load, here.
        drop(state);
        if let Some(task) = given_up.as_ref().and_then(|load| load.task.get()) {
            task.abort();
        }
        self.start(&load, rest, worked);
        Some(Waited { load, joined: false, usable })
    }

    /// The credentials in hand, when a call can go on with them at once.
    fn at_hand(&self) -> Option<Identity> {
        let now = (self.0.now)();
        let refused = Attempt::refused();
        let state = self.0.state.lock();
        let need = state.need(now, refused);
        let held = state.held.as_ref()?;
        if matches!(need, Need::Credentials) {
            return None;
        }
        let identity = held.identity.clone();
        Attempt::signs_with(held.signed);
        let refresh = matches!(need, Need::Refresh) && state.load.is_none();
        drop(state);
        if refresh {
            self.join(false, refused);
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
            let Some(Waited { load, joined, usable }) = self.join(true, Attempt::refused()) else { continue };
            let exchange = load.exchange.clone();
            Attempt::waits_for_credentials(move || exchange.awaited());
            let mut outcome = load.outcome.subscribe();
            let ended = outcome.wait_for(Option::is_some);
            // Only the grace, when there are some that the call can go on with.
            let ended = if usable {
                let Ok(ended) = tokio::time::timeout_at(load.begun + GRACE, ended).await else { continue };
                ended
            } else {
                ended.await
            };
            // The load has the sender, and always sends.
            let Err(failure) = ended.map_or(Ok(()), |outcome| outcome.clone().unwrap_or(Ok(()))) else { continue };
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
