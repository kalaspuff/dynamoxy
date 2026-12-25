use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::time::{advance, sleep};

use super::*;

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);

thread_local! {
    /// The host's clock runs with Tokio's paused one, plus what a test adds (a clock set anew, or a
    /// process that was frozen).
    static STARTED: Cell<Option<Instant>> = const { Cell::new(None) };
    static AHEAD: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

fn clock() -> SystemTime {
    let started = STARTED.get().unwrap_or_else(|| {
        STARTED.set(Some(Instant::now()));
        Instant::now()
    });
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + started.elapsed() + AHEAD.get()
}

/// What the source does with its next loads.
#[derive(Clone, Copy, Debug)]
enum Does {
    /// New credentials, valid for so long, after so long.
    Gives(Duration, Duration),
    /// The credentials it gave last.
    Repeats(Duration),
    Outlasting(Duration),
    /// Credentials that expired a minute ago.
    Expired,
    Unlimited,
    Fails,
    Refuses,
    /// Refuses, with words of its own.
    Quotes,
    Hangs,
    Panics,
}

#[derive(Debug)]
struct Script {
    does: Mutex<Does>,
    loads: AtomicUsize,
    given: AtomicUsize,
    running: AtomicUsize,
}

#[derive(Clone, Debug)]
struct Fake(Arc<Script>);

impl Fake {
    fn does(&self, does: Does) {
        *self.0.does.lock() = does;
    }

    /// Loads since the last call.
    fn loads(&self) -> usize {
        self.0.loads.swap(0, Ordering::SeqCst)
    }
}

struct Count<'a>(&'a AtomicUsize);

impl Drop for Count<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Source for Fake {
    async fn load(&self, _: &Exchange, _: bool) -> Result<Credentials, LoadFailure> {
        let script = &self.0;
        script.loads.fetch_add(1, Ordering::SeqCst);
        assert_eq!(script.running.fetch_add(1, Ordering::SeqCst), 0, "one load at a time");
        let _running = Count(&script.running);
        let give = |new: bool, expiry| {
            let number = script.given.fetch_add(usize::from(new), Ordering::SeqCst) + usize::from(new);
            Credentials::new(format!("key-{number}"), "secret", Some(format!("token-{number}")), expiry, "fake")
        };
        let does = *script.does.lock();
        match does {
            Does::Gives(valid, after) => {
                sleep(after).await;
                Ok(give(true, Some(clock() + valid)))
            }
            Does::Repeats(valid) => Ok(give(false, Some(clock() + valid))),
            Does::Outlasting(valid) => {
                let mut credentials = give(true, Some(clock() + valid));
                credentials.set_property(vec![AwsCredentialFeature::CredentialsImds]);
                Ok(credentials)
            }
            Does::Expired => Ok(give(true, Some(clock() - MINUTE))),
            Does::Unlimited => Ok(give(true, None)),
            Does::Fails => Err(LoadFailure::new("down", true)),
            Does::Refuses => Err(LoadFailure::new("refused", false)),
            Does::Quotes => {
                Err(LoadFailure::new("STS answered 403 AccessDenied: words", true).without_quotes("STS answered 403"))
            }
            Does::Hangs => std::future::pending().await,
            Does::Panics => panic!("a provider's bug"),
        }
    }
}

fn cache(does: Does) -> (Cache, Fake) {
    let _ = clock();
    let fake = Fake(Arc::new(Script {
        does: Mutex::new(does),
        loads: AtomicUsize::new(0),
        given: AtomicUsize::new(0),
        running: AtomicUsize::new(0),
    }));
    let events = EventBus::new(1_000);
    events.set_enabled(EventKind::ALL);
    (Cache::with_clock(fake.clone(), Arc::new(events), clock), fake)
}

/// The access key a call signs with, and how long it waited for it.
async fn call(cache: &Cache) -> (Result<String, LoadFailure>, Duration) {
    let started = Instant::now();
    let identity = match cache.at_hand() {
        Some(identity) => Ok(identity),
        None => cache.awaited().await,
    };
    let key = identity.map(|identity| identity.data::<Credentials>().unwrap().access_key_id().to_owned());
    // What the call does next: a background load gets to run.
    sleep(Duration::from_millis(1)).await;
    (key, started.elapsed() - Duration::from_millis(1))
}

fn held(cache: &Cache) -> Signed {
    cache.0.state.lock().held.as_ref().unwrap().signed
}

/// The next attempt of a call that DynamoDB refused `refused` for.
async fn retry(cache: &Cache, refused: Signed) -> (Result<String, LoadFailure>, Duration) {
    Attempt::after(Some(refused)).run(call(cache)).await
}

/// Calls once a second for `time`: the keys used, in order, and the longest wait.
async fn use_for(cache: &Cache, time: Duration) -> (Vec<Result<String, LoadFailure>>, Duration) {
    let end = Instant::now() + time;
    let (mut keys, mut longest) = (Vec::new(), Duration::ZERO);
    while Instant::now() < end {
        let (key, waited) = call(cache).await;
        keys.push(key);
        longest = longest.max(waited);
        sleep(SECOND).await;
    }
    keys.dedup();
    (keys, longest)
}

fn ok(number: usize) -> Result<String, LoadFailure> {
    Ok(format!("key-{number}"))
}

fn down() -> Result<String, LoadFailure> {
    Err(LoadFailure::new("down", true))
}

#[test]
fn the_lead_depends_on_the_lifetime() {
    let hour = 60 * MINUTE;
    for (left, earliest, latest) in [
        (6 * hour, 6 * hour - 15 * MINUTE, 6 * hour - 12 * MINUTE),
        (hour, 45 * MINUTE, 48 * MINUTE),
        (15 * MINUTE, 15 * MINUTE / 2, 9 * MINUTE),
        (30 * SECOND, 15 * SECOND, 18 * SECOND),
        (SECOND / 2, SECOND / 2, SECOND / 2),
    ] {
        assert_eq!(refresh_at(left, 0.0), earliest);
        assert!(refresh_at(left, 1.0).abs_diff(latest) < Duration::from_millis(1), "{left:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn credentials_are_renewed_without_holding_up_a_call() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, 3 * SECOND));
    let (key, waited) = call(&cache).await;
    assert_eq!((key, waited), (ok(1), 3 * SECOND), "the first call has nothing to go on with");
    let (keys, longest) = use_for(&cache, 180 * MINUTE).await;
    assert_eq!(longest, Duration::ZERO);
    assert_eq!(keys, [ok(1), ok(2), ok(3), ok(4)]);
    assert_eq!(source.loads(), 4);
}

#[tokio::test(start_paused = true)]
async fn an_idle_client_asks_nobody() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    sleep(600 * MINUTE).await;
    assert_eq!(source.loads(), 1);
    // The first call after it has to wait, since what it has expired long ago.
    assert_eq!(call(&cache).await.0, ok(2));
}

#[tokio::test(start_paused = true)]
async fn a_failing_source_fails_calls_only_after_the_expiry() {
    for (does, failure) in [(Does::Fails, "down"), (Does::Hangs, "not loaded within 30 seconds")] {
        let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
        assert_eq!(call(&cache).await.0, ok(1));
        source.does(does);
        source.loads();
        let (keys, longest) = use_for(&cache, 59 * MINUTE).await;
        assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
        let loads = source.loads();
        assert!((10..30).contains(&loads), "a sensible pace over the last 15 minutes: {loads}");
        sleep(MINUTE).await;
        let (key, _) = call(&cache).await;
        let error = key.unwrap_err();
        assert!(error.message.contains(failure) && error.transient, "{error:?}");
        // It recovers with the source, within the short rest.
        source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
        let (key, waited) = call(&cache).await;
        assert!(key.is_ok() && waited <= 32 * SECOND, "{key:?} after {waited:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn short_lived_credentials_are_tried_several_times_before_they_expire() {
    let (cache, source) = cache(Does::Gives(30 * SECOND, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    source.loads();
    let (keys, longest) = use_for(&cache, 27 * SECOND).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    let loads = source.loads();
    assert!((3..12).contains(&loads), "{loads}");
}

#[tokio::test(start_paused = true)]
async fn a_source_that_fails_for_long_is_asked_more_often_as_the_expiry_comes_near() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    let (keys, _) = use_for(&cache, 58 * MINUTE).await;
    assert_eq!(keys, [ok(1)]);
    // A minute apart by now, which would leave one or two tries.
    source.loads();
    let (keys, _) = use_for(&cache, 118 * SECOND).await;
    assert_eq!(keys, [ok(1)]);
    let loads = source.loads();
    assert!(loads >= 5, "{loads} in the last two minutes");
}

#[tokio::test(start_paused = true)]
async fn calls_that_wait_share_a_load_that_none_of_them_owns() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, 3 * SECOND));
    let calls: Vec<_> = (0..50)
        .map(|_| {
            let cache = cache.clone();
            tokio::spawn(async move { call(&cache).await.0 })
        })
        .collect();
    sleep(SECOND).await;
    // The one that started the load, too.
    for call in &calls[..10] {
        call.abort();
    }
    for call in calls.into_iter().skip(10) {
        assert_eq!(call.await.unwrap(), ok(1));
    }
    assert_eq!(source.loads(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_source_that_is_down_is_not_asked_by_every_call() {
    let (cache, source) = cache(Does::Fails);
    let (keys, longest) = use_for(&cache, MINUTE).await;
    assert_eq!(keys, [down()]);
    assert!(longest <= MAX_REST_WITHOUT, "{longest:?}");
    let (cache, source_at_once) = (cache, source);
    source_at_once.loads();
    let started = Instant::now();
    for _ in 0..10 {
        let calls: Vec<_> = (0..20)
            .map(|_| {
                tokio::spawn({
                    let cache = cache.clone();
                    async move { call(&cache).await.0 }
                })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap(), down());
        }
    }
    assert!(source_at_once.loads() <= 20 && started.elapsed() >= 18 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn refused_credentials_are_loaded_again_once() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
    assert_eq!(call(&cache).await.0, ok(1));
    let first = held(&cache);
    source.loads();
    // Every call in flight hears of it; all wait for one load.
    assert!(cache.refused(first) && cache.refused(first));
    let (one, other) = tokio::join!(call(&cache), call(&cache));
    assert_eq!((one, other), ((ok(2), SECOND), (ok(2), SECOND)));
    assert_eq!(source.loads(), 1);
    assert!(cache.refused(first), "a late refusal of the old ones: others are there already");
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
    // The source has no others: they are not loaded for every refusal.
    source.does(Does::Repeats(60 * MINUTE));
    let second = held(&cache);
    assert!(!cache.refused(second) && !cache.refused(second));
    assert_eq!((call(&cache).await.0, source.loads()), (ok(2), 0));
    sleep(REFUSED_REST).await;
    assert!(cache.refused(second), "later they may be");
    assert_eq!((call(&cache).await.0, source.loads()), (ok(2), 1));
}

#[tokio::test(start_paused = true)]
async fn only_a_refusal_of_the_credentials_loads_others() {
    use aws_sdk_dynamodb::config::http::HttpResponse;
    use aws_sdk_dynamodb::error::{ErrorMetadata, SdkError};
    use aws_sdk_dynamodb::operation::put_item::PutItemError;

    use crate::backend::aws::errors::{Extra, Origin, map_error};

    for (code, renews) in [
        ("ExpiredTokenException", true),
        ("UnrecognizedClientException", true),
        // An IAM denial and a refusal of the request: other credentials would change nothing.
        ("AccessDeniedException", false),
        ("ConditionalCheckFailedException", false),
        ("ThrottlingException", false),
    ] {
        let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
        assert_eq!(call(&cache).await.0, ok(1));
        source.loads();
        let origin = Origin { endpoint: "https://dynamodb.test".into(), credentials: Some(cache.clone()) };
        let signed = held(&cache);
        let error = Attempt::after(None)
            .run(async {
                Attempt::signs_with(signed);
                let refusal = PutItemError::generic(ErrorMetadata::builder().code(code).build());
                let answer = HttpResponse::new(400.try_into().unwrap(), "".into());
                map_error(&origin, "PutItem", SdkError::service_error(refusal, answer), |_| Extra::None)
            })
            .await;
        assert_eq!(error.as_service().unwrap().credentials_renewable, renews, "{code}");
        assert_eq!(call(&cache).await.0, ok(if renews { 2 } else { 1 }), "{code}");
        assert_eq!(source.loads(), usize::from(renews), "{code}");
    }
}

/// Calls once a second for `time`, whose credentials DynamoDB refuses: the loads of their retries.
async fn refused_for(cache: &Cache, source: &Fake, time: Duration) -> usize {
    source.loads();
    let end = Instant::now() + time;
    while Instant::now() < end {
        assert!(call(cache).await.0.is_ok());
        let refused = held(cache);
        if cache.refused(refused) {
            assert!(retry(cache, refused).await.0.is_ok());
        }
        sleep(SECOND).await;
    }
    source.loads()
}

#[tokio::test(start_paused = true)]
async fn a_refusal_of_all_credentials_does_not_hammer_the_source() {
    // STS hands out new keys each time, and DynamoDB may refuse them all (a region not enabled).
    for does in [Does::Gives(60 * MINUTE, Duration::ZERO), Does::Repeats(60 * MINUTE)] {
        let (cache, source) = cache(does);
        assert!(call(&cache).await.0.is_ok());
        let first = refused_for(&cache, &source, MINUTE).await;
        assert!((2..=4).contains(&first), "{does:?}: {first}");
        let later = refused_for(&cache, &source, 10 * MINUTE).await;
        assert!((8..=11).contains(&later), "{does:?}: {later}");
        // Once they were accepted for a while, a refusal is news again.
        use_for(&cache, 5 * MINUTE).await;
        source.loads();
        assert!(cache.refused(held(&cache)));
        assert!(call(&cache).await.0.is_ok());
        assert_eq!(source.loads(), 1);
        sleep(REFUSED_REST).await;
        assert!(cache.refused(held(&cache)), "and the rest is short again");
    }
}

#[tokio::test(start_paused = true)]
async fn refused_credentials_stay_in_use_while_the_source_is_down_but_not_for_the_call_they_were_refused_for() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    let refused = held(&cache);
    source.loads();
    for _ in 0..3 {
        // However often DynamoDB says so: the source is to blame, not the credentials it gave.
        assert!(cache.refused(refused));
        assert_eq!(retry(&cache, refused).await.0, down());
        // DynamoDB decides again for others: the refusal may have been a mistake of the moment.
        assert_eq!(call(&cache).await, (ok(1), Duration::ZERO));
    }
    assert!(source.loads() <= 6);
    // The storm of refusals that follows is at the pace of a source that is down.
    source.loads();
    let end = Instant::now() + MINUTE;
    while Instant::now() < end {
        assert!(cache.refused(refused));
        assert_eq!(retry(&cache, refused).await.0, down());
    }
    assert!(source.loads() <= 32);
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(retry(&cache, refused).await.0, ok(2));
}

#[tokio::test(start_paused = true)]
async fn refused_credentials_are_loaded_again_without_a_retry_that_asks_for_it() {
    // With one attempt for each call, no call waits for the load that its refusal is worth.
    let (cache, source) = cache(Does::Unlimited);
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    source.loads();
    let refused = held(&cache);
    let end = Instant::now() + 10 * MINUTE;
    while Instant::now() < end {
        assert_eq!(call(&cache).await.0, ok(1));
        cache.refused(refused);
        sleep(SECOND).await;
    }
    assert!((10..=20).contains(&source.loads()));
    // The source is back: so is the client, within the rest of a minute.
    source.does(Does::Unlimited);
    let end = Instant::now() + MINUTE;
    while Instant::now() < end && call(&cache).await.0 == ok(1) {
        cache.refused(refused);
        sleep(SECOND).await;
    }
    assert_ne!(call(&cache).await.0, ok(1));
}

#[tokio::test(start_paused = true)]
async fn only_a_refused_call_waits_for_a_source_that_hangs() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Hangs);
    let refused = held(&cache);
    assert!(cache.refused(refused));
    let retried = tokio::spawn({
        let cache = cache.clone();
        async move { retry(&cache, refused).await }
    });
    sleep(Duration::from_millis(1)).await;
    assert_eq!(call(&cache).await, (ok(1), GRACE - Duration::from_millis(1)), "others may come soon");
    assert_eq!(call(&cache).await, (ok(1), Duration::ZERO));
    let (outcome, waited) = retried.await.unwrap();
    assert!(outcome.unwrap_err().message.contains("not loaded within") && waited == LOAD_TIMEOUT);
    // A healthy source is waited for by all, which saves each a refused request.
    source.does(Does::Gives(60 * MINUTE, SECOND / 2));
    assert_eq!(retry(&cache, refused).await.0, ok(2));
    assert!(cache.refused(held(&cache)));
    assert_eq!(call(&cache).await, (ok(3), SECOND / 2));
}

#[tokio::test(start_paused = true)]
async fn a_source_that_gives_the_refused_credentials_again_ends_the_wait() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Repeats(60 * MINUTE));
    let refused = held(&cache);
    assert!(cache.refused(refused));
    assert_eq!(retry(&cache, refused).await.0, ok(1), "it is asked once, and DynamoDB once more");
    assert!(!cache.refused(held(&cache)) && !cache.refused(refused), "then the refusal stands");
    assert_eq!(source.loads(), 2);
}

#[tokio::test(start_paused = true)]
async fn expired_credentials_do_not_replace_valid_ones() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Expired);
    source.loads();
    let (keys, longest) = use_for(&cache, 59 * MINUTE).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    let loads = source.loads();
    assert!((10..30).contains(&loads), "it is asked as a source that fails: {loads}");
    // Once the ones in hand have expired as well, DynamoDB decides: this host's clock may be ahead.
    sleep(MINUTE).await;
    assert!(call(&cache).await.0.is_ok_and(|key| key != "key-1"));
    // Nor are they refused while the ones in hand are, or came expired themselves.
    let refused = held(&cache);
    assert!(cache.refused(refused));
    assert!(retry(&cache, refused).await.0.is_ok());
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    sleep(EXPIRED_REST).await;
    call(&cache).await.0.unwrap();
    let valid = call(&cache).await.0;
    source.does(Does::Expired);
    let refused = held(&cache);
    sleep(2 * MINUTE).await;
    assert!(cache.refused(refused));
    assert_ne!(retry(&cache, refused).await.0, valid);
}

#[tokio::test(start_paused = true)]
async fn a_clock_that_is_set_ahead_takes_what_comes() {
    // Two hours ahead from then on: whatever the source gives looks expired.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    AHEAD.set(120 * MINUTE);
    source.does(Does::Expired);
    let (keys, longest) = use_for(&cache, MINUTE).await;
    assert!(keys.iter().all(|key| key.is_ok() && *key != ok(1)) && longest.is_zero(), "{keys:?} {longest:?}");
}

#[tokio::test(start_paused = true)]
async fn credentials_that_expired_before_they_came_are_used_for_a_while() {
    // A clock that is ahead, or a source that hands out stale ones: a load for each call helps nobody.
    let (cache, source) = cache(Does::Expired);
    let (keys, longest) = use_for(&cache, MINUTE).await;
    assert!(keys.iter().all(Result::is_ok) && longest.is_zero(), "{keys:?} {longest:?}");
    assert!((5..=7).contains(&source.loads()));
}

#[tokio::test(start_paused = true)]
async fn credentials_of_an_instance_outlast_an_outage_of_its_metadata_service() {
    let (cache, source) = cache(Does::Outlasting(60 * MINUTE));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    let (keys, longest) = use_for(&cache, 120 * MINUTE).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    source.does(Does::Outlasting(60 * MINUTE));
    let (keys, _) = use_for(&cache, 2 * MINUTE).await;
    assert_eq!(keys, [ok(1), ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn credentials_without_an_expiry_are_kept() {
    let (cache, source) = cache(Does::Unlimited);
    let (keys, _) = use_for(&cache, 300 * MINUTE).await;
    assert_eq!((keys, source.loads()), (vec![ok(1)], 1));
}

#[tokio::test(start_paused = true)]
async fn a_process_frozen_past_the_expiry_works_at_its_first_call() {
    // Frozen while a load ran, whose connection is dead afterwards.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Hangs);
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await.0, ok(1));
    assert_eq!(source.loads(), 2);
    AHEAD.set(600 * MINUTE);
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
    // The same when the frozen load fails before the call sees that it is old.
    source.does(Does::Hangs);
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await.0, ok(2));
    AHEAD.set(610 * MINUTE);
    advance(LOAD_TIMEOUT).await;
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(3));
}

#[tokio::test(start_paused = true)]
async fn a_call_that_joins_a_failing_load_gets_one_of_its_own() {
    let (cache, source) = cache(Does::Hangs);
    let first = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(20 * SECOND).await;
    let second = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(SECOND).await;
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert!(first.await.unwrap().is_err());
    assert_eq!(second.await.unwrap(), ok(1));
}

#[tokio::test(start_paused = true)]
async fn the_load_of_a_client_that_is_gone_ends() {
    let (cache, source) = cache(Does::Hangs);
    let waiting = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 1);
    waiting.abort();
    let _ = waiting.await;
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 1, "the client may make other calls");
    drop(cache);
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_panics_fails_its_load_only() {
    let (cache, source) = cache(Does::Panics);
    let error = call(&cache).await.0.unwrap_err();
    assert!(error.transient && error.message.contains("interrupted"), "{error:?}");
    source.does(Does::Refuses);
    assert_eq!(call(&cache).await.0.unwrap_err().message, "refused");
    source.does(Does::Unlimited);
    assert_eq!(call(&cache).await.0, ok(1));
}

#[tokio::test(start_paused = true)]
async fn a_failure_is_told_to_calls_that_time_out_waiting_for_the_next_load() {
    let (cache, source) = cache(Does::Fails);
    assert_eq!(call(&cache).await.0, down());
    source.does(Does::Hangs);
    let attempt = Attempt::default();
    let waited = tokio::time::timeout(SECOND, attempt.run(call(&cache))).await;
    assert!(waited.is_err());
    let awaited = attempt.awaited_credentials().unwrap();
    assert!(awaited.contains("loaded again after a failure (down)"), "{awaited}");
    // An attempt that has its credentials waits for something else.
    source.does(Does::Unlimited);
    let attempt = Attempt::default();
    attempt.run(async { assert!(cache.awaited().await.is_ok()) }).await;
    assert_eq!(attempt.awaited_credentials(), None);
}

#[tokio::test(start_paused = true)]
async fn debug_output_holds_no_secret() {
    let (cache, _) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    let shown = format!("{cache:?}");
    assert!(shown.contains("Held"), "{shown}");
    assert!(!shown.contains("token-1") && !shown.contains("\"secret\""), "{shown}");
}

#[tokio::test(start_paused = true)]
async fn a_call_starts_no_load_when_another_ended_since_it_looked() {
    // Between `at_hand()` and `join()` a call holds no lock: with other threads, a load may end there.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
    assert!(cache.at_hand().is_none());
    assert_eq!(call(&cache).await.0, ok(1));
    assert!(cache.join(true, None).is_none(), "the first credentials came");
    // The same after a refusal, whose load brought others.
    let first = held(&cache);
    assert!(cache.refused(first) && cache.at_hand().is_none());
    assert_eq!(call(&cache).await.0, ok(2));
    assert!(cache.join(true, None).is_none(), "the refused ones were replaced");
    assert!(cache.refused(first), "a refusal of the old ones that comes late");
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
    // And in the background: two calls see that the time has come, and one load is over at once.
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await.0, ok(2));
    assert!(cache.join(false, None).is_none(), "they were renewed");
    sleep(SECOND).await;
    assert_eq!((call(&cache).await.0, source.loads()), (ok(3), 3));
}

#[tokio::test(start_paused = true)]
async fn a_load_that_failed_since_a_call_looked_is_not_followed_by_another_at_once() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    advance(50 * MINUTE).await;
    // Two calls see that the time has come, and the load of the first is over before the second asks.
    assert_eq!(call(&cache).await.0, ok(1));
    sleep(Duration::from_millis(1)).await;
    assert!(cache.join(false, None).is_none(), "the source rests first");
    assert_eq!(source.loads(), 2);
    // A load that waits in the background would hold up a call that needs credentials.
    assert!(cache.0.state.lock().load.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_refusal_while_credentials_are_renewed_waits_for_that_load() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
    assert_eq!(call(&cache).await.0, ok(1));
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await, (ok(1), Duration::ZERO), "a load runs in the background");
    let first = held(&cache);
    assert!(cache.refused(first) && cache.refused(first));
    assert_eq!(call(&cache).await.0, ok(2));
    assert!(cache.refused(first), "late, of credentials already replaced");
    assert_eq!((call(&cache).await, source.loads()), ((ok(2), Duration::ZERO), 2));
}

// The same race with real threads, which lost it about once in 1,000 clients.
#[test]
fn calls_of_several_threads_share_the_load_that_ends_as_they_come() {
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_time().build().unwrap();
    let mut twice = 0;
    for _ in 0..2_000 {
        let (cache, source) = cache(Does::Unlimited);
        runtime.block_on(async {
            let calls: Vec<_> = (0..8)
                .map(|_| {
                    let cache = cache.clone();
                    tokio::spawn(async move { cache.awaited().await.is_ok() })
                })
                .collect();
            for call in calls {
                assert!(call.await.unwrap());
            }
        });
        twice += usize::from(source.loads() != 1);
    }
    assert_eq!(twice, 0, "of 2000");
}

/// The events since the last look: their kinds and messages.
fn events(cache: &Cache) -> Vec<(&'static str, String)> {
    cache.0.events.drain(1_000).into_iter().map(|event| (event.kind.as_str(), event.message)).collect()
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_reported_once_a_minute_while_calls_go_on_and_so_is_its_end() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    advance(40 * MINUTE).await;
    assert!(events(&cache).is_empty());
    source.does(Does::Fails);
    advance(8 * MINUTE).await;
    let (keys, _) = use_for(&cache, 10 * MINUTE).await;
    assert_eq!(keys, [ok(1)]);
    let outage = cache.0.events.drain(1_000);
    assert!((8..=11).contains(&outage.len()), "{outage:?}");
    assert!(source.loads() > 14);
    let first = &outage[0];
    assert_eq!(first.kind, EventKind::CredentialsRenewalFailed);
    let left: Vec<u64> = outage.iter().map(|event| event.fields[1].1.parse().unwrap()).collect();
    assert!((660..=720).contains(&left[0]) && left.is_sorted_by(|one, next| one >= &(next + 60)), "{left:?}");
    let said = format!("calls go on with those in hand, which expire in {} s: down", left[0]);
    assert!(first.message.ends_with(&said), "{first:?}");
    assert_eq!(first.fields[2], ("failures", "1".to_owned()));
    assert_eq!(first.fields[3], ("error", "down".to_owned()));
    // Once they have expired, calls fail and say why: nothing goes on.
    advance(2 * MINUTE).await;
    assert_eq!(use_for(&cache, 5 * MINUTE).await.0, [down()]);
    assert!(events(&cache).is_empty());
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    use_for(&cache, 10 * SECOND).await;
    let end = events(&cache);
    assert!(matches!(&end[..], [("credentials.recovered", message)] if message.contains("renewed again")), "{end:?}");
    // What nobody was told of has no end to report, and a renewal that works says nothing.
    advance(50 * MINUTE).await;
    use_for(&cache, 10 * SECOND).await;
    assert!(events(&cache).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_storm_of_refusals_during_an_outage_is_one_report_a_minute() {
    let (cache, source) = cache(Does::Unlimited);
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    source.loads();
    let refused = held(&cache);
    let end = Instant::now() + 5 * MINUTE;
    while Instant::now() < end {
        cache.refused(refused);
        assert_eq!(retry(&cache, refused).await.0, down());
    }
    assert!(source.loads() > 100);
    let said = events(&cache);
    assert!((5..=6).contains(&said.len()), "{said:?}");
    assert!(said.iter().all(|(_, message)| message.contains("which DynamoDB refused: down")), "{said:?}");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_never_had_credentials_reports_none_as_going_on() {
    let (cache, _) = cache(Does::Fails);
    use_for(&cache, MINUTE).await;
    assert!(events(&cache).is_empty());
}

#[tokio::test(start_paused = true)]
async fn expired_credentials_end_no_outage() {
    let (cache, source) = cache(Does::Gives(10 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Expired);
    use_for(&cache, 15 * MINUTE).await;
    let said = events(&cache);
    assert!(!said.is_empty() && said.iter().all(|(kind, _)| *kind == "credentials.renewal_failed"), "{said:?}");
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    use_for(&cache, MINUTE).await;
    assert_eq!(events(&cache).len(), 1, "the end, once there are good ones");
}

#[tokio::test(start_paused = true)]
async fn a_load_that_hangs_after_a_failure_reports_no_quote_of_that() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    advance(50 * MINUTE).await;
    source.does(Does::Quotes);
    use_for(&cache, 2 * SECOND).await;
    source.does(Does::Hangs);
    use_for(&cache, 5 * MINUTE).await;
    let said = events(&cache);
    assert!(said[0].1.ends_with(": STS answered 403"), "{said:?}");
    assert!(said.len() > 2 && said[1].1.contains(": not loaded within 30 seconds: the source of"), "{said:?}");
}
