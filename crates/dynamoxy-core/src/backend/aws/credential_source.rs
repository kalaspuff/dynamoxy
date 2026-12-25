//! The AWS credential chain as a [`Source`] of credentials: the SDK's providers, what became of
//! their requests, and what a failure means.

use std::error::Error as StdError;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use aws_config::meta::ProviderChainError;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, error::CredentialsError};
use aws_sdk_dynamodb::config::{HttpClient, Region, RuntimeComponents, SharedHttpClient};
use aws_sdk_dynamodb::error::ProvideErrorMetadata;
use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
use aws_sdk_sts::operation::assume_role::AssumeRoleError;
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use aws_smithy_runtime_api::client::http::{
    HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::credentials::{LoadFailure, Source};
use super::errors::{cause, failed_to_connect};
use super::identity::{Basis, Environment, Keeper};

/// The limit of one request to STS or SSO, which the SDK sends up to three times: it has none of
/// its own for a service that accepts the connection and never answers. (The requests to the
/// container endpoint and the instance metadata service have the SDK's limits.)
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(6);

/// A service that a provider asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    InstanceMetadata,
    Container,
    Sts,
    Sso,
}

impl Service {
    /// The service that `request` is for: by its path and method, as the hosts can be configured.
    fn of(request: &HttpRequest) -> Self {
        let path = path_of(request.uri());
        if path.starts_with("/latest/") {
            Self::InstanceMetadata
        } else if path.starts_with("/federation/") || path == "/token" {
            Self::Sso
        } else if request.method() == "POST" {
            Self::Sts
        } else {
            Self::Container
        }
    }

    fn describe(self) -> &'static str {
        match self {
            Self::InstanceMetadata => "the EC2 instance metadata service",
            Self::Container => "the container credentials endpoint",
            Self::Sts => "AWS STS",
            Self::Sso => "AWS IAM Identity Center (SSO)",
        }
    }
}

/// The authority of a URL, without a user and password in it.
fn authority_of(uri: &str) -> &str {
    let rest = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority.rsplit_once('@').map_or(authority, |(_, host)| host)
}

fn path_of(uri: &str) -> &str {
    let rest = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    rest.find('/').map_or("/", |at| rest[at..].split('?').next().unwrap_or_default())
}

/// Whether a request for `uri` never goes through a proxy: the addresses of the metadata services
/// (link-local, and EC2's and EKS's in IPv6) and this host's own, which mean another machine to a proxy.
fn is_local(uri: &str) -> bool {
    let authority = authority_of(uri);
    let host = match authority.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or_default(),
        None => authority.split(':').next().unwrap_or_default(),
    };
    match host.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(address)) => address.is_loopback() || address.is_link_local(),
        Ok(std::net::IpAddr::V6(address)) => {
            address.is_loopback() || matches!(address.segments(), [0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23 | 0x254])
        }
        Err(_) => host.eq_ignore_ascii_case("localhost"),
    }
}

#[derive(Clone, Debug)]
enum Answer {
    /// None yet, since then.
    Awaited(Instant),
    Status(u16),
    /// None came: what happened.
    Failed(String),
}

#[derive(Clone, Debug)]
struct Asked {
    service: Service,
    host: String,
    answer: Answer,
    /// It asked for a new SSO access token, and is to blame for the refusal of the old one.
    renews: bool,
}

impl Answer {
    /// Whether another load may be answered better: the service was away, or busy.
    fn passes(&self) -> bool {
        match self {
            Self::Awaited(_) | Self::Failed(_) => true,
            Self::Status(status) => *status >= 500 || matches!(status, 408 | 429),
        }
    }
}

impl Asked {
    fn describe(&self) -> String {
        format!("{} at {}", self.service.describe(), self.host)
    }
}

/// The last request of a load, for its messages: which service was asked, and what became of it. Never
/// a path, a header or a body, which may hold secrets.
#[derive(Clone, Debug, Default)]
pub struct Exchange(Arc<Mutex<Trail>>);

#[derive(Debug, Default)]
struct Trail {
    asked: Option<Asked>,
    /// The request for a new SSO access token, when its service was away. The SDK then goes on with the
    /// expired one, which is refused as if the session had ended.
    refresh: Option<Asked>,
    /// Why the load before this one failed.
    earlier: Option<String>,
}

impl Exchange {
    /// Of a load that follows one that failed for `earlier`.
    pub fn after(earlier: Option<String>) -> Self {
        Self(Arc::new(Mutex::new(Trail { earlier, ..Trail::default() })))
    }

    /// The request that a failed load is explained with: the last one, or the one that made it fail.
    fn asked(&self) -> Option<Asked> {
        let trail = self.0.lock();
        // Only the portal's refusal of the token: any other answer is about something else.
        let is_of_the_token =
            |asked: &Asked| asked.service == Service::Sso && matches!(asked.answer, Answer::Status(401));
        let refused = trail.asked.as_ref().is_some_and(is_of_the_token);
        trail.refresh.as_ref().filter(|_| refused).or(trail.asked.as_ref()).cloned()
    }

    fn set(&self, service: Service, host: &str, answer: Answer) {
        self.0.lock().asked = Some(Asked { service, host: host.to_owned(), answer, renews: false });
    }

    /// The last request asked for an SSO access token.
    fn refreshed(&self) {
        let mut trail = self.0.lock();
        let away = trail.asked.as_ref().filter(|asked| asked.answer.passes());
        trail.refresh = away.map(|asked| Asked { renews: true, ..asked.clone() });
    }

    /// Says what the load is waiting for, or why it is needed: may quote the failure before.
    pub fn awaited(&self) -> String {
        self.waiting(true)
    }

    /// The same without the failure before, for events.
    pub fn awaited_unquoted(&self) -> String {
        self.waiting(false)
    }

    fn waiting(&self, quoting: bool) -> String {
        let trail = self.0.lock();
        match (&trail.asked, trail.earlier.as_ref().filter(|_| quoting)) {
            (Some(asked @ Asked { answer: Answer::Awaited(since), .. }), _) => {
                format!("{} has not answered for {:.1} seconds", asked.describe(), since.elapsed().as_secs_f64())
            }
            (_, Some(earlier)) => format!("they are loaded again after a failure ({earlier})"),
            (Some(Asked { answer: Answer::Status(200..=299), .. }), None) | (None, None) => {
                "the source of the credentials (a file, or a profile's credential_process) has not answered".to_owned()
            }
            (Some(asked), None) => format!("{} is asked again after a failure", asked.describe()),
        }
    }
}

/// The HTTP client of the SDK's credential providers: tells an [`Exchange`] of every request, and
/// sends those for metadata services and this host past the proxy ([`is_local`]).
#[derive(Clone, Debug)]
pub struct ProviderHttp {
    proxied: SharedHttpClient,
    direct: SharedHttpClient,
    exchange: Exchange,
}

impl ProviderHttp {
    /// `proxied` uses the environment's proxies, `direct` none.
    pub fn new(proxied: SharedHttpClient, direct: SharedHttpClient) -> Self {
        Self { proxied, direct, exchange: Exchange::default() }
    }
}

impl HttpClient for ProviderHttp {
    fn http_connector(&self, settings: &HttpConnectorSettings, components: &RuntimeComponents) -> SharedHttpConnector {
        SharedHttpConnector::new(ProviderConnector {
            http: self.clone(),
            settings: settings.clone(),
            components: components.clone(),
        })
    }
}

#[derive(Debug)]
struct ProviderConnector {
    http: ProviderHttp,
    settings: HttpConnectorSettings,
    components: RuntimeComponents,
}

impl HttpConnector for ProviderConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let service = Service::of(&request);
        let renews = service == Service::Sso && path_of(request.uri()) == "/token";
        let host = authority_of(request.uri()).to_owned();
        let client = if is_local(request.uri()) { &self.http.direct } else { &self.http.proxied };
        let connector = client.http_connector(&self.settings, &self.components);
        let exchange = self.http.exchange.clone();
        let told = move |exchange: &Exchange, answer: Answer| {
            exchange.set(service, &host, answer);
            if renews {
                exchange.refreshed();
            }
        };
        // Before the answer too: the SDK drops a request that takes too long.
        told(&exchange, Answer::Awaited(Instant::now()));
        HttpConnectorFuture::new(async move {
            let result = connector.call(request).await;
            let answer = match &result {
                Ok(response) => Answer::Status(response.status().as_u16()),
                Err(error) if error.is_timeout() => Answer::Failed("did not answer in time".to_owned()),
                Err(error) if failed_to_connect(error) => {
                    Answer::Failed(format!("could not be reached: {}", cause(error)))
                }
                Err(error) => Answer::Failed(format!("did not answer: {}", cause(error))),
            };
            told(&exchange, answer);
            result
        })
    }
}

/// The SDK's default chain: environment, profile, web identity, container, instance metadata. For a client
/// that stays who it is ([`super::identity`]).
#[derive(Debug)]
pub struct Chain {
    pub environment: Environment,
    pub identity: Keeper,
    pub region: Option<Region>,
    pub profile: Option<String>,
    pub http: ProviderHttp,
}

#[async_trait]
impl Source for Chain {
    // Each load builds the chain anew, since the SDK's keeps what it read at first: the profile files
    // (keys that a tool renews in them were never seen), and, in aws-config 1.13, a failure to use
    // them. With a `profile=` that does not exist, its first load goes on to the next source, and
    // every later one fails with "initialization error already taken"
    // (`profile::cell::ErrorTakingOnceCell`), so a role's credentials were never renewed.
    async fn load(&self, exchange: &Exchange, worked: bool) -> Result<Credentials, LoadFailure> {
        let basis = Basis::read(&self.environment, self.profile.as_deref()).await;
        let http = ProviderHttp { exchange: exchange.clone(), ..self.http.clone() };
        let mut loader = aws_config::defaults(super::behavior_version())
            .retry_config(RetryConfig::standard())
            .timeout_config(TimeoutConfig::builder().operation_attempt_timeout(ATTEMPT_TIMEOUT).build())
            .http_client(http)
            .env(self.environment.env())
            .profile_files(basis.files.files());
        if let Some(region) = &self.region {
            loader = loader.region(region.clone());
        }
        if let Some(profile) = &self.profile {
            loader = loader.profile_name(profile);
        }
        let shared = loader.load().await;
        let Some(provider) = shared.credentials_provider() else {
            return Err(LoadFailure::new(NONE, false));
        };
        // A hanging `credential_process` is left running when the load is given up: the SDK does not
        // kill it (aws-config 1.13, `credential_process.rs`: no `kill_on_drop`), and does not tell
        // its process id.
        let loaded = provider.provide_credentials().await;
        let credentials = loaded.map_err(|error| explain(&error, exchange.asked().as_ref(), worked))?;
        self.identity.check(&credentials, basis)?;
        Ok(credentials)
    }
}

const NONE: &str = "no source provides any: neither the environment variables, nor a profile of the shared AWS \
                    files, nor a web identity, container or EC2 instance role (configure one and create a new \
                    client, or pass credentials=)";

/// The errors of `error`'s chain, itself first.
fn chain<'a>(error: &'a (dyn StdError + 'static)) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |error: &&'a (dyn StdError + 'static)| StdError::source(*error))
}

/// Code and message of an error that STS or SSO answered with.
fn answered(error: &(dyn StdError + 'static)) -> Option<(String, String)> {
    fn details(error: &impl ProvideErrorMetadata) -> (String, String) {
        (error.code().unwrap_or_default().to_owned(), error.message().unwrap_or_default().to_owned())
    }
    chain(error).find_map(|error| {
        error
            .downcast_ref::<AssumeRoleError>()
            .map(details)
            .or_else(|| error.downcast_ref::<AssumeRoleWithWebIdentityError>().map(details))
            .or_else(|| error.downcast_ref::<GetRoleCredentialsError>().map(details))
    })
}

/// Whether the message of an STS or SSO error with this code may be shown: it names users, roles and
/// times. Others quote the request (a signature error the signed headers, with the session token).
fn is_quotable(code: &str) -> bool {
    ["AccessDenied", "ExpiredToken", "InvalidIdentityToken", "IDPRejectedClaim", "RegionDisabled"]
        .iter()
        .any(|known| code.starts_with(known))
}

/// What a failure of the chain means, in dynamoxy's words. `asked` is the last request of the load.
///
/// A source that did not answer, or failed (5xx, throttling), may answer the next load. One that
/// refused (another 4xx) or that is not configured will not. What cannot be told (a
/// `credential_process` that failed, a file that cannot be read) counts as transient once the
/// chain has `worked`.
fn explain(error: &CredentialsError, asked: Option<&Asked>, worked: bool) -> LoadFailure {
    let failure = LoadFailure::new::<String>;
    let texts: Vec<String> = chain(error).map(ToString::to_string).collect();
    let says = |phrase: &str| texts.iter().find(|text| text.contains(phrase));

    if matches!(error, CredentialsError::CredentialsNotLoaded(_)) {
        let mut message = NONE.to_owned();
        let attempts = chain(error).find_map(|error| error.downcast_ref::<ProviderChainError<CredentialsError>>());
        let texts = attempts.map(ToString::to_string).unwrap_or_default();
        if let Some(problem) = texts.lines().find_map(|line| line.trim().strip_prefix("Profile: ")?.split_once(": "))
            && problem.1.contains("was not defined")
        {
            message = format!("{message}; {}", shortened(problem.1));
        }
        if let Some(asked @ Asked { answer: Answer::Failed(what), .. }) = asked {
            message = format!("{message}; {} {what}", asked.describe());
        }
        return failure(message, worked);
    }
    let away = asked.is_some_and(|asked| asked.answer.passes());
    // Without an sso-session, a missing token is only a file that cannot be read, named by its path.
    if !away && (says("SSO token").is_some() || says(".aws/sso/cache").is_some()) {
        return failure(
            "the SSO session of the profile has expired, or there is none: run `aws sso login`".into(),
            false,
        );
    }
    if says("cached Login token").is_some() {
        return failure(
            "the login session of the profile has expired, or there is none: run `aws login`".into(),
            false,
        );
    }
    if let Some(text) = says("ProfileFile provider could not be built: ") {
        let problem = text.rsplit("could not be built: ").next().unwrap_or_default();
        // A tool may be writing the file: transient, if it was fine before.
        let what = "the AWS profile cannot be used";
        return failure(format!("{what}: {}", shortened(problem)), worked).without_quotes(what);
    }
    if says("ECS provider").is_some() {
        return failure(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI (or _RELATIVE_URI) cannot be used: it must be an https:// URL, or an \
             http:// one of this host or of the ECS or EKS container endpoint"
                .into(),
            false,
        );
    }
    if says("auth token could not be used").is_some() {
        return failure(
            "the container authorization token (AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE or _TOKEN) is not a valid \
             header value: it may end in a line break"
                .into(),
            false,
        );
    }
    if let Some(text) = says("external process") {
        let status = text
            .split_once("exited with code ")
            .and_then(|(_, rest)| rest.split_once(". Stderr"))
            .map(|(status, _)| format!("it ended with {status}"));
        let what = status.unwrap_or_else(|| {
            if text.contains("could not parse") || text.contains("could not decode") {
                "it printed something else than credentials".to_owned()
            } else {
                "it could not be started".to_owned()
            }
        });
        return failure(
            format!(
                "the profile's credential_process failed: {what} (its output is left out here, as it may hold \
                 secrets: run the command to see it)"
            ),
            worked,
        );
    }
    if let Some(asked) = asked {
        let service = asked.describe();
        match &asked.answer {
            Answer::Awaited(_) => return failure(format!("{service} did not answer in time"), true),
            Answer::Failed(what) => return failure(format!("{service} {what}"), true),
            Answer::Status(status) => {
                // The error is about the last request, which this one made fail.
                let (code, text) = if asked.renews { None } else { answered(error) }.unwrap_or_default();
                let transient = asked.answer.passes()
                    || code.contains("Throttl")
                    || code.contains("TooManyRequests")
                    || code == "IDPCommunicationError";
                if *status >= 300 {
                    let answered = format!("{service} answered {status}");
                    let mut message = answered.clone();
                    if !code.is_empty() {
                        message = format!("{message} {code}");
                    }
                    if is_quotable(&code) && !text.is_empty() {
                        message = format!("{message}: {}", shortened(&text));
                    }
                    let hint = if asked.service == Service::Sso && !transient {
                        " (the SSO session may have ended: run `aws sso login`)"
                    } else {
                        ""
                    };
                    return failure(format!("{message}{hint}"), transient).without_quotes(format!("{answered}{hint}"));
                }
                if texts.iter().any(|text| text.contains("AssumeRoleUnauthorizedAccess")) {
                    return failure(
                        "the role of the EC2 instance profile cannot be assumed: does it trust ec2.amazonaws.com?"
                            .into(),
                        false,
                    );
                }
            }
        }
    }
    if let Some(problem) = chain(error).find_map(|error| error.downcast_ref::<std::io::Error>()) {
        return failure(
            format!(
                "a file with a token of the credential source cannot be read ({}): see AWS_WEB_IDENTITY_TOKEN_FILE, \
                 AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE, or web_identity_token_file of the profile",
                problem.kind()
            ),
            worked,
        );
    }
    match asked {
        Some(asked) => failure(format!("{} answered something else than credentials", asked.describe()), worked),
        None => failure("the source of the credentials is not configured properly".into(), worked),
    }
}

/// The first line of `text`, of at most 300 characters.
fn shortened(text: &str) -> String {
    text.lines().next().unwrap_or_default().chars().take(300).collect()
}

#[cfg(test)]
mod tests {
    use aws_sdk_dynamodb::error::ErrorMetadata;

    use super::*;

    #[test]
    fn a_refusal_is_quoted_only_when_its_text_holds_no_secret() {
        let explained = |service, status, code: &str, text: &str| {
            let metadata = ErrorMetadata::builder().code(code).message(text).build();
            let error = CredentialsError::provider_error(AssumeRoleError::generic(metadata));
            let asked = Asked { service, host: "sts".into(), answer: Answer::Status(status), renews: false };
            let failure = explain(&error, Some(&asked), false);
            (failure.message, failure.transient)
        };
        let (message, transient) = explained(Service::Sts, 403, "AccessDenied", "User: ada may not assume it");
        assert!(message.ends_with("answered 403 AccessDenied: User: ada may not assume it"), "{message}");
        assert!(!transient, "it will refuse the next load too");
        // The text of a signature error is the request, with its session token.
        let quoted = "The canonical string should have been x-amz-security-token:hidden";
        let (message, transient) = explained(Service::Sts, 403, "SignatureDoesNotMatch", quoted);
        assert!(message.ends_with("answered 403 SignatureDoesNotMatch"), "{message}");
        assert!(!transient);
        assert!(explained(Service::Sts, 403, "ExpiredToken", "").0.ends_with("answered 403 ExpiredToken"));
        // A service that is busy may answer the next load, whatever its status.
        for (service, status, code) in [
            (Service::Sts, 400, "Throttling"),
            (Service::Sts, 400, "IDPCommunicationError"),
            (Service::Sso, 400, "TooManyRequestsException"),
            (Service::Sso, 500, "InternalFailure"),
        ] {
            let (message, transient) = explained(service, status, code, "");
            assert!(transient && !message.contains("aws sso login"), "{message}");
        }
        let (message, transient) = explained(Service::Sso, 401, "UnauthorizedException", "Session token not found");
        assert!(message.ends_with("(the SSO session may have ended: run `aws sso login`)") && !transient, "{message}");
        assert!(!explained(Service::Sts, 401, "Unauthorized", "").0.contains("aws sso login"));
    }

    #[test]
    fn addresses_of_this_host_and_of_metadata_services_need_no_proxy() {
        for uri in [
            "http://127.0.0.1:8080/token",
            "http://localhost/x",
            "http://169.254.169.254/latest/",
            "http://169.254.170.2/v2",
            "http://[::1]:80/x",
            "http://[fd00:ec2::254]/latest/",
            "http://[fd00:ec2::23]/v1/credentials",
        ] {
            assert!(is_local(uri), "{uri}");
        }
        for uri in ["https://sts.amazonaws.com/", "http://10.0.0.1/", "http://[fd00:ec2::1]/", "http://[2001:db8::1]/"]
        {
            assert!(!is_local(uri), "{uri}");
        }
    }

    #[test]
    fn only_a_refused_token_is_blamed_on_the_service_that_did_not_renew_it() {
        let blamed = |answer, after: Service, status| {
            let exchange = Exchange::default();
            exchange.set(Service::Sso, "oidc", answer);
            exchange.refreshed();
            exchange.set(after, "after", Answer::Status(status));
            exchange.asked().unwrap().host
        };
        let down = || Answer::Status(500);
        assert_eq!(blamed(down(), Service::Sso, 401), "oidc");
        assert_eq!(blamed(Answer::Failed("closed".into()), Service::Sso, 401), "oidc");
        // The token was still valid, and what follows failed for a reason of its own.
        assert_eq!(blamed(down(), Service::Sso, 403), "after");
        assert_eq!(blamed(down(), Service::Sso, 200), "after");
        assert_eq!(blamed(down(), Service::Sts, 403), "after");
        // The token service refused: the session has ended.
        assert_eq!(blamed(Answer::Status(400), Service::Sso, 401), "after");
    }
}
