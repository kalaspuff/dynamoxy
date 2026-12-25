//! Who a client is: the rule of ADR 0063 that a renewal changes the credentials of a client, and never
//! its identity.
//!
//! The environment says who a client is, so it is read once, as the client connects ([`Environment`]). The
//! contents of files and the answers of services are what a renewal is for, so each load reads them anew
//! ([`Files`]); what they say about the identity ([`Described`], the link of the chain, the account) must be
//! what it was for the first credentials ([`Keeper::check`]).

use std::collections::HashMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};

use aws_credential_types::Credentials;
use aws_credential_types::credential_feature::AwsCredentialFeature;
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_runtime::fs_util::{Os, home_dir};
use aws_types::os_shim_internal::{Env, Fs};
use parking_lot::Mutex;

use super::credentials::LoadFailure;

/// The variables besides `AWS_*` that the SDK reads: where the home directory is, and the old name of
/// the secret key.
const OTHERS: [&str; 5] = ["HOME", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "SECRET_ACCESS_KEY"];

/// The variables that a `credential_process`, which inherits the environment, may take its identity from.
const OF_A_COMMAND: [&str; 13] = [
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_EC2_METADATA_DISABLED",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
    "HOME",
    "USERPROFILE",
];

/// The same, whose values must not be seen in a list of processes: keys, and addresses that may hold one.
const SECRETS_OF_A_COMMAND: [&str; 6] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
];

/// The settings of a profile that say whose credentials it gives. Not its keys, which tools renew in
/// place, nor what such tools write next to them.
const OF_A_PROFILE: [&str; 12] = [
    "role_arn",
    "role_session_name",
    "external_id",
    "source_profile",
    "credential_source",
    "web_identity_token_file",
    "credential_process",
    "login_session",
    "sso_session",
    "sso_account_id",
    "sso_role_name",
    "sso_start_url",
];

/// The settings of a profile that say where the instance metadata service is.
const OF_METADATA: [&str; 2] = ["ec2_metadata_service_endpoint", "ec2_metadata_service_endpoint_mode"];

/// The environment as it was when the client connected: what the SDK reads of it.
#[derive(Clone)]
pub struct Environment(Env);

impl fmt::Debug for Environment {
    // Not the values, which hold keys.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Environment")
    }
}

impl Environment {
    pub fn now() -> Self {
        let read = std::env::vars_os().filter_map(|(name, value)| {
            // Windows' names are the same in any case.
            let name = name.into_string().ok()?;
            let name = if cfg!(windows) { name.to_ascii_uppercase() } else { name };
            // A value that is no text is kept as one that is wrong: left out, the chain would go on.
            (name.starts_with("AWS_") || OTHERS.contains(&name.as_str()))
                .then(|| (name, value.to_string_lossy().into_owned()))
        });
        Self(Env::from(read.collect::<HashMap<_, _>>()))
    }

    /// For the SDK's configuration.
    pub fn env(&self) -> Env {
        self.0.clone()
    }

    fn differs(&self, other: &Self, name: &str) -> bool {
        self.0.get(name).ok() != other.0.get(name).ok()
    }

    /// Whether a command sees the same in both.
    fn is_same_for_commands(&self, other: &Self) -> bool {
        !OF_A_COMMAND.iter().chain(&SECRETS_OF_A_COMMAND).any(|name| self.differs(other, name))
    }

    /// What a shell runs before a command, for the command to see this environment instead of `now`: empty
    /// when they are the same. `None` when it cannot be said on a command line, on Windows never: `cmd.exe`
    /// expands the `%VARIABLES%` of a line before it runs any of it, and has no quotes for every value.
    fn restored_from(&self, now: &Self) -> Option<String> {
        let mut line = String::new();
        for name in OF_A_COMMAND.iter().chain(&SECRETS_OF_A_COMMAND).filter(|name| self.differs(now, name)) {
            if cfg!(windows) {
                return None;
            }
            line.push_str(&match self.0.get(name) {
                Ok(_) if SECRETS_OF_A_COMMAND.contains(name) => return None,
                Ok(value) => assignment(name, &value)?,
                Err(_) => format!("unset {name};"),
            });
        }
        Some(line)
    }
}

/// A shell's assignment of `value` to a variable of the environment, which takes every character as it is.
/// `None` for a value that cannot be written so.
fn assignment(name: &str, value: &str) -> Option<String> {
    // What would end the line of the profile's file, or be a comment there; and what was no text.
    let comment = value.split([' ', '\t']).skip(1).any(|word| word.starts_with(['#', ';']));
    let quoted = || format!("export {name}='{}';", value.replace('\'', r"'\''"));
    (!comment && !value.contains(['\n', '\r', char::REPLACEMENT_CHARACTER])).then(quoted)
}

/// The profile files as one load reads them: once, so that the SDK takes its credentials from the same
/// text that [`Described`] is about.
pub struct Files {
    config: String,
    credentials: String,
}

impl Files {
    pub async fn read(environment: &Environment) -> Self {
        let read = async |variable: &str, default: &str| {
            let path = environment.0.get(variable).unwrap_or_else(|_| default.to_owned());
            // As the SDK does: a file that cannot be read is an empty one.
            let contents = Fs::real().read_to_end(in_home(&path, &environment.0)).await.unwrap_or_default();
            String::from_utf8(contents).unwrap_or_default()
        };
        Self {
            config: read("AWS_CONFIG_FILE", "~/.aws/config").await,
            credentials: read("AWS_SHARED_CREDENTIALS_FILE", "~/.aws/credentials").await,
        }
    }

    /// For the SDK's configuration.
    pub fn files(&self) -> EnvConfigFiles {
        EnvConfigFiles::builder()
            .with_contents(EnvConfigFileKind::Config, &self.config)
            .with_contents(EnvConfigFileKind::Credentials, &self.credentials)
            .build()
    }

    /// Has the shell that runs a `credential_process` give it `environment` instead of `now`. Changes nothing
    /// when a command sees the same in both. Whether that can be done.
    fn restore(&mut self, environment: &Environment, now: &Environment) -> bool {
        let line = environment.restored_from(now);
        if let Some(line) = line.as_deref().filter(|line| !line.is_empty()) {
            self.run_before_commands(line);
        }
        line.is_some()
    }

    fn run_before_commands(&mut self, line: &str) {
        for contents in [&mut self.config, &mut self.credentials] {
            let lines = contents.lines().map(|text| match text.split_once('=') {
                Some((name, command)) if name.trim_end().eq_ignore_ascii_case("credential_process") => {
                    format!("{name}={line}{}\n", command.trim_start())
                }
                _ => format!("{text}\n"),
            });
            *contents = lines.collect();
        }
    }
}

/// `path` with a `~` at its start replaced by the home directory, as the SDK does.
fn in_home(path: &str, env: &Env) -> PathBuf {
    let mut parts = Path::new(path).components();
    match (parts.next(), home_dir(env, Os::real())) {
        (Some(Component::Normal(first)), Some(home)) if first == "~" => {
            let mut path = PathBuf::from(home);
            path.extend(parts);
            path
        }
        _ => path.into(),
    }
}

/// A link of the SDK's chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Environment,
    Profile,
    WebIdentity,
    Container,
    Instance,
}

impl Link {
    /// The one that `credentials` came from, by the marks that the SDK's providers leave for the user
    /// agent.
    fn of(credentials: &Credentials) -> Option<Self> {
        let marks = credentials.get_property::<Vec<AwsCredentialFeature>>()?;
        // The profile's first: its credentials have the marks of the providers it uses, too.
        [
            (AwsCredentialFeature::CredentialsProfile, Self::Profile),
            (AwsCredentialFeature::CredentialsEnvVars, Self::Environment),
            (AwsCredentialFeature::CredentialsProfileStsWebIdToken, Self::WebIdentity),
            (AwsCredentialFeature::CredentialsHttp, Self::Container),
            (AwsCredentialFeature::CredentialsImds, Self::Instance),
        ]
        .into_iter()
        .find_map(|(mark, link)| marks.contains(&mark).then_some(link))
    }

    /// For fields of events.
    fn name(self) -> &'static str {
        match self {
            Self::Environment => "environment",
            Self::Profile => "profile",
            Self::WebIdentity => "web_identity",
            Self::Container => "container",
            Self::Instance => "instance",
        }
    }

    fn describe(self) -> &'static str {
        match self {
            Self::Environment => "the environment variables",
            Self::Profile => "the AWS profile",
            Self::WebIdentity => "the web identity token",
            Self::Container => "the container credentials endpoint",
            Self::Instance => "the EC2 instance metadata service",
        }
    }
}

/// Which source of the chain `credentials` came from.
pub fn source_of(credentials: &Credentials) -> &'static str {
    Link::of(credentials).map_or("unknown", Link::name)
}

/// What the profile files say about the identity.
pub struct Described {
    /// The settings of the profile, and of those it takes its credentials from (`None`: the files
    /// make no sense).
    profile: Option<Vec<String>>,
    metadata: Vec<String>,
}

impl Described {
    /// Of the profile that `selected` names, else the environment.
    async fn by(files: &Files, environment: &Environment, selected: Option<&str>) -> Self {
        let selected = selected.map(|name| name.to_owned().into());
        let set = aws_config::profile::load(&Fs::real(), &environment.0, &files.files(), selected).await;
        let mut metadata = Vec::new();
        let profile = set.ok().map(|set| {
            let first = set.get_profile(set.selected_profile());
            metadata.extend(first.into_iter().flat_map(|profile| said(profile, &OF_METADATA)));
            described(&set)
        });
        Self { profile, metadata }
    }

    fn runs_a_command(&self) -> bool {
        self.profile.iter().flatten().any(|setting| setting.contains(".credential_process="))
    }
}

/// What one load goes by.
pub struct Basis {
    pub files: Files,
    described: Described,
    /// The environment as the load began.
    now: Environment,
    /// Whether commands can be run in the environment that the client connected in.
    commands: bool,
}

impl Basis {
    /// For a client that connected in `environment`, of the profile that `selected` names, if any.
    pub async fn read(environment: &Environment, selected: Option<&str>) -> Self {
        let mut files = Files::read(environment).await;
        let described = Described::by(&files, environment, selected).await;
        let now = Environment::now();
        let commands = files.restore(environment, &now);
        Self { files, described, now, commands }
    }
}

/// The settings `names` of a profile, each with its name.
fn said<'a>(profile: &'a aws_config::profile::Profile, names: &'a [&str]) -> impl Iterator<Item = String> + 'a {
    names.iter().filter_map(|name| Some(format!("{}.{name}={}", profile.name(), profile.get(name)?)))
}

/// Whose credentials the selected profile gives: follows `source_profile` as the SDK does.
fn described(set: &aws_config::profile::ProfileSet) -> Vec<String> {
    let mut settings = Vec::new();
    let mut names = vec![set.selected_profile()];
    while let Some(profile) = names.last().and_then(|name| set.get_profile(name)) {
        // The keys of a source profile come before its other settings, those of the first one after.
        if names.len() > 1 && profile.get("aws_access_key_id").is_some() {
            settings.push(format!("{}: keys", profile.name()));
            break;
        }
        settings.extend(said(profile, &OF_A_PROFILE));
        if let Some(session) = profile.get("sso_session").and_then(|name| set.sso_session(name)) {
            settings.extend(session.get("sso_start_url").map(|url| format!("sso-session.sso_start_url={url}")));
        }
        match profile.get("source_profile") {
            Some(next) if !names.contains(&next) => names.push(next),
            _ => break,
        }
    }
    settings
}

/// What the first credentials of a client said of who it is.
struct Known {
    link: Link,
    described: Described,
    account: Option<String>,
}

/// Keeps a client who it is.
#[derive(Default)]
pub struct Keeper(Mutex<Option<Known>>);

impl fmt::Debug for Keeper {
    // Not the settings: a command may hold a password.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Keeper")
    }
}

impl Keeper {
    /// Refuses `credentials` that may be somebody else's than the first ones: as if their source were
    /// away, so that the client goes on with those in hand.
    pub fn check(&self, credentials: &Credentials, basis: Basis) -> Result<(), LoadFailure> {
        const MEANT: &str =
            "They are not used, as they may be another identity's: create a new client if they are meant";
        let refuse = |what: String| Err(LoadFailure::new(format!("{what}. {MEANT}"), true));
        let Basis { described, now, commands, .. } = basis;
        // Without a mark, no provider of the chain: the SDK has another one.
        let Some(link) = Link::of(credentials) else {
            return refuse("the credentials came from an unknown source".to_owned());
        };
        // A command that ran while the environment changed may have seen either.
        if link == Link::Profile
            && described.runs_a_command()
            && !(commands && now.is_same_for_commands(&Environment::now()))
        {
            return refuse(
                "the profile's credential_process ran in another environment (AWS_PROFILE or the like) than the \
                 client connected in"
                    .to_owned(),
            );
        }
        let account = credentials.account_id().map(|account| account.as_str().to_owned());
        let mut known = self.0.lock();
        let Some(known) = &mut *known else {
            *known = Some(Known { link, described, account });
            return Ok(());
        };
        if known.link != link {
            return refuse(format!(
                "the client signs with credentials of {}, and new ones came from {}",
                known.link.describe(),
                link.describe()
            ));
        }
        if link == Link::Profile && known.described.profile != described.profile {
            return refuse(
                "the AWS profile says another identity (its role, source, SSO account or command) than when the \
                 client first used it"
                    .to_owned(),
            );
        }
        if link == Link::Instance && known.described.metadata != described.metadata {
            return refuse("the AWS profile names another instance metadata service than before".to_owned());
        }
        if let (Some(kept), Some(account)) = (&known.account, &account)
            && kept != account
        {
            return refuse("new credentials are of another AWS account than the client's".to_owned());
        }
        known.account = known.account.take().or(account);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn environment(variables: &[(&str, &str)]) -> Environment {
        Environment(Env::from_slice(variables))
    }

    async fn says(config: &str, credentials: &str) -> Vec<String> {
        let files = Files { config: config.into(), credentials: credentials.into() };
        Described::by(&files, &environment(&[]), Some("app")).await.profile.unwrap()
    }

    #[tokio::test]
    async fn a_profile_says_who_it_is_but_not_with_its_keys() {
        let role = "[profile app]\nrole_arn = r\nsource_profile = base\nregion = x\n[profile base]\n";
        let first = says(role, "[base]\naws_access_key_id = 1\naws_secret_access_key = 1\n").await;
        assert_eq!(first, ["app.role_arn=r", "app.source_profile=base", "base: keys"]);
        // Renewed in place, with what a tool notes next to them.
        let renewed = "[base]\naws_access_key_id = 2\naws_secret_access_key = 2\nexpires = soon\n";
        assert_eq!(says(&role.replace("= x", "= y"), renewed).await, first);
        // The settings of a source profile count when it has no keys, and nothing goes round for ever.
        for (config, last) in [
            (
                "[profile app]\nrole_arn = r\nsource_profile = base\n[profile base]\ncredential_process = c\n",
                "base.credential_process=c",
            ),
            (
                "[profile app]\nrole_arn = r\nsource_profile = b\n[profile b]\nrole_arn = s\nsource_profile = app\n",
                "b.source_profile=app",
            ),
            ("[profile app]\nrole_arn = r\nsource_profile = app\n", "app.source_profile=app"),
            ("[profile app]\nsso_session = s\n[sso-session s]\nsso_start_url = u\n", "sso-session.sso_start_url=u"),
        ] {
            assert_eq!(says(config, "").await.last().map(String::as_str), Some(last));
        }
        assert!(says("", "[app]\naws_access_key_id = 1\n").await.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_command_gets_the_environment_back() {
        let connected = environment(&[("AWS_PROFILE", "it's"), ("HOME", "/a"), ("AWS_REGION", "x")]);
        assert_eq!(connected.restored_from(&connected).as_deref(), Some(""));
        let now = environment(&[("AWS_PROFILE", "b"), ("HOME", "/a"), ("AWS_ACCESS_KEY_ID", "k")]);
        let line = connected.restored_from(&now).unwrap();
        assert_eq!(line, r"export AWS_PROFILE='it'\''s';unset AWS_ACCESS_KEY_ID;");
        // Every other variable that a command may take its identity from comes back.
        for name in OF_A_COMMAND {
            let line = environment(&[(name, "x")]).restored_from(&environment(&[(name, "y")])).unwrap();
            assert!(line.contains(name) && line.contains('x'), "{line}");
        }
        let mut files = Files {
            config: "[profile a]\nCredential_Process = run --it  # why\nregion = x".into(),
            credentials: String::new(),
        };
        files.run_before_commands("X;");
        assert_eq!(files.config, "[profile a]\nCredential_Process =X;run --it  # why\nregion = x\n");
        // What would be seen in a list of processes, or cut by the file's format.
        assert_eq!(now.restored_from(&connected), None);
        for name in SECRETS_OF_A_COMMAND {
            assert_eq!(environment(&[(name, "x")]).restored_from(&environment(&[(name, "y")])), None, "{name}");
        }
        assert_eq!(environment(&[("HOME", "/a #b")]).restored_from(&connected), None);
        assert_eq!(environment(&[("HOME", "/a\nb")]).restored_from(&connected), None);
    }

    /// What a `credential_process` that prints HOME prints, run as the SDK does: from the profile's file, by
    /// the shell.
    #[cfg(unix)]
    async fn printed(home: &str) -> Option<String> {
        let config = "[profile app]\ncredential_process = printf %s \"$HOME\"\n".to_owned();
        let mut files = Files { config, credentials: String::new() };
        if !files.restore(&environment(&[("HOME", home)]), &environment(&[("HOME", "/other")])) {
            return None;
        }
        let set = aws_config::profile::load(&Fs::real(), &environment(&[]).0, &files.files(), Some("app".into())).await;
        let set = set.unwrap();
        let command = set.get_profile("app").unwrap().get("credential_process").unwrap();
        let mut shell = std::process::Command::new("sh");
        let output = shell.args(["-c", command]).current_dir(std::env::temp_dir()).output().unwrap();
        assert!(output.stderr.is_empty(), "{home:?}: {output:?}");
        Some(String::from_utf8(output.stdout).unwrap())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn no_value_of_the_environment_runs_anything() {
        let nasty = [
            "",
            " ",
            "/a b",
            "  both  ",
            "-n",
            "--help",
            "-",
            "$HOME",
            "$(echo ran)",
            "`echo ran`",
            "${IFS}",
            "$'x'",
            "'",
            "''",
            "'; echo ran; '",
            "'\\''; echo ran; '\\''",
            "\"; echo ran; \"",
            "\"$(echo ran)\"",
            "\\",
            "\\'",
            "a\\",
            "\\n",
            "; echo ran",
            "& echo ran &",
            "| echo ran",
            "&& echo ran",
            "> ran",
            "*",
            "~",
            "!!",
            "a#b",
            "#a",
            "a=b",
            "=",
            "[x]",
            "%PATH%",
            "\t",
            "\u{7}",
            "\u{b}",
            "\u{a0}",
            "é",
            "日本",
        ];
        for value in nasty {
            // As it is, or not at all.
            assert_eq!(printed(value).await.as_deref(), Some(value));
        }
        for value in ["a\nb", "a\n[profile app]\n", "a\recho ran", "a #b", "a ;b", "a\t; echo ran", "\u{fffd}"] {
            assert_eq!(printed(value).await, None, "{value:?}");
        }
        // Any mix of the characters that mean something to a shell or to the file.
        let alphabet: Vec<char> = "'\"\\$`;&|<>(){}*?!~#=%- \ta\n".chars().collect();
        for _ in 0..500 {
            let value: String = (0..fastrand::usize(1..12)).map(|_| *fastrand::choice(&alphabet).unwrap()).collect();
            let printed = printed(&value).await;
            assert!(printed.is_none_or(|printed| printed == value), "{value:?}");
        }
    }

    #[test]
    fn a_command_whose_environment_did_not_change_is_left_alone() {
        let config = "[profile app]\r\ncredential_process =  run  'it' \"$HOME\" # why\r\n\n  region=x";
        let credentials = "[app]\ncredential_process=other";
        let mut files = Files { config: config.into(), credentials: credentials.into() };
        let connected = environment(&[("HOME", "a\nb"), ("AWS_ACCESS_KEY_ID", "k"), ("AWS_REGION", "x")]);
        // What a command goes by is the same, although another variable changed.
        let now = environment(&[("HOME", "a\nb"), ("AWS_ACCESS_KEY_ID", "k"), ("AWS_REGION", "y")]);
        assert!(files.restore(&connected, &now));
        assert_eq!((files.config.as_str(), files.credentials.as_str()), (config, credentials));
        // What cannot be given back changes nothing either: the load is refused.
        assert!(!files.restore(&connected, &environment(&[])));
        assert_eq!((files.config.as_str(), files.credentials.as_str()), (config, credentials));
    }

    #[test]
    fn nothing_shows_what_the_environment_holds() {
        let shown = format!("{:?} {:?}", environment(&[("AWS_SECRET_ACCESS_KEY", "hidden")]), Keeper::default());
        assert_eq!(shown, "Environment Keeper");
    }

    #[tokio::test]
    async fn new_credentials_are_refused_when_they_may_be_somebody_elses() {
        use AwsCredentialFeature::{CredentialsImds, CredentialsProfile};
        let of = |marks: &[AwsCredentialFeature], account: Option<&str>| {
            let mut credentials = Credentials::builder().access_key_id("k").secret_access_key("s").provider_name("t");
            credentials.set_account_id(account.map(Into::into));
            let mut credentials = credentials.build();
            credentials.set_property(marks.to_vec());
            credentials
        };
        let basis = async |config: &str, commands: bool| {
            let files = Files { config: config.into(), credentials: String::new() };
            let described = Described::by(&files, &environment(&[]), Some("app")).await;
            Basis { files, described, now: Environment::now(), commands }
        };
        let refusal = |checked: Result<(), LoadFailure>| checked.expect_err("refused").to_string();
        let role = |name: &str| format!("[profile app]\nrole_arn={name}\nsource_profile=app\n");
        let service = |port: u16| format!("[profile app]\nec2_metadata_service_endpoint=http://127.0.0.1:{port}\n");
        let profile = of(&[CredentialsProfile], None);

        // The first credentials say who the client is. The metadata service means nothing to a profile.
        let keeper = Keeper::default();
        keeper.check(&profile, basis(&role("one"), true).await).unwrap();
        keeper.check(&profile, basis(&format!("{}{}", role("one"), &service(1)[14..]), true).await).unwrap();
        let error = refusal(keeper.check(&profile, basis(&role("two"), true).await));
        assert!(error.contains("the AWS profile says another identity"), "{error}");
        let error = refusal(keeper.check(&of(&[CredentialsImds], None), basis(&role("one"), true).await));
        assert!(error.contains("new ones came from the EC2 instance metadata service"), "{error}");
        let error = refusal(keeper.check(&of(&[], None), basis(&role("one"), true).await));
        assert!(error.contains("came from an unknown source"), "{error}");

        // An instance has no profile to say who it is, but may be told of another service.
        let instance = of(&[CredentialsImds], Some("1"));
        let keeper = Keeper::default();
        keeper.check(&instance, basis(&service(1), true).await).unwrap();
        keeper.check(&instance, basis(&format!("{}role_arn=other\n", service(1)), true).await).unwrap();
        let error = refusal(keeper.check(&instance, basis(&service(2), true).await));
        assert!(error.contains("names another instance metadata service"), "{error}");
        let error = refusal(keeper.check(&of(&[CredentialsImds], Some("2")), basis(&service(1), true).await));
        assert!(error.contains("of another AWS account"), "{error}");

        // A command must have run in the environment that the client connected in.
        let command = "[profile app]\ncredential_process=run\n";
        let error = refusal(Keeper::default().check(&profile, basis(command, false).await));
        assert!(error.contains("ran in another environment"), "{error}");
        Keeper::default().check(&profile, basis(command, true).await).unwrap();
        Keeper::default().check(&profile, basis(&role("one"), false).await).unwrap();
        let mut changed = basis(command, true).await;
        changed.now = environment(&[("AWS_PROFILE", "another")]);
        let error = refusal(Keeper::default().check(&profile, changed));
        assert!(error.contains("ran in another environment"), "{error}");
    }

    #[test]
    fn events_name_the_source_of_credentials() {
        let source = |mark: AwsCredentialFeature| {
            let mut credentials = Credentials::new("k", "s", None, None, "test");
            credentials.set_property(vec![mark]);
            source_of(&credentials)
        };
        assert_eq!(source(AwsCredentialFeature::CredentialsEnvVars), "environment");
        assert_eq!(source(AwsCredentialFeature::CredentialsProfile), "profile");
        assert_eq!(source(AwsCredentialFeature::CredentialsProfileStsWebIdToken), "web_identity");
        assert_eq!(source(AwsCredentialFeature::CredentialsHttp), "container");
        assert_eq!(source(AwsCredentialFeature::CredentialsImds), "instance");
        assert_eq!(source_of(&Credentials::new("k", "s", None, None, "test")), "unknown");
    }

    #[test]
    fn a_tilde_is_the_home_directory() {
        let env = Env::from_slice(&[("HOME", "/home/ada")]);
        assert_eq!(in_home("~/.aws/config", &env), Path::new("/home/ada/.aws/config"));
        assert_eq!(in_home("/x/~/config", &env), Path::new("/x/~/config"));
        assert_eq!(in_home("aws/config", &env), Path::new("aws/config"));
    }
}
