//! What a call costs in Rust on its way through the AWS adapter, against canned responses.
//!
//! ```bash
//! cargo bench -p dynamoxy-core --bench aws_adapter                   # CPU time per call, about a minute
//! cargo bench -p dynamoxy-core --bench aws_adapter -- instructions   # instructions per call (needs valgrind)
//! cargo bench -p dynamoxy-core --bench aws_adapter -- cpu get client-http workers-1   # some of the rows
//! cargo bench -p dynamoxy-core --bench aws_adapter -- serve          # only the server, one URL per scenario
//! ```
//!
//! Every scenario runs in layers, each of which adds one thing to the layer before, so that the
//! difference between two rows is the cost of what was added:
//!
//! - `sdk-canned`: the SDK's client alone, answered from memory: orchestrator, interceptors,
//!   endpoint, signing, headers and JSON;
//! - `sdk-canned-without-*`: the same without signing, without the headers that describe the client
//!   (user agent, invocation id, attempt), or with a fixed endpoint: what each of them costs;
//! - `sdk-canned-with-stall-protection`: with the SDK's default that dynamoxy turns off;
//! - `sdk-http`: `sdk-canned` over a socket (hyper and the kernel), everything on one thread;
//! - `client-http`: dynamoxy's client (conversions, retries, metrics) over a socket, one thread;
//! - `workers-N`: the same on a multi-threaded runtime with N workers, each call spawned from
//!   another thread that waits for it, as the Python binding does: the handoffs between threads;
//! - `workers-N-100-calls`: with 100 calls in flight at once.
//!
//! `query-0`, `query-100x2` and `query-100x8` (items x attributes) differ only in what they
//! return, so their differences are the cost per attribute.
//!
//! The server is another process, and CPU time is that of every thread of this one
//! (`/proc/self/task/*/schedstat`, so Linux only): wall time and other processes do not count.
//! The rows take turns in short rounds and the median round is reported, so that a noisy machine
//! disturbs them alike. The `throttled` call sleeps for the 1 to 2 ms of a timer before its retry, and
//! then runs on a cold CPU: compare its instructions, not its CPU time. Instruction counts (user space only) are the same from run to run
//! within a percent or so: prefer them for small differences, and CPU time for what the kernel
//! and the scheduler do.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use aws_runtime::invocation_id::InvocationIdInterceptor;
use aws_runtime::request_info::RequestInfoInterceptor;
use aws_runtime::user_agent::UserAgentInterceptor;
use aws_sdk_dynamodb::config::endpoint::{Endpoint, EndpointFuture, Params, ResolveEndpoint};
use aws_sdk_dynamodb::config::{
    ConfigBag, Credentials, HttpClient, Intercept, Region, RuntimeComponents, SharedHttpClient,
    StalledStreamProtectionConfig,
};
use aws_sdk_dynamodb::types as sdk;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::http::{
    HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::interceptors::context::BeforeSerializationInterceptorContextRef;
use aws_smithy_runtime_api::client::interceptors::{disable_interceptor, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::http::StatusCode;
use dynamoxy_core::backend::aws::behavior_version;
use dynamoxy_core::types::{BatchWriteItemInput, GetItemInput, QueryInput, ReturnConsumedCapacity, WriteRequest};
use dynamoxy_core::{AttributeValue, Client, ClientConfig, Item, RetryConfig};
use tokio::runtime::{Builder, Runtime};

const TABLE: &str = "bench-items";
// AWS's documentation examples.
const ACCESS_KEY: &str = "AKIDEXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

// ---- scenarios ------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    /// `GetItem` of an item with 2 attributes.
    Get,
    /// A page of 0 items.
    Query0,
    /// A page of 100 items with 2 attributes.
    Query2,
    /// A page of 100 items with 8 attributes.
    Query8,
    /// `BatchWriteItem` of 25 items with 8 attributes.
    Batch,
    /// `BatchWriteItem` of 25 items with 8 attributes, one of them 20 KB of text.
    BatchLarge,
    /// A `GetItem` that is throttled once and retried at once.
    Throttled,
}

impl Scenario {
    const ALL: [Self; 7] =
        [Self::Get, Self::Throttled, Self::Query0, Self::Query2, Self::Query8, Self::Batch, Self::BatchLarge];

    fn name(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Query0 => "query-0",
            Self::Query2 => "query-100x2",
            Self::Query8 => "query-100x8",
            Self::Batch => "batch-25",
            Self::BatchLarge => "batch-25x20KB",
            Self::Throttled => "throttled",
        }
    }

    /// The answers DynamoDB gives, in turn.
    fn answers(self) -> Vec<(u16, String)> {
        let capacity = format!(r#""ConsumedCapacity":{{"CapacityUnits":0.5,"TableName":"{TABLE}"}}"#);
        let page = |items: usize, attributes: usize| {
            let items: Vec<String> = (0..items).map(|seq| json(&item(seq, attributes, 0))).collect();
            let count = items.len();
            format!(r#"{{{capacity},"Count":{count},"Items":[{}],"ScannedCount":{count}}}"#, items.join(","))
        };
        let get = (200, format!(r#"{{{capacity},"Item":{}}}"#, json(&item(1, 2, 0))));
        match self {
            Self::Get => vec![get],
            Self::Query0 => vec![(200, page(0, 0))],
            Self::Query2 => vec![(200, page(100, 2))],
            Self::Query8 => vec![(200, page(100, 8))],
            Self::Batch | Self::BatchLarge => vec![(
                200,
                format!(r#"{{"ConsumedCapacity":[{{"CapacityUnits":25.0,"TableName":"{TABLE}"}}],"UnprocessedItems":{{}}}}"#),
            )],
            Self::Throttled => vec![
                (
                    400,
                    r#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API."}"#.to_owned(),
                ),
                get,
            ],
        }
    }

    fn writes(self) -> Vec<Item> {
        let text = if self == Self::BatchLarge { 20_000 } else { 0 };
        (0..25).map(|seq| item(seq, 8, text)).collect()
    }
}

/// An item with the first `attributes` of a typical record (its name `text` characters longer).
fn item(seq: usize, attributes: usize, text: usize) -> Item {
    let all: [(&str, AttributeValue); 8] = [
        ("account_id", AttributeValue::s("account-0001")),
        ("seq", AttributeValue::n(seq as i64)),
        ("created_at", AttributeValue::s("2026-12-23T10:11:12.123456Z")),
        ("currency", AttributeValue::s("EUR")),
        ("amount", AttributeValue::n(1_234_567 + seq as i64)),
        ("description", AttributeValue::s(format!("Invoice {seq:05} {}", "x".repeat(text)))),
        ("settled", AttributeValue::Bool(true)),
        ("tags", AttributeValue::Ss(vec!["billing".into(), "monthly".into()])),
    ];
    all.into_iter().take(attributes).map(|(name, value)| (name.to_owned(), value)).collect()
}

fn json(item: &Item) -> String {
    let mut out = String::from("{");
    for (index, (name, value)) in item.iter().enumerate() {
        let value = match value {
            AttributeValue::S(text) => format!(r#"{{"S":"{text}"}}"#),
            AttributeValue::N(number) => format!(r#"{{"N":"{}"}}"#, number.clone().into_string()),
            AttributeValue::Bool(value) => format!(r#"{{"BOOL":{value}}}"#),
            AttributeValue::Ss(values) => format!(r#"{{"SS":["{}"]}}"#, values.join("\",\"")),
            other => unreachable!("no scenario has {other:?}"),
        };
        let comma = if index > 0 { "," } else { "" };
        write!(out, r#"{comma}"{name}":{value}"#).unwrap();
    }
    out + "}"
}

// ---- the server -------------------------------------------------------------------------------

/// Serves every scenario on a port of its own and prints their URLs, until stdin is closed.
fn serve() {
    for scenario in Scenario::ALL {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        println!("{} http://{}", scenario.name(), listener.local_addr().unwrap());
        let answers: Arc<Vec<Vec<u8>>> = Arc::new(
            scenario
                .answers()
                .into_iter()
                .map(|(status, body)| {
                    let head = format!(
                        "HTTP/1.1 {status} {}\r\nServer: Server\r\nDate: Wed, 23 Dec 2026 10:11:12 GMT\r\n\
                         Content-Type: application/x-amz-json-1.0\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\
                         x-amzn-RequestId: 4KBNVRGD25RG1KEO9UT4V3FQDJVV4KQNSO5AEMVJF66Q9ASUAAJG\r\n\
                         x-amz-crc32: {}\r\n\r\n",
                        if status == 200 { "OK" } else { "Bad Request" },
                        body.len(),
                        crc32fast::hash(body.as_bytes()),
                    );
                    (head + &body).into_bytes()
                })
                .collect(),
        );
        std::thread::spawn(move || {
            for connection in listener.incoming().flatten() {
                let answers = Arc::clone(&answers);
                std::thread::spawn(move || answer(connection, &answers));
            }
        });
    }
    std::io::stdout().flush().unwrap();
    let _ = std::io::stdin().read_to_end(&mut Vec::new());
}

/// Answers the requests of one connection: calls made one after another share one, so that each
/// throttled call gets both of its answers.
fn answer(connection: TcpStream, answers: &[Vec<u8>]) {
    let mut turns = answers.iter().cycle();
    connection.set_nodelay(true).unwrap();
    let mut reader = BufReader::with_capacity(1 << 20, connection.try_clone().unwrap());
    let mut writer = connection;
    let (mut line, mut body) = (String::new(), Vec::new());
    loop {
        let mut length = 0;
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        body.resize(length, 0);
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        if writer.write_all(turns.next().unwrap()).is_err() {
            return;
        }
    }
}

/// The server in a process of its own, stopped when dropped.
struct Server {
    process: Child,
    urls: BTreeMap<String, String>,
}

impl Server {
    fn start() -> Self {
        let mut process = Command::new(std::env::current_exe().unwrap())
            .arg("serve")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(process.stdout.take().unwrap()).lines().take(Scenario::ALL.len());
        let urls = lines
            .map(|line| {
                let line = line.unwrap();
                let (name, url) = line.split_once(' ').unwrap();
                (name.to_owned(), url.to_owned())
            })
            .collect();
        Self { process, urls }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// An HTTP client that answers from memory.
#[derive(Clone, Debug)]
struct Canned(Arc<(Vec<(u16, String)>, AtomicUsize)>);

impl HttpConnector for Canned {
    fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
        let (answers, turn) = &*self.0;
        let (status, body) = &answers[turn.fetch_add(1, Ordering::Relaxed) % answers.len()];
        let mut response = HttpResponse::new(StatusCode::try_from(*status).unwrap(), body.as_str().into());
        let headers = response.headers_mut();
        headers.insert("content-type", "application/x-amz-json-1.0");
        headers.insert("date", "Wed, 23 Dec 2026 10:11:12 GMT");
        headers.insert("x-amzn-requestid", "4KBNVRGD25RG1KEO9UT4V3FQDJVV4KQNSO5AEMVJF66Q9ASUAAJG");
        HttpConnectorFuture::ready(Ok(response))
    }
}

impl HttpClient for Canned {
    fn http_connector(&self, _: &HttpConnectorSettings, _: &RuntimeComponents) -> SharedHttpConnector {
        SharedHttpConnector::new(self.clone())
    }
}

/// Leaves out the interceptors whose headers describe the client, and nothing DynamoDB needs.
#[derive(Debug)]
struct WithoutHeaders;

#[dyn_dispatch_hint]
impl Intercept for WithoutHeaders {
    fn name(&self) -> &'static str {
        "WithoutHeaders"
    }

    fn read_before_execution(
        &self,
        _: &BeforeSerializationInterceptorContextRef<'_>,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let state = config.interceptor_state();
        state.store_put(disable_interceptor::<UserAgentInterceptor>("benchmark"));
        state.store_put(disable_interceptor::<InvocationIdInterceptor>("benchmark"));
        state.store_put(disable_interceptor::<RequestInfoInterceptor>("benchmark"));
        Ok(())
    }
}

#[derive(Debug)]
struct FixedEndpoint(Endpoint);

impl ResolveEndpoint for FixedEndpoint {
    fn resolve_endpoint<'a>(&'a self, _: &'a Params) -> EndpointFuture<'a> {
        EndpointFuture::ready(Ok(self.0.clone()))
    }
}

// ---- layers -----------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layer {
    SdkCanned,
    SdkCannedWithout(Part),
    SdkCannedWithStallProtection,
    SdkHttp,
    ClientHttp,
    Workers(usize),
    Concurrent(usize),
}

/// What the SDK does for a call and can be left out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Signing,
    Headers,
    Endpoint,
}

impl Layer {
    const ALL: [Self; 13] = [
        Self::SdkCanned,
        Self::SdkCannedWithout(Part::Signing),
        Self::SdkCannedWithout(Part::Headers),
        Self::SdkCannedWithout(Part::Endpoint),
        Self::SdkCannedWithStallProtection,
        Self::SdkHttp,
        Self::ClientHttp,
        Self::Workers(1),
        Self::Workers(2),
        Self::Workers(4),
        Self::Concurrent(1),
        Self::Concurrent(2),
        Self::Concurrent(4),
    ];

    fn leaves_out_a_part(self) -> bool {
        matches!(self, Self::SdkCannedWithout(_) | Self::SdkCannedWithStallProtection)
    }

    fn has_workers(self) -> bool {
        matches!(self, Self::Workers(_) | Self::Concurrent(_))
    }

    /// Calls at once share connections in no fixed order, so a throttled call would not get its
    /// two answers.
    fn fits(self, scenario: Scenario) -> bool {
        scenario != Scenario::Throttled || !matches!(self, Self::Concurrent(_))
    }

    fn name(self) -> String {
        match self {
            Self::SdkCanned => "sdk-canned".into(),
            Self::SdkCannedWithout(Part::Signing) => "sdk-canned-without-signing".into(),
            Self::SdkCannedWithout(Part::Headers) => "sdk-canned-without-headers".into(),
            Self::SdkCannedWithout(Part::Endpoint) => "sdk-canned-without-endpoint".into(),
            Self::SdkCannedWithStallProtection => "sdk-canned-with-stall-protection".into(),
            Self::SdkHttp => "sdk-http".into(),
            Self::ClientHttp => "client-http".into(),
            Self::Workers(workers) => format!("workers-{workers}"),
            Self::Concurrent(workers) => format!("workers-{workers}-100-calls"),
        }
    }

    fn runtime(self) -> Runtime {
        match self {
            Self::Workers(workers) | Self::Concurrent(workers) => {
                let mut builder = Builder::new_multi_thread();
                builder.worker_threads(workers);
                builder
            }
            _ => Builder::new_current_thread(),
        }
        .enable_all()
        .build()
        .unwrap()
    }
}

type Calls = Box<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>>>;

/// One scenario in one layer, ready to run.
struct Case {
    layer: Layer,
    runtime: Runtime,
    call: Calls,
}

impl Case {
    fn new(scenario: Scenario, layer: Layer, url: &str) -> Self {
        let runtime = layer.runtime();
        let call = match layer {
            Layer::ClientHttp | Layer::Workers(_) | Layer::Concurrent(_) => {
                client_call(scenario, runtime.block_on(Client::connect(config(url))).unwrap())
            }
            _ => sdk_call(scenario, layer, url),
        };
        Self { layer, runtime, call }
    }

    /// Runs `calls` calls and waits for them.
    fn run(&self, calls: usize) {
        match self.layer {
            Layer::Workers(_) => {
                for _ in 0..calls {
                    self.at_once(1);
                }
            }
            Layer::Concurrent(_) => {
                for _ in 0..calls.div_ceil(100) {
                    self.at_once(100);
                }
            }
            _ => self.runtime.block_on(async {
                for _ in 0..calls {
                    (self.call)().await;
                }
            }),
        }
    }

    /// Spawns `count` calls from this thread, which waits for them to finish.
    fn at_once(&self, count: usize) {
        let (sender, receiver) = std::sync::mpsc::channel();
        for _ in 0..count {
            let (call, sender) = ((self.call)(), sender.clone());
            self.runtime.spawn(async move {
                call.await;
                sender.send(()).unwrap();
            });
        }
        drop(sender);
        for _ in 0..count {
            receiver.recv().expect("a call failed");
        }
    }
}

fn config(url: &str) -> ClientConfig {
    ClientConfig {
        region: Some("eu-north-1".into()),
        endpoint_url: Some(url.to_owned()),
        access_key_id: Some(ACCESS_KEY.into()),
        secret_access_key: Some(SECRET_KEY.into()),
        retry: RetryConfig {
            throttle_base_delay: 0.0,
            throttle_max_delay: 0.0,
            budget: None,
            ..RetryConfig::default()
        },
        ..ClientConfig::default()
    }
}

fn key() -> Item {
    item(1, 2, 0)
}

fn client_call(scenario: Scenario, client: Client) -> Calls {
    let return_consumed_capacity = ReturnConsumedCapacity::Total;
    match scenario {
        Scenario::Get | Scenario::Throttled => Box::new(move || {
            let client = client.clone();
            let input = GetItemInput {
                table_name: TABLE.into(),
                key: key(),
                return_consumed_capacity,
                ..GetItemInput::default()
            };
            Box::pin(async move { assert!(client.get_item(input).await.result.unwrap().item.is_some()) })
        }),
        Scenario::Query0 | Scenario::Query2 | Scenario::Query8 => Box::new(move || {
            let client = client.clone();
            let input = QueryInput {
                table_name: TABLE.into(),
                key_condition_expression: Some("#n0 = :v0".into()),
                expression_attribute_names: BTreeMap::from([("#n0".into(), "account_id".into())]),
                expression_attribute_values: BTreeMap::from([(":v0".into(), AttributeValue::s("account-0001"))]),
                scan_index_forward: true,
                return_consumed_capacity,
                ..QueryInput::default()
            };
            Box::pin(async move {
                client.query(input).await.result.unwrap();
            })
        }),
        Scenario::Batch | Scenario::BatchLarge => {
            let writes: Vec<WriteRequest> = scenario.writes().into_iter().map(WriteRequest::Put).collect();
            Box::new(move || {
                let client = client.clone();
                let input = BatchWriteItemInput {
                    request_items: BTreeMap::from([(TABLE.to_owned(), writes.clone())]),
                    return_consumed_capacity,
                    return_item_collection_metrics: false,
                };
                Box::pin(async move {
                    client.batch_write_item(input).await.result.unwrap();
                })
            })
        }
    }
}

fn sdk_call(scenario: Scenario, layer: Layer, url: &str) -> Calls {
    let mut config = aws_sdk_dynamodb::Config::builder()
        .behavior_version(behavior_version())
        .region(Region::new("eu-north-1"))
        .endpoint_url(url)
        .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled());
    config = match layer {
        Layer::SdkCannedWithout(Part::Signing) => config.allow_no_auth(),
        _ => config.credentials_provider(Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "bench")),
    };
    config = match layer {
        Layer::SdkCannedWithout(Part::Headers) => config.interceptor(WithoutHeaders),
        Layer::SdkCannedWithout(Part::Endpoint) => {
            config.endpoint_resolver(FixedEndpoint(Endpoint::builder().url(url.to_owned()).build()))
        }
        _ => config,
    };
    if layer != Layer::SdkCannedWithStallProtection {
        config = config.stalled_stream_protection(StalledStreamProtectionConfig::disabled());
    }
    if layer != Layer::SdkHttp {
        let canned = Canned(Arc::new((scenario.answers(), AtomicUsize::new(0))));
        config = config.http_client(SharedHttpClient::new(canned));
    }
    let client = aws_sdk_dynamodb::Client::from_conf(config.build());
    let to_sdk = |item: Item| -> std::collections::HashMap<String, sdk::AttributeValue> {
        item.into_iter()
            .map(|(name, value)| {
                let value = match value {
                    AttributeValue::S(text) => sdk::AttributeValue::S(text),
                    AttributeValue::N(number) => sdk::AttributeValue::N(number.into_string()),
                    AttributeValue::Bool(value) => sdk::AttributeValue::Bool(value),
                    AttributeValue::Ss(values) => sdk::AttributeValue::Ss(values),
                    other => unreachable!("no scenario has {other:?}"),
                };
                (name, value)
            })
            .collect()
    };
    let capacity = sdk::ReturnConsumedCapacity::Total;
    match scenario {
        Scenario::Get | Scenario::Throttled => {
            let key = to_sdk(key());
            Box::new(move || {
                let call = client
                    .get_item()
                    .table_name(TABLE)
                    .set_key(Some(key.clone()))
                    .consistent_read(false)
                    .return_consumed_capacity(capacity.clone());
                Box::pin(async move {
                    if scenario == Scenario::Throttled {
                        assert!(call.clone().send().await.is_err());
                    }
                    assert!(call.send().await.unwrap().item.is_some());
                })
            })
        }
        Scenario::Query0 | Scenario::Query2 | Scenario::Query8 => Box::new(move || {
            let call = client
                .query()
                .table_name(TABLE)
                .key_condition_expression("#n0 = :v0")
                .expression_attribute_names("#n0", "account_id")
                .expression_attribute_values(":v0", sdk::AttributeValue::S("account-0001".into()))
                .consistent_read(false)
                .scan_index_forward(true)
                .return_consumed_capacity(capacity.clone());
            Box::pin(async move {
                call.send().await.unwrap();
            })
        }),
        Scenario::Batch | Scenario::BatchLarge => {
            let writes: Vec<sdk::WriteRequest> = scenario
                .writes()
                .into_iter()
                .map(|item| {
                    let put = sdk::PutRequest::builder().set_item(Some(to_sdk(item))).build().unwrap();
                    sdk::WriteRequest::builder().put_request(put).build()
                })
                .collect();
            Box::new(move || {
                let call = client
                    .batch_write_item()
                    .request_items(TABLE, writes.clone())
                    .return_consumed_capacity(capacity.clone());
                Box::pin(async move {
                    call.send().await.unwrap();
                })
            })
        }
    }
}

// ---- measuring --------------------------------------------------------------------------------

/// CPU time of every thread of this process, in nanoseconds.
fn cpu_time() -> u64 {
    // The kernel accounts for a running thread's time when it stops running.
    std::thread::sleep(Duration::from_micros(50));
    std::fs::read_dir("/proc/self/task")
        .expect("CPU time is read from /proc: this benchmark runs on Linux")
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("schedstat")).ok())
        .filter_map(|stat| stat.split(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// CPU microseconds per call of every layer of every scenario: the median of rounds that take turns.
fn cpu(scenarios: &[Scenario], layers: &[Layer]) {
    let server = Server::start();
    println!("{:<15} {:<36} {:>12} {:>8} {:>8}", "scenario", "layer", "CPU us/call", "min", "rounds");
    for &scenario in scenarios {
        let cases: Vec<Case> = layers
            .iter()
            .filter(|layer| layer.fits(scenario))
            .map(|&layer| Case::new(scenario, layer, &server.urls[scenario.name()]))
            .collect();
        for case in &cases {
            case.run(200);
        }
        let mut rounds: Vec<Vec<f64>> = vec![Vec::new(); cases.len()];
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(8) {
            for (case, rounds) in cases.iter().zip(&mut rounds) {
                let before = cpu_time();
                case.run(100);
                rounds.push((cpu_time() - before) as f64 / 1000.0 / 100.0);
            }
        }
        for (case, rounds) in cases.iter().zip(&mut rounds) {
            rounds.sort_by(f64::total_cmp);
            println!(
                "{:<15} {:<36} {:>12.1} {:>8.1} {:>8}",
                scenario.name(),
                case.layer.name(),
                rounds[rounds.len() / 2],
                rounds[0],
                rounds.len()
            );
        }
    }
}

/// Runs this program under valgrind (`tool` and its options) for `calls` calls of one case.
fn valgrind(tool: &[&str], scenario: Scenario, layer: Layer, url: &str, calls: usize) -> String {
    let output = Command::new("valgrind")
        .args(tool)
        .arg(std::env::current_exe().unwrap())
        .args(["calls", scenario.name(), &layer.name(), url, &calls.to_string()])
        .output()
        .expect("instruction counts need valgrind (apt-get install valgrind)");
    let text = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "{text}");
    text
}

/// Instructions per call: those of a longer run less those of a shorter one, so that the start of
/// the process and the first calls (which connect and fill caches) do not count.
fn instructions(scenarios: &[Scenario], layers: &[Layer]) {
    let server = Server::start();
    println!("{:<15} {:<36} {:>18}", "scenario", "layer", "instructions/call");
    let count = |scenario: Scenario, layer: Layer, calls: usize| -> u64 {
        let url = &server.urls[scenario.name()];
        let text = valgrind(
            &["--tool=cachegrind", "--cache-sim=no", "--cachegrind-out-file=/dev/null"],
            scenario,
            layer,
            url,
            calls,
        );
        let line = text.lines().find(|line| line.contains("I refs:")).expect("cachegrind's summary");
        line.rsplit(' ').next().unwrap().replace(',', "").parse().unwrap()
    };
    let cases: Vec<(Scenario, Layer)> = scenarios
        .iter()
        .flat_map(|&scenario| {
            layers.iter().filter(move |layer| layer.fits(scenario)).map(move |&layer| (scenario, layer))
        })
        .collect();
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
    let next = AtomicUsize::new(0);
    let results: std::sync::Mutex<BTreeMap<usize, u64>> = std::sync::Mutex::default();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while let Some(&(scenario, layer)) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let index = cases.iter().position(|case| *case == (scenario, layer)).unwrap();
                    // Whole hundreds: the rows with 100 calls at once run no fewer.
                    let (short, long) = (count(scenario, layer, 100), count(scenario, layer, 300));
                    results.lock().unwrap().insert(index, (long - short) / 200);
                }
            });
        }
    });
    for (index, instructions) in results.into_inner().unwrap() {
        let (scenario, layer) = cases[index];
        println!("{:<15} {:<36} {instructions:>18}", scenario.name(), layer.name());
    }
}

fn main() {
    // `cargo bench` passes `--bench`.
    let arguments: Vec<String> = std::env::args().skip(1).filter(|argument| argument != "--bench").collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let (mode, rest) = arguments.split_first().map_or(("cpu", &[][..]), |(mode, rest)| (*mode, rest));
    if mode == "serve" {
        return serve();
    }
    if mode == "calls" {
        let scenario = Scenario::ALL.into_iter().find(|scenario| scenario.name() == rest[0]).unwrap();
        let layer = Layer::ALL.into_iter().find(|layer| layer.name() == rest[1]).unwrap();
        return Case::new(scenario, layer, rest[2]).run(rest[3].parse().unwrap());
    }
    // The other arguments choose scenarios and layers by name.
    let mut scenarios: Vec<Scenario> =
        Scenario::ALL.into_iter().filter(|scenario| rest.contains(&scenario.name())).collect();
    let mut layers: Vec<Layer> = Layer::ALL.into_iter().filter(|layer| rest.contains(&layer.name().as_str())).collect();
    assert!(scenarios.len() + layers.len() == rest.len(), "unknown scenario or layer in {rest:?}");
    if scenarios.is_empty() {
        scenarios = Scenario::ALL.to_vec();
    }
    match mode {
        "cpu" => {
            if layers.is_empty() {
                layers = Layer::ALL.into_iter().filter(|layer| !layer.leaves_out_a_part()).collect();
            }
            cpu(&scenarios, &layers);
        }
        "instructions" => {
            if layers.is_empty() {
                layers = Layer::ALL.into_iter().filter(|layer| !layer.has_workers()).collect();
            }
            instructions(&scenarios, &layers);
        }
        other => panic!("unknown mode {other:?}: cpu, instructions or serve"),
    }
}
