//! For tests: the AWS adapter in front of an HTTP client that answers from a list, without a
//! server. It shows what the adapter sends and reads for answers that no emulator gives.

use std::collections::VecDeque;
use std::sync::Arc;

use aws_sdk_dynamodb::config::{HttpClient, RuntimeComponents, SharedHttpClient};
use aws_smithy_runtime_api::client::http::{
    HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::http::StatusCode;
use parking_lot::Mutex;
use serde_json::{Value, json};

use super::AwsBackend;
use crate::config::ClientConfig;

/// The answers to give, in order, and the requests received: the operation and its body.
#[derive(Clone, Debug)]
pub(crate) struct Canned {
    answers: Arc<Mutex<VecDeque<(u16, Value)>>>,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Canned {
    /// The adapter with these answers: a status and a JSON body each.
    pub async fn backend(answers: impl IntoIterator<Item = (u16, Value)>) -> (AwsBackend, Self) {
        let canned = Self { answers: Arc::new(Mutex::new(answers.into_iter().collect())), requests: Arc::default() };
        let config = ClientConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some("http://canned.invalid".into()),
            access_key_id: Some("key".into()),
            secret_access_key: Some("secret".into()),
            ..Default::default()
        };
        let backend =
            AwsBackend::connect_through(&config, SharedHttpClient::new(canned.clone()), Arc::default()).await.unwrap();
        (backend, canned)
    }

    /// The requests received since the last call: `("PutItem", {"TableName": ...})`.
    pub fn requests(&self) -> Vec<(String, Value)> {
        std::mem::take(&mut self.requests.lock())
    }
}

/// DynamoDB's error `code`.
pub(crate) fn refused(status: u16, code: &str) -> (u16, Value) {
    (status, json!({"__type": format!("com.amazonaws.dynamodb.v20120810#{code}"), "message": "canned"}))
}

impl HttpConnector for Canned {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let target = request.headers().get("x-amz-target").unwrap_or_default();
        let operation = target.rsplit('.').next().unwrap_or_default().to_owned();
        let body = serde_json::from_slice(request.body().bytes().unwrap_or_default()).unwrap();
        self.requests.lock().push((operation.clone(), body));
        let (status, body) =
            self.answers.lock().pop_front().unwrap_or_else(|| panic!("no answer is left for {operation}"));
        let mut response = HttpResponse::new(StatusCode::try_from(status).unwrap(), body.to_string().into());
        response.headers_mut().insert("content-type", "application/x-amz-json-1.0");
        HttpConnectorFuture::ready(Ok(response))
    }
}

impl HttpClient for Canned {
    fn http_connector(&self, _: &HttpConnectorSettings, _: &RuntimeComponents) -> SharedHttpConnector {
        SharedHttpConnector::new(self.clone())
    }
}
