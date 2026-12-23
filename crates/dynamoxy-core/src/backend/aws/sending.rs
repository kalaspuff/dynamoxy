//! Whether an attempt's request was sent, which the SDK does not tell when the client drops the
//! attempt at its time limit.

use aws_sdk_dynamodb::config::interceptors::{
    BeforeSerializationInterceptorContextRef, BeforeTransmitInterceptorContextRef,
};
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_smithy_runtime_api::client::connection::CaptureSmithyConnection;

use crate::backend::Attempt;

/// Tells the [`Attempt`] when its request can have been sent: never before the HTTP client has a
/// connection for it. Resolving credentials, DNS, connecting and the TLS handshake (all of which
/// count within the attempt's time limit) send nothing of it.
#[derive(Debug)]
pub struct TrackSending;

impl Intercept for TrackSending {
    fn name(&self) -> &'static str {
        "TrackSending"
    }

    fn read_before_execution(
        &self,
        _: &BeforeSerializationInterceptorContextRef<'_>,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        Attempt::sending(|| false);
        Ok(())
    }

    // The SDK's own interceptor put the capture in the request (it closes connections that failed
    // with it), and the HTTP client fills it in once it has a connection, before it writes to it.
    fn read_before_transmit(
        &self,
        _: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        match config.load::<CaptureSmithyConnection>().cloned() {
            Some(connection) => Attempt::sending(move || connection.get().is_some()),
            None => Attempt::sending(|| true),
        }
        Ok(())
    }
}
