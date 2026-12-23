//! Checks of DynamoDB's raw answers that the SDK does not make.

use aws_sdk_dynamodb::config::interceptors::AfterDeserializationInterceptorContextRef;
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::operation::{tag_resource::TagResourceOutput, untag_resource::UntagResourceOutput};

/// Refuses answers that are not DynamoDB's: the SDK takes a `200 OK` without a body for `{}`, so
/// a write that never reached DynamoDB would succeed and a read find nothing.
///
/// Its errors become `SdkError::ResponseError`s: a request that may have been applied.
#[derive(Debug)]
pub struct CheckAnswer;

impl Intercept for CheckAnswer {
    fn name(&self) -> &'static str {
        "CheckAnswer"
    }

    // The first hook that sees the body read. It also runs when the answer could not be parsed.
    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let response = context.response();
        // No bytes: reading the body failed, which the answer's error says already.
        let Some(body) = response.body().bytes() else { return Ok(()) };
        if response.status().is_success() {
            // DynamoDB answers these two without a body (emulators with `{}`), and the SDK does not
            // read what they are answered with. Everything else gets a JSON object.
            let bodiless = context.output_or_error().is_ok_and(|output| {
                output.downcast_ref::<TagResourceOutput>().is_some()
                    || output.downcast_ref::<UntagResourceOutput>().is_some()
            });
            match body.trim_ascii() {
                b"" if !bodiless => return Err("it is empty".into()),
                b"" | b"{}" => {}
                _ if bodiless => return Err("it is not DynamoDB's".into()),
                _ => {}
            }
        }
        Ok(())
    }
}
