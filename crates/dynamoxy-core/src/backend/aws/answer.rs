//! Checks of DynamoDB's raw answers that the SDK does not make.

use aws_sdk_dynamodb::config::interceptors::AfterDeserializationInterceptorContextRef;
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::operation::{tag_resource::TagResourceOutput, untag_resource::UntagResourceOutput};

/// The header with the CRC32 of the body's bytes, as a decimal number.
const CHECKSUM: &str = "x-amz-crc32";

/// Refuses answers that are not as DynamoDB sent them:
///
/// * the body does not match its `x-amz-crc32`: valid JSON may still hold another value than the
///   stored one. DynamoDB sends the checksum with every answer, errors too; an emulator that sends
///   none is not checked.
/// * a `200 OK` without a body, which the SDK takes for `{}`: a write that never reached DynamoDB
///   would succeed and a read find nothing.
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
        let checksum = response.headers().get(CHECKSUM).and_then(|value| value.parse::<u32>().ok());
        if checksum.is_some_and(|checksum| checksum != crc32fast::hash(body)) {
            return Err("it does not match its CRC32 checksum".into());
        }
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
