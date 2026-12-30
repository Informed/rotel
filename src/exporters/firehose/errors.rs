// SPDX-License-Identifier: Apache-2.0

use crate::exporters::http::{client::ResponseDecode, response::Response, types::ContentEncoding};
use bytes::Bytes;
use flate2::write::GzDecoder;
use serde::Deserialize;
use std::error::Error;
use std::fmt::Display;
use std::io::Write;
use std::str;
use tower::BoxError;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PutRecordBatchResponseEntry {
    #[serde(rename = "RecordId")]
    pub record_id: Option<String>,
    #[serde(rename = "ErrorCode")]
    pub error_code: Option<String>,
    #[serde(rename = "ErrorMessage")]
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PutRecordBatchResponse {
    #[serde(rename = "FailedPutCount", default)]
    pub failed_put_count: usize,
    #[serde(rename = "RequestResponses", default)]
    pub request_responses: Vec<PutRecordBatchResponseEntry>,
}

#[derive(Debug, Clone)]
pub(crate) enum FirehoseResponse {
    Empty,
    PutRecordBatch(PutRecordBatchResponse),
    Error { error_type: String, message: String },
    Unknown(String, String),
}

impl Display for FirehoseResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FirehoseResponse::Empty => write!(f, ""),
            FirehoseResponse::PutRecordBatch(resp) => {
                write!(
                    f,
                    "PutRecordBatch(failed_put_count={}, responses={})",
                    resp.failed_put_count,
                    resp.request_responses.len()
                )
            }
            FirehoseResponse::Error {
                error_type,
                message,
            } => write!(f, "{}: {}", error_type, message),
            FirehoseResponse::Unknown(t, msg) => write!(f, "Unknown error: {} ({})", t, msg),
        }
    }
}

/// Returned by `ResponseInterceptor` when partial-failure retries could not recover all records.
/// Marking this error distinctly prevents the outer `TowerRetry` from re-sending already-succeeded
/// records from the original batch.
#[derive(Debug)]
pub(crate) struct FirehosePartialFailureError {
    pub message: String,
}

impl FirehosePartialFailureError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl Display for FirehosePartialFailureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Firehose PutRecordBatch partial failure: {}",
            self.message
        )
    }
}

impl Error for FirehosePartialFailureError {}

#[derive(Deserialize)]
struct RawFirehosePayload {
    #[serde(rename = "__type")]
    error_type: Option<String>,
    #[serde(alias = "Message")]
    message: Option<String>,
    #[serde(rename = "FailedPutCount", default)]
    failed_put_count: usize,
    #[serde(rename = "RequestResponses", default)]
    request_responses: Vec<PutRecordBatchResponseEntry>,
}

#[derive(Default, Clone)]
pub(crate) struct FirehoseDecoder;

impl ResponseDecode<FirehoseResponse> for FirehoseDecoder {
    fn decode(&self, body: Bytes, ce: ContentEncoding) -> Result<FirehoseResponse, BoxError> {
        let body = match ce {
            ContentEncoding::None => body,
            ContentEncoding::Gzip => gzip_decode(body)?,
            ContentEncoding::Zstd => zstd_decode(body)?,
        };

        if body.is_empty() {
            return Ok(FirehoseResponse::Empty);
        }

        let payload: RawFirehosePayload = match serde_json::from_slice(&body) {
            Ok(p) => p,
            Err(_) => {
                let str_payload = str::from_utf8(&body)
                    .map(|s| s.to_string())
                    .map_err(|e| format!("error decoding Firehose response: {}", e))?;
                return Ok(FirehoseResponse::Unknown(
                    "ParseError".to_string(),
                    str_payload,
                ));
            }
        };

        if let Some(error_type) = payload.error_type {
            return Ok(FirehoseResponse::Error {
                error_type,
                message: payload.message.unwrap_or_default(),
            });
        }

        Ok(FirehoseResponse::PutRecordBatch(PutRecordBatchResponse {
            failed_put_count: payload.failed_put_count,
            request_responses: payload.request_responses,
        }))
    }
}

fn gzip_decode(body: Bytes) -> Result<Bytes, BoxError> {
    let buf_out = Vec::new();
    let mut dec = GzDecoder::new(buf_out);
    if let Err(e) = dec.write_all(body.as_ref()) {
        return Err(format!("failed to gzip decode Firehose response: {}", e).into());
    }

    match dec.finish() {
        Ok(buf) => Ok(Bytes::from(buf)),
        Err(e) => Err(format!("failed to finish gzip decode of Firehose response: {}", e).into()),
    }
}

fn zstd_decode(body: Bytes) -> Result<Bytes, BoxError> {
    zstd::stream::decode_all(body.as_ref())
        .map(Bytes::from)
        .map_err(|e| format!("failed to zstd decode Firehose response: {}", e).into())
}

/// Determine whether an AWS Firehose error code is transient / retryable.
pub(crate) fn is_retryable_error_code(code: &str) -> bool {
    let short = code.rsplit('#').next().unwrap_or(code);
    matches!(
        short,
        "ServiceUnavailableException"
            | "InternalFailure"
            | "InternalError"
            | "ThrottlingException"
            | "Throttling"
            | "LimitExceededException"
            | "SlowDown"
            | "RequestTimeout"
            | "RequestTimeoutException"
    )
}

fn contains_partial_failure_error(mut err: &(dyn Error + 'static)) -> bool {
    loop {
        if err.downcast_ref::<FirehosePartialFailureError>().is_some() {
            return true;
        }
        match err.source() {
            Some(src) => err = src,
            None => return false,
        }
    }
}

pub(crate) fn is_retryable_error(
    result: &Result<Response<FirehoseResponse>, BoxError>,
) -> Option<bool> {
    match result {
        Err(e) if contains_partial_failure_error(e.as_ref()) => Some(false),
        Ok(Response::Http(_, Some(FirehoseResponse::Error { error_type, .. }), _))
            if is_retryable_error_code(error_type) =>
        {
            Some(true)
        }
        _ => None,
    }
}
