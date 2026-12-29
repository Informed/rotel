// SPDX-License-Identifier: Apache-2.0

use super::FirehosePayload;
use super::errors::{
    FirehosePartialFailureError, FirehoseResponse, PutRecordBatchResponse, is_retryable_error_code,
};
use super::request_builder::{FirehoseRecord, PutRecordBatchRequest};
use crate::exporters::http::client::{ConnectError, TransportErrorWithMetadata};
use crate::exporters::http::metadata_extractor::{MessagePayload, MetadataExtractor};
use crate::exporters::http::response::Response;
use crate::exporters::http::retry::RetryConfig;
use crate::topology::payload::MessageMetadata;
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::select;
use tokio::sync::broadcast::Sender as BroadcastSender;
use tokio::time::Instant;
use tower::util::ServiceExt;
use tower::{BoxError, Service};
use tracing::{info, warn};

/// Middleware that intercepts Firehose `PutRecordBatch` HTTP 200 OK responses containing
/// `FailedPutCount > 0` and retries ONLY the failed records with bounded exponential backoff.
///
/// Whole-request failures (non-200 HTTP status or transport errors) on the initial attempt pass
/// straight through to the outer `TowerRetry` layer.
#[derive(Clone)]
pub(crate) struct ResponseInterceptor<S> {
    inner: S,
    retry_config: RetryConfig,
    retry_broadcast: BroadcastSender<bool>,
}

impl<S> ResponseInterceptor<S> {
    pub(crate) fn new(
        inner: S,
        retry_config: RetryConfig,
        retry_broadcast: BroadcastSender<bool>,
    ) -> Self {
        Self {
            inner,
            retry_config,
            retry_broadcast,
        }
    }
}

impl<S> Service<Request<FirehosePayload>> for ResponseInterceptor<S>
where
    S: Service<Request<FirehosePayload>, Response = Response<FirehoseResponse>, Error = BoxError>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<FirehoseResponse>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<FirehosePayload>) -> Self::Future {
        let mut inner = self.inner.clone();
        let retry_config = self.retry_config.clone();
        let retry_broadcast = self.retry_broadcast.clone();

        Box::pin(async move {
            let method = req.method().clone();
            let uri = req.uri().clone();
            let headers = req.headers().clone();

            // Cheap ref-counted clone of the body without metadata for partial-failure fallback.
            let mut backup_body = req.body().clone();
            let _ = backup_body.take_metadata();

            let response = inner.ready().await?.call(req).await;

            match response {
                Ok(Response::Http(
                    parts,
                    Some(FirehoseResponse::PutRecordBatch(batch_resp)),
                    metadata,
                )) if parts.status.is_success() && batch_resp.failed_put_count > 0 => {
                    retry_partial_failures(
                        inner,
                        method,
                        uri,
                        headers,
                        backup_body,
                        batch_resp,
                        metadata,
                        retry_config,
                        retry_broadcast,
                    )
                    .await
                }
                other => other,
            }
        })
    }
}

#[allow(clippy::too_many_arguments)]
async fn retry_partial_failures<S>(
    mut inner: S,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    backup_body: FirehosePayload,
    initial_resp: PutRecordBatchResponse,
    saved_metadata: Option<Vec<MessageMetadata>>,
    retry_config: RetryConfig,
    retry_broadcast: BroadcastSender<bool>,
) -> Result<Response<FirehoseResponse>, BoxError>
where
    S: Service<Request<FirehosePayload>, Response = Response<FirehoseResponse>, Error = BoxError>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let raw_body = match backup_body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            return Err(wrap_partial_error(
                format!(
                    "failed to read original request body for partial retry: {}",
                    e
                ),
                saved_metadata,
            ));
        }
    };

    let original_req: PutRecordBatchRequest = match serde_json::from_slice(&raw_body) {
        Ok(parsed) => parsed,
        Err(e) => {
            return Err(wrap_partial_error(
                format!(
                    "failed to parse original PutRecordBatch request JSON: {}",
                    e
                ),
                saved_metadata,
            ));
        }
    };

    let stream_name = original_req.delivery_stream_name;
    let mut current_records = original_req.records;
    let mut current_resp = initial_resp;
    let mut permanent_failures: usize = 0;

    let start = Instant::now();
    let mut current_backoff = retry_config.initial_backoff;
    let mut attempts: u32 = 0;

    loop {
        let (retry_records, non_retryable) =
            extract_failed_records(current_records, &current_resp)?;
        permanent_failures += non_retryable;

        if retry_records.is_empty() {
            return Err(wrap_partial_error(
                format!(
                    "{} record(s) failed with non-retryable Firehose errors",
                    permanent_failures.max(current_resp.failed_put_count)
                ),
                saved_metadata,
            ));
        }

        current_records = retry_records;

        // Inner loop handles sleeping + sending `current_records` (also retrying transient
        // whole-request failures like 503/429/timeout without ever re-sending succeeded records).
        loop {
            let now = Instant::now();
            if !retry_config.indefinite_retry
                && now > start
                && now.duration_since(start) >= retry_config.max_elapsed_time
            {
                return Err(wrap_partial_error(
                    format!(
                        "exhausted retry budget ({:?}) after {} partial retry attempt(s); {} retryable and {} permanent record failure(s) remain",
                        retry_config.max_elapsed_time,
                        attempts,
                        current_records.len(),
                        permanent_failures
                    ),
                    saved_metadata,
                ));
            }

            let sleep_duration = compute_backoff_with_jitter(current_backoff);

            if !retry_config.indefinite_retry {
                if let Some(deadline) = start.checked_add(retry_config.max_elapsed_time) {
                    if let Some(sleep_end) = now.checked_add(sleep_duration) {
                        if sleep_end > deadline {
                            return Err(wrap_partial_error(
                                format!(
                                    "next backoff ({:?}) exceeds max elapsed time ({:?}); {} retryable and {} permanent record failure(s) remain",
                                    sleep_duration,
                                    retry_config.max_elapsed_time,
                                    current_records.len(),
                                    permanent_failures
                                ),
                                saved_metadata,
                            ));
                        }
                    }
                }
            }

            attempts += 1;
            info!(
                attempt = attempts,
                failed_records = current_records.len(),
                permanent_failures,
                delay = ?sleep_duration,
                "Firehose PutRecordBatch partial failure, retrying failed records after delay."
            );

            let mut rx = retry_broadcast.subscribe();
            select! {
                _ = rx.recv() => {},
                _ = tokio::time::sleep(sleep_duration) => {},
            }

            current_backoff = std::cmp::min(current_backoff * 2, retry_config.max_backoff);

            let retry_body = match serde_json::to_vec(&PutRecordBatchRequest {
                delivery_stream_name: stream_name.clone(),
                records: current_records.clone(),
            }) {
                Ok(b) => Bytes::from(b),
                Err(e) => {
                    return Err(wrap_partial_error(
                        format!("failed to serialize partial retry request: {}", e),
                        saved_metadata,
                    ));
                }
            };

            let retry_req = build_retry_request(&method, &uri, &headers, retry_body)
                .map_err(|e| wrap_partial_error(e.to_string(), saved_metadata.clone()))?;

            match inner.ready().await?.call(retry_req).await {
                Ok(Response::Http(
                    resp_parts,
                    Some(FirehoseResponse::PutRecordBatch(next_resp)),
                    _,
                )) if resp_parts.status.is_success() => {
                    if next_resp.failed_put_count == 0 {
                        if permanent_failures == 0 {
                            return Ok(Response::from_http_with_metadata(
                                resp_parts,
                                Some(FirehoseResponse::PutRecordBatch(next_resp)),
                                saved_metadata,
                            ));
                        }
                        return Err(wrap_partial_error(
                            format!(
                                "retryable records recovered, but {} record(s) failed with non-retryable Firehose errors",
                                permanent_failures
                            ),
                            saved_metadata,
                        ));
                    }

                    current_resp = next_resp;
                    break; // Re-filter newly failed records in outer loop.
                }
                Ok(Response::Http(resp_parts, resp_body, _)) => {
                    let retryable =
                        is_retryable_http_response(resp_parts.status.as_u16(), &resp_body);
                    if retryable || retry_config.indefinite_retry {
                        warn!(
                            status = %resp_parts.status,
                            body = ?resp_body,
                            remaining_records = current_records.len(),
                            "Firehose partial retry received transient HTTP error, will retry"
                        );
                        continue;
                    }
                    return Err(wrap_partial_error(
                        format!(
                            "partial retry failed with non-retryable HTTP {} ({:?}); {} record(s) undelivered",
                            resp_parts.status,
                            resp_body,
                            current_records.len() + permanent_failures
                        ),
                        saved_metadata,
                    ));
                }
                Ok(other) => {
                    return Err(wrap_partial_error(
                        format!("unexpected response during partial retry: {:?}", other),
                        saved_metadata,
                    ));
                }
                Err(e) => {
                    if is_retryable_transport_error(e.as_ref()) || retry_config.indefinite_retry {
                        warn!(
                            error = %e,
                            remaining_records = current_records.len(),
                            "Firehose partial retry hit transient transport error, will retry"
                        );
                        continue;
                    }
                    return Err(wrap_partial_error(
                        format!(
                            "partial retry failed with transport error: {}; {} record(s) undelivered",
                            e,
                            current_records.len() + permanent_failures
                        ),
                        saved_metadata,
                    ));
                }
            }
        }
    }
}

fn extract_failed_records(
    sent_records: Vec<FirehoseRecord>,
    resp: &PutRecordBatchResponse,
) -> Result<(Vec<FirehoseRecord>, usize), BoxError> {
    if resp.request_responses.len() != sent_records.len() {
        return Err(Box::new(FirehosePartialFailureError::new(format!(
            "RequestResponses length ({}) does not match sent Records length ({}) with FailedPutCount={}",
            resp.request_responses.len(),
            sent_records.len(),
            resp.failed_put_count
        ))));
    }

    let mut retryable = Vec::new();
    let mut non_retryable = 0usize;

    for (idx, (record, entry)) in sent_records
        .into_iter()
        .zip(resp.request_responses.iter())
        .enumerate()
    {
        if let Some(error_code) = entry.error_code.as_deref() {
            if is_retryable_error_code(error_code) {
                retryable.push(record);
            } else {
                non_retryable += 1;
                warn!(
                    record_index = idx,
                    error_code,
                    error_message = entry.error_message.as_deref().unwrap_or(""),
                    "Dropping Firehose record with non-retryable ErrorCode"
                );
            }
        }
    }

    Ok((retryable, non_retryable))
}

fn build_retry_request(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Request<FirehosePayload>, BoxError> {
    let mut req_builder = Request::builder().method(method.clone()).uri(uri.clone());
    let builder_headers = req_builder.headers_mut().unwrap();
    for (k, v) in headers.iter() {
        builder_headers.insert(k, v.clone());
    }
    let req = req_builder.body(MessagePayload::new(Full::from(body), None))?;
    Ok(req)
}

fn compute_backoff_with_jitter(current_backoff: Duration) -> Duration {
    let backoff_ms = current_backoff.as_millis() as i64;
    let mut v = backoff_ms / 2;
    if v == 0 {
        v = 1;
    }
    let jitter = (rand::random::<i64>() % v) - (v / 2);
    let mut sleep_ms = backoff_ms + jitter;
    if sleep_ms < 0 {
        sleep_ms = 1;
    }
    Duration::from_millis(sleep_ms as u64)
}

fn is_retryable_http_response(status: u16, body: &Option<FirehoseResponse>) -> bool {
    if let Some(FirehoseResponse::Error { error_type, .. }) = body {
        if is_retryable_error_code(error_type) {
            return true;
        }
    }
    matches!(status, 408 | 429 | 500..=504)
}

fn is_retryable_transport_error(mut err: &(dyn Error + 'static)) -> bool {
    loop {
        if err
            .downcast_ref::<tower::timeout::error::Elapsed>()
            .is_some()
        {
            return true;
        }
        if err.downcast_ref::<ConnectError>().is_some() {
            return true;
        }
        if err
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_incomplete_message)
        {
            return true;
        }
        match err.source() {
            Some(source) => err = source,
            None => return false,
        }
    }
}

fn wrap_partial_error(message: String, metadata: Option<Vec<MessageMetadata>>) -> BoxError {
    Box::new(TransportErrorWithMetadata {
        original_error: Box::new(FirehosePartialFailureError::new(message)),
        metadata,
    })
}
