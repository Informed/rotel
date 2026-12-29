// SPDX-License-Identifier: Apache-2.0

use crate::aws_api::creds::AwsCredsProvider;
use crate::bounded_channel::BoundedReceiver;
use crate::exporters::firehose::errors::{FirehoseDecoder, FirehoseResponse, is_retryable_error};
use crate::exporters::firehose::framing::FirehoseResource;
use crate::exporters::firehose::request_builder::FirehoseRequestBuilder;
use crate::exporters::firehose::response_interceptor::ResponseInterceptor;
use crate::exporters::http::acknowledger::DefaultHTTPAcknowledger;
use crate::exporters::http::client::{
    Client, DEFAULT_POOL_IDLE_TIMEOUT, DEFAULT_POOL_MAX_IDLE_PER_HOST, Protocol,
};
use crate::exporters::http::exporter::Exporter;
use crate::exporters::http::finalizer::SuccessStatusFinalizer;
use crate::exporters::http::metadata_extractor::MessagePayload;
use crate::exporters::http::request_builder_mapper::RequestBuilderMapper;
use crate::exporters::http::request_iter::RequestIterator;
use crate::exporters::http::retry::{RetryConfig, RetryPolicy};
use crate::exporters::http::tls;
use crate::exporters::otlp::CompressionEncoding;
use crate::exporters::shared::aws::Region;
use crate::exporters::shared::aws_signing_service::{AwsSigningService, AwsSigningServiceBuilder};
use crate::topology::flush_control::FlushReceiver;
use crate::topology::payload::Message;
use bytes::Bytes;
use flume::r#async::RecvStream;
use http::Request;
use http_body_util::Full;
use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use opentelemetry_proto::tonic::metrics::v1::ResourceMetrics;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use std::time::Duration;
use tower::retry::Retry as TowerRetry;
use tower::timeout::Timeout;
use tower::{BoxError, ServiceBuilder};

pub mod errors;
pub mod framing;
pub mod request_builder;
mod response_interceptor;

pub type FirehosePayload = MessagePayload<Full<Bytes>>;

type SvcType<RespBody> = TowerRetry<
    RetryPolicy<RespBody>,
    ResponseInterceptor<
        AwsSigningService<Timeout<Client<FirehosePayload, RespBody, FirehoseDecoder>>>,
    >,
>;

pub(crate) type FirehoseExporterType<'a, Resource> = Exporter<
    RequestIterator<
        RequestBuilderMapper<
            RecvStream<'a, Vec<Message<Resource>>>,
            Resource,
            FirehosePayload,
            FirehoseRequestBuilder<Resource>,
        >,
        Vec<Request<FirehosePayload>>,
        FirehosePayload,
    >,
    SvcType<FirehoseResponse>,
    FirehosePayload,
    SuccessStatusFinalizer,
    DefaultHTTPAcknowledger,
>;

#[derive(Clone, Debug)]
pub struct FirehoseExporterConfig {
    pub stream_name: String,
    pub region: Region,
    pub endpoint: Option<String>,
    pub compression: CompressionEncoding,
    pub retry_config: RetryConfig,
}

impl FirehoseExporterConfig {
    pub fn resolved_endpoint(&self) -> String {
        if let Some(endpoint) = &self.endpoint {
            endpoint.clone()
        } else {
            format!("https://firehose.{}.amazonaws.com", self.region)
        }
    }
}

pub struct FirehoseExporterConfigBuilder {
    config: FirehoseExporterConfig,
}

impl FirehoseExporterConfigBuilder {
    pub fn new(
        stream_name: String,
        region: Region,
        compression: CompressionEncoding,
        retry_config: RetryConfig,
    ) -> Self {
        Self {
            config: FirehoseExporterConfig {
                stream_name,
                region,
                endpoint: None,
                compression,
                retry_config,
            },
        }
    }

    pub fn with_endpoint<S: Into<String>>(mut self, endpoint: S) -> Self {
        self.config.endpoint = Some(endpoint.into());
        self
    }

    pub fn set_indefinite_retry(&mut self) {
        self.config.retry_config.indefinite_retry = true;
    }

    pub fn retry_config(&self) -> &RetryConfig {
        &self.config.retry_config
    }

    pub fn config(&self) -> &FirehoseExporterConfig {
        &self.config
    }

    pub fn build(self) -> FirehoseExporterBuilder {
        FirehoseExporterBuilder {
            config: self.config,
        }
    }
}

pub struct FirehoseExporterBuilder {
    config: FirehoseExporterConfig,
}

impl FirehoseExporterBuilder {
    pub(crate) fn build_traces_exporter<'a>(
        self,
        rx: BoundedReceiver<Vec<Message<ResourceSpans>>>,
        flush_receiver: Option<FlushReceiver>,
        aws_creds_provider: AwsCredsProvider,
    ) -> Result<FirehoseExporterType<'a, ResourceSpans>, BoxError> {
        self.build_exporter("traces", rx, flush_receiver, aws_creds_provider)
    }

    pub(crate) fn build_logs_exporter<'a>(
        self,
        rx: BoundedReceiver<Vec<Message<ResourceLogs>>>,
        flush_receiver: Option<FlushReceiver>,
        aws_creds_provider: AwsCredsProvider,
    ) -> Result<FirehoseExporterType<'a, ResourceLogs>, BoxError> {
        self.build_exporter("logs", rx, flush_receiver, aws_creds_provider)
    }

    pub(crate) fn build_metrics_exporter<'a>(
        self,
        rx: BoundedReceiver<Vec<Message<ResourceMetrics>>>,
        flush_receiver: Option<FlushReceiver>,
        aws_creds_provider: AwsCredsProvider,
    ) -> Result<FirehoseExporterType<'a, ResourceMetrics>, BoxError> {
        self.build_exporter("metrics", rx, flush_receiver, aws_creds_provider)
    }

    pub(crate) fn build_internal_metrics_exporter<'a>(
        self,
        rx: BoundedReceiver<Vec<Message<ResourceMetrics>>>,
        flush_receiver: Option<FlushReceiver>,
        aws_creds_provider: AwsCredsProvider,
    ) -> Result<FirehoseExporterType<'a, ResourceMetrics>, BoxError> {
        self.build_exporter("internal_metrics", rx, flush_receiver, aws_creds_provider)
    }

    fn build_exporter<'a, Resource>(
        self,
        telemetry_type: &'static str,
        rx: BoundedReceiver<Vec<Message<Resource>>>,
        flush_receiver: Option<FlushReceiver>,
        aws_creds_provider: AwsCredsProvider,
    ) -> Result<FirehoseExporterType<'a, Resource>, BoxError>
    where
        Resource: FirehoseResource,
    {
        let client = Client::build(
            tls::Config::default(),
            Protocol::Http,
            FirehoseDecoder,
            DEFAULT_POOL_IDLE_TIMEOUT,
            DEFAULT_POOL_MAX_IDLE_PER_HOST,
        )?;

        let endpoint = self.config.resolved_endpoint();
        let req_builder = FirehoseRequestBuilder::new(
            endpoint,
            self.config.stream_name.clone(),
            self.config.compression.clone(),
        )?;

        let retry_layer =
            RetryPolicy::new(self.config.retry_config.clone(), Some(is_retryable_error));
        let retry_broadcast = retry_layer.retry_broadcast();

        let region = self.config.region.to_string();
        let signing_builder =
            AwsSigningServiceBuilder::new("firehose", region.as_str(), aws_creds_provider);

        // Tower stack: Retry -> ResponseInterceptor -> AwsSigningService -> Timeout -> Client
        let signed_client = ServiceBuilder::new()
            .layer_fn(|inner| signing_builder.clone().build(inner))
            .timeout(Duration::from_secs(5))
            .service(client);

        let interceptor = ResponseInterceptor::new(
            signed_client,
            self.config.retry_config,
            retry_broadcast.clone(),
        );

        let svc = ServiceBuilder::new()
            .retry(retry_layer)
            .service(interceptor);

        let enc_stream =
            RequestIterator::new(RequestBuilderMapper::new(rx.into_stream(), req_builder));

        let exp = Exporter::new(
            "firehose",
            telemetry_type,
            enc_stream,
            svc,
            SuccessStatusFinalizer::default(),
            DefaultHTTPAcknowledger::default(),
            flush_receiver,
            retry_broadcast,
            Duration::from_secs(1),
            Duration::from_secs(2),
        );

        Ok(exp)
    }
}

#[cfg(test)]
mod tests {
    extern crate utilities;

    use super::*;
    use crate::aws_api::creds::{AwsCreds, AwsCredsProvider};
    use crate::bounded_channel::bounded;
    use crate::exporters::crypto_init_tests::init_crypto;
    use crate::exporters::firehose::framing::{
        HEADER_LEN, HEADER_MAGIC, HEADER_VERSION, MAX_BATCH_BYTES, MAX_BATCH_RECORDS,
        MAX_RECORD_BYTES, Signal, batch_records, encode_and_split_resources, frame_record,
    };
    use crate::exporters::firehose::request_builder::{
        FIREHOSE_CONTENT_TYPE, FIREHOSE_PUT_RECORD_BATCH_TARGET, PutRecordBatchRequest,
    };
    use crate::exporters::http::request_builder_mapper::BuildRequest;
    use crate::exporters::http::types::ContentEncoding;
    use crate::exporters::otlp::http_codec::http_decode_body;
    use crate::telemetry::RotelCounter;
    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
    use http_body_util::BodyExt;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_test::{assert_err, assert_ok};
    use tokio_util::sync::CancellationToken;
    use utilities::otlp::FakeOTLP;

    #[derive(Clone, Debug)]
    struct RecordedHttpRequest {
        target: Option<String>,
        content_type: Option<String>,
        authorization: Option<String>,
        amz_date: Option<String>,
        security_token: Option<String>,
        body: PutRecordBatchRequest,
    }

    async fn start_mock_firehose_server<F>(
        handler: F,
    ) -> (
        String,
        Arc<Mutex<Vec<RecordedHttpRequest>>>,
        oneshot::Sender<()>,
    )
    where
        F: Fn(usize, &PutRecordBatchRequest) -> (u16, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_clone = recorded.clone();
        let handler = Arc::new(handler);
        let (shut_tx, mut shut_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shut_rx => break,
                    accept_res = listener.accept() => {
                        let Ok((stream, _)) = accept_res else { break; };
                        let io = TokioIo::new(stream);
                        let recorded = recorded_clone.clone();
                        let handler = handler.clone();
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let recorded = recorded.clone();
                                let handler = handler.clone();
                                async move {
                                    let (parts, body) = req.into_parts();
                                    let bytes = body.collect().await.unwrap().to_bytes();
                                    let parsed: PutRecordBatchRequest =
                                        serde_json::from_slice(&bytes).unwrap();
                                    let call_idx = {
                                        let mut guard = recorded.lock().unwrap();
                                        let idx = guard.len();
                                        guard.push(RecordedHttpRequest {
                                            target: parts
                                                .headers
                                                .get("x-amz-target")
                                                .and_then(|v| v.to_str().ok())
                                                .map(|s| s.to_string()),
                                            content_type: parts
                                                .headers
                                                .get("content-type")
                                                .and_then(|v| v.to_str().ok())
                                                .map(|s| s.to_string()),
                                            authorization: parts
                                                .headers
                                                .get("authorization")
                                                .and_then(|v| v.to_str().ok())
                                                .map(|s| s.to_string()),
                                            amz_date: parts
                                                .headers
                                                .get("x-amz-date")
                                                .and_then(|v| v.to_str().ok())
                                                .map(|s| s.to_string()),
                                            security_token: parts
                                                .headers
                                                .get("x-amz-security-token")
                                                .and_then(|v| v.to_str().ok())
                                                .map(|s| s.to_string()),
                                            body: parsed.clone(),
                                        });
                                        idx
                                    };

                                    let (status, resp_body) = handler(call_idx, &parsed);
                                    Ok::<_, std::convert::Infallible>(
                                        http::Response::builder()
                                            .status(status)
                                            .header("content-type", "application/x-amz-json-1.1")
                                            .body(Full::<Bytes>::from(Bytes::from(resp_body)))
                                            .unwrap(),
                                    )
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(io, svc)
                                .await;
                        });
                    }
                }
            }
        });

        (addr, recorded, shut_tx)
    }

    fn test_creds_provider() -> AwsCredsProvider {
        AwsCredsProvider::from_static(AwsCreds::new(
            "AKIAIOSFODNN7EXAMPLE".to_string(),
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            Some("SESSION_TOKEN_TEST".to_string()),
        ))
    }

    #[test]
    fn test_4_byte_binary_header_all_signals_and_encodings() {
        let trace_req = FakeOTLP::trace_service_request_with_spans(1, 3);
        let logs_req = FakeOTLP::logs_service_request_with_logs(1, 3);
        let metrics_req = FakeOTLP::metrics_service_request_with_metrics(1, 3);

        let encodings = [
            (CompressionEncoding::None, 0x00u8, ContentEncoding::None),
            (CompressionEncoding::Gzip, 0x01u8, ContentEncoding::Gzip),
            (CompressionEncoding::Zstd, 0x02u8, ContentEncoding::Zstd),
        ];

        for (comp, expected_enc_byte, decode_ce) in encodings {
            // Traces: signal = 0x01
            let framed = frame_record(Signal::Traces, &comp, &trace_req).unwrap();
            assert_eq!(framed[0], HEADER_MAGIC);
            assert_eq!(framed[0], b'I');
            assert_eq!(framed[1], HEADER_VERSION);
            assert_eq!(framed[2], 0x01);
            assert_eq!(framed[3], expected_enc_byte);
            let decoded: ExportTraceServiceRequest = http_decode_body(
                framed.slice(HEADER_LEN..),
                decode_ce.clone(),
                RotelCounter::NoOpCounter,
                1,
            )
            .unwrap();
            assert_eq!(decoded, trace_req);

            // Logs: signal = 0x02
            let framed = frame_record(Signal::Logs, &comp, &logs_req).unwrap();
            assert_eq!(
                &framed[..HEADER_LEN],
                &[0x49, 0x01, 0x02, expected_enc_byte]
            );
            let decoded: ExportLogsServiceRequest = http_decode_body(
                framed.slice(HEADER_LEN..),
                decode_ce.clone(),
                RotelCounter::NoOpCounter,
                1,
            )
            .unwrap();
            assert_eq!(decoded, logs_req);

            // Metrics: signal = 0x03
            let framed = frame_record(Signal::Metrics, &comp, &metrics_req).unwrap();
            assert_eq!(
                &framed[..HEADER_LEN],
                &[0x49, 0x01, 0x03, expected_enc_byte]
            );
            let decoded: ExportMetricsServiceRequest = http_decode_body(
                framed.slice(HEADER_LEN..),
                decode_ce,
                RotelCounter::NoOpCounter,
                1,
            )
            .unwrap();
            assert_eq!(decoded, metrics_req);
        }
    }

    #[test]
    fn test_batch_splitting_over_500_records() {
        let records: Vec<Bytes> = (0..1_205)
            .map(|i| Bytes::from(format!("rec-{}", i)))
            .collect();

        let batches = batch_records(records, MAX_BATCH_RECORDS, MAX_BATCH_BYTES);
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].len(), 500);
        assert_eq!(batches[1].len(), 500);
        assert_eq!(batches[2].len(), 205);

        // Verify exact order preserved
        assert_eq!(batches[0][0], Bytes::from("rec-0"));
        assert_eq!(batches[1][0], Bytes::from("rec-500"));
        assert_eq!(batches[2][204], Bytes::from("rec-1204"));
    }

    #[test]
    fn test_batch_splitting_over_4_mib() {
        // 6 records of 900,000 bytes each (<= 1,024,000 each, 5,400,000 total > 4,194,304)
        let records: Vec<Bytes> = (0..6)
            .map(|i| Bytes::from(vec![i as u8; 900_000]))
            .collect();

        let batches = batch_records(records, MAX_BATCH_RECORDS, MAX_BATCH_BYTES);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), 4); // 3,600,000 bytes <= 4,194,304
        assert_eq!(batches[1].len(), 2); // 1,800,000 bytes <= 4,194,304

        for batch in &batches {
            let total: usize = batch.iter().map(|r| r.len()).sum();
            assert!(total <= MAX_BATCH_BYTES);
            assert!(batch.len() <= MAX_BATCH_RECORDS);
        }
    }

    #[test]
    fn test_oversized_single_batch_splits_into_valid_records() {
        // Create 10 spans with ~150 KiB of incompressible random-looking data each (uncompressed
        // total ~1.5 MiB > 1,024,000 bytes) inside a SINGLE ResourceSpans/ScopeSpans.
        let mut spans = Vec::new();
        for i in 0..10u8 {
            let payload: String = (0..150_000)
                .map(|j| char::from(b'a' + ((j * 31 + i as usize * 17) % 26) as u8))
                .collect();
            spans.push(Span {
                name: format!("span-{}", i),
                attributes: vec![KeyValue {
                    key: "big".to_string(),
                    value: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(payload)),
                    }),
                    key_strindex: 0,
                }],
                ..Default::default()
            });
        }

        let rs = ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        };

        let records =
            encode_and_split_resources(vec![rs], &CompressionEncoding::None, MAX_RECORD_BYTES)
                .unwrap();
        assert!(
            records.len() >= 2,
            "expected oversized single ResourceSpans to split into multiple records, got {}",
            records.len()
        );

        let mut total_spans = 0usize;
        for rec in &records {
            assert!(rec.len() <= MAX_RECORD_BYTES);
            assert_eq!(&rec[..HEADER_LEN], &[0x49, 0x01, 0x01, 0x00]);
            let decoded: ExportTraceServiceRequest = http_decode_body(
                rec.slice(HEADER_LEN..),
                ContentEncoding::None,
                RotelCounter::NoOpCounter,
                1,
            )
            .unwrap();
            for r in decoded.resource_spans {
                for s in r.scope_spans {
                    total_spans += s.spans.len();
                }
            }
        }
        assert_eq!(
            total_spans, 10,
            "all 10 spans must be preserved across splits"
        );
    }

    #[test]
    fn test_indivisible_oversized_record_is_dropped_without_poisoning_batch() {
        // One huge indivisible log record (> 1,024,000 bytes uncompressed) + one normal log record.
        let huge_log = LogRecord {
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue("x".repeat(1_100_000))),
            }),
            ..Default::default()
        };
        let small_log = LogRecord {
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue("keep-me".to_string())),
            }),
            ..Default::default()
        };

        let rl = ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![huge_log, small_log],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        };

        let records =
            encode_and_split_resources(vec![rl], &CompressionEncoding::None, MAX_RECORD_BYTES)
                .unwrap();
        assert_eq!(
            records.len(),
            1,
            "oversized indivisible log should be dropped while keeping the sibling log"
        );
        let decoded: ExportLogsServiceRequest = http_decode_body(
            records[0].slice(HEADER_LEN..),
            ContentEncoding::None,
            RotelCounter::NoOpCounter,
            1,
        )
        .unwrap();
        assert_eq!(decoded.resource_logs[0].scope_logs[0].log_records.len(), 1);
        assert_eq!(
            decoded.resource_logs[0].scope_logs[0].log_records[0]
                .body
                .as_ref()
                .unwrap()
                .value,
            Some(any_value::Value::StringValue("keep-me".to_string()))
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_mock_server_headers_sigv4_and_wire_payload() {
        init_crypto();

        let (addr, recorded, shut_tx) = start_mock_firehose_server(|_idx, req| {
            let responses: Vec<serde_json::Value> = req
                .records
                .iter()
                .enumerate()
                .map(|(i, _)| serde_json::json!({ "RecordId": format!("rec-{}", i) }))
                .collect();
            (
                200,
                serde_json::json!({
                    "FailedPutCount": 0,
                    "RequestResponses": responses
                })
                .to_string(),
            )
        })
        .await;

        let (tx, rx) = bounded::<Vec<Message<ResourceSpans>>>(10);
        let retry = RetryConfig::new(
            Duration::from_millis(10),
            Duration::from_millis(50),
            Duration::from_millis(500),
            false,
        );
        let exporter = FirehoseExporterConfigBuilder::new(
            "informed-otel-stream".to_string(),
            Region::UsWest2,
            CompressionEncoding::Zstd,
            retry,
        )
        .with_endpoint(addr)
        .build()
        .build_traces_exporter(rx, None, test_creds_provider())
        .unwrap();

        let cancel = CancellationToken::new();
        let jh = tokio::spawn(exporter.start(cancel));

        let traces = FakeOTLP::trace_service_request_with_spans(1, 4);
        tx.send(vec![Message {
            metadata: None,
            request_context: None,
            payload: traces.resource_spans.clone(),
        }])
        .await
        .unwrap();
        drop(tx);

        assert_ok!(jh.await.unwrap());
        let _ = shut_tx.send(());

        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(
            call.target.as_deref(),
            Some(FIREHOSE_PUT_RECORD_BATCH_TARGET)
        );
        assert_eq!(call.content_type.as_deref(), Some(FIREHOSE_CONTENT_TYPE));
        assert_eq!(call.security_token.as_deref(), Some("SESSION_TOKEN_TEST"));
        assert!(call.amz_date.is_some());

        let auth = call.authorization.as_deref().unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 "));
        assert!(auth.contains("Credential=AKIAIOSFODNN7EXAMPLE/"));
        assert!(auth.contains("/us-west-2/firehose/aws4_request"));

        assert_eq!(call.body.delivery_stream_name, "informed-otel-stream");
        assert_eq!(call.body.records.len(), 1);

        let raw = BASE64_STANDARD.decode(&call.body.records[0].data).unwrap();
        assert_eq!(&raw[..HEADER_LEN], &[0x49, 0x01, 0x01, 0x02]); // traces + zstd
        let decoded: ExportTraceServiceRequest = http_decode_body(
            Bytes::from(raw).slice(HEADER_LEN..),
            ContentEncoding::Zstd,
            RotelCounter::NoOpCounter,
            1,
        )
        .unwrap();
        assert_eq!(decoded, traces);
    }

    #[test_log::test(tokio::test)]
    async fn test_http_200_partial_failure_retries_only_failed_records() {
        init_crypto();

        // Build a request with 3 distinct records inside a single PutRecordBatch call,
        // have attempt 0 return HTTP 200 OK with record 1 failing (ServiceUnavailableException),
        // and verify attempt 1 retries ONLY record 1 (and succeeds!).
        let (addr, recorded, shut_tx) = start_mock_firehose_server(|call_idx, req| {
            if call_idx == 0 {
                assert_eq!(req.records.len(), 3);
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 1,
                        "RequestResponses": [
                            { "RecordId": "ok-0" },
                            {
                                "ErrorCode": "ServiceUnavailableException",
                                "ErrorMessage": "Slow down"
                            },
                            { "RecordId": "ok-2" }
                        ]
                    })
                    .to_string(),
                )
            } else {
                assert_eq!(req.records.len(), 1);
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 0,
                        "RequestResponses": [
                            { "RecordId": "ok-1-retried" }
                        ]
                    })
                    .to_string(),
                )
            }
        })
        .await;

        let req_builder = FirehoseRequestBuilder::<ResourceSpans>::new(
            addr,
            "partial-retry-stream".to_string(),
            CompressionEncoding::None,
        )
        .unwrap();

        let rec0 = Bytes::from_static(b"\x49\x01\x01\x00record-zero");
        let rec1 = Bytes::from_static(b"\x49\x01\x01\x00record-one-will-fail");
        let rec2 = Bytes::from_static(b"\x49\x01\x01\x00record-two");

        let reqs = req_builder
            .build_requests_from_records(vec![rec0.clone(), rec1.clone(), rec2.clone()], None)
            .unwrap();
        assert_eq!(reqs.len(), 1);

        let retry_cfg = RetryConfig::new(
            Duration::from_millis(10),
            Duration::from_millis(50),
            Duration::from_secs(2),
            false,
        );
        let client = Client::build(
            tls::Config::default(),
            Protocol::Http,
            FirehoseDecoder,
            DEFAULT_POOL_IDLE_TIMEOUT,
            DEFAULT_POOL_MAX_IDLE_PER_HOST,
        )
        .unwrap();
        let retry_layer = RetryPolicy::new(retry_cfg.clone(), Some(is_retryable_error));
        let retry_broadcast = retry_layer.retry_broadcast();
        let signing_builder =
            AwsSigningServiceBuilder::new("firehose", "us-west-2", test_creds_provider());

        let signed_client = ServiceBuilder::new()
            .layer_fn(|inner| signing_builder.clone().build(inner))
            .timeout(Duration::from_secs(5))
            .service(client);
        let interceptor = ResponseInterceptor::new(signed_client, retry_cfg, retry_broadcast);
        let mut svc = ServiceBuilder::new()
            .retry(retry_layer)
            .service(interceptor);

        use tower::{Service, ServiceExt};
        let resp = svc
            .ready()
            .await
            .unwrap()
            .call(reqs.into_iter().next().unwrap())
            .await;
        assert_ok!(resp);
        let _ = shut_tx.send(());

        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 2, "expected initial call + 1 partial retry");

        // Initial call had all 3 records
        assert_eq!(calls[0].body.records.len(), 3);

        // Retry call had ONLY record 1, and was freshly SigV4 signed!
        assert_eq!(calls[1].body.records.len(), 1);
        assert_eq!(calls[1].body.records[0].data, BASE64_STANDARD.encode(&rec1));
        assert_eq!(
            calls[1].target.as_deref(),
            Some(FIREHOSE_PUT_RECORD_BATCH_TARGET)
        );
        assert!(
            calls[1]
                .authorization
                .as_deref()
                .unwrap()
                .contains("/us-west-2/firehose/aws4_request")
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_http_200_non_retryable_partial_failure_does_not_resend_full_batch() {
        init_crypto();

        let (addr, recorded, shut_tx) = start_mock_firehose_server(|_idx, _req| {
            (
                200,
                serde_json::json!({
                    "FailedPutCount": 1,
                    "RequestResponses": [
                        { "RecordId": "ok-0" },
                        {
                            "ErrorCode": "InvalidArgumentException",
                            "ErrorMessage": "Malformed record"
                        }
                    ]
                })
                .to_string(),
            )
        })
        .await;

        let req_builder = FirehoseRequestBuilder::<ResourceSpans>::new(
            addr,
            "perm-fail-stream".to_string(),
            CompressionEncoding::None,
        )
        .unwrap();

        let reqs = req_builder
            .build_requests_from_records(
                vec![
                    Bytes::from_static(b"\x49\x01\x01\x00ok"),
                    Bytes::from_static(b"\x49\x01\x01\x00bad"),
                ],
                None,
            )
            .unwrap();

        let retry_cfg = RetryConfig::new(
            Duration::from_millis(10),
            Duration::from_millis(50),
            Duration::from_millis(200),
            false,
        );
        let client = Client::build(
            tls::Config::default(),
            Protocol::Http,
            FirehoseDecoder,
            DEFAULT_POOL_IDLE_TIMEOUT,
            DEFAULT_POOL_MAX_IDLE_PER_HOST,
        )
        .unwrap();
        let retry_layer = RetryPolicy::new(retry_cfg.clone(), Some(is_retryable_error));
        let retry_broadcast = retry_layer.retry_broadcast();
        let signing_builder =
            AwsSigningServiceBuilder::new("firehose", "us-west-2", test_creds_provider());

        let signed_client = ServiceBuilder::new()
            .layer_fn(|inner| signing_builder.clone().build(inner))
            .timeout(Duration::from_secs(5))
            .service(client);
        let interceptor = ResponseInterceptor::new(signed_client, retry_cfg, retry_broadcast);
        let mut svc = ServiceBuilder::new()
            .retry(retry_layer)
            .service(interceptor);

        use tower::{Service, ServiceExt};
        let resp = svc
            .ready()
            .await
            .unwrap()
            .call(reqs.into_iter().next().unwrap())
            .await;
        assert_err!(resp);
        let _ = shut_tx.send(());

        // Crucial: outer TowerRetry MUST NOT re-send the whole original batch!
        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 1);
    }

    #[test]
    fn test_request_builder_builds_multi_batch_for_oversized_input() {
        let builder = FirehoseRequestBuilder::<ResourceSpans>::new(
            "http://127.0.0.1:4566".to_string(),
            "test-stream".to_string(),
            CompressionEncoding::None,
        )
        .unwrap();

        // Build 1 message with 600 tiny records passed via build_requests_from_records
        let records: Vec<Bytes> = (0..600)
            .map(|i| Bytes::from(format!("\x49\x01\x01\x00r{}", i)))
            .collect();
        let reqs = builder.build_requests_from_records(records, None).unwrap();
        assert_eq!(reqs.len(), 2);

        // Also test BuildRequest trait directly with a small message
        let msg = Message {
            metadata: None,
            request_context: None,
            payload: FakeOTLP::trace_service_request().resource_spans,
        };
        let built = builder.build(vec![msg]).unwrap();
        assert_eq!(built.len(), 1);
        assert_eq!(
            built[0].headers().get("x-amz-target").unwrap(),
            FIREHOSE_PUT_RECORD_BATCH_TARGET
        );
        assert_eq!(
            built[0].headers().get("content-type").unwrap(),
            FIREHOSE_CONTENT_TYPE
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_logs_and_metrics_exporters_end_to_end() {
        init_crypto();

        let (addr, recorded, shut_tx) = start_mock_firehose_server(|_idx, req| {
            let responses: Vec<serde_json::Value> = req
                .records
                .iter()
                .enumerate()
                .map(|(i, _)| serde_json::json!({ "RecordId": format!("rec-{}", i) }))
                .collect();
            (
                200,
                serde_json::json!({
                    "FailedPutCount": 0,
                    "RequestResponses": responses
                })
                .to_string(),
            )
        })
        .await;

        let retry = RetryConfig::new(
            Duration::from_millis(10),
            Duration::from_millis(50),
            Duration::from_millis(500),
            false,
        );

        // Logs with gzip
        let (logs_tx, logs_rx) = bounded::<Vec<Message<ResourceLogs>>>(10);
        let logs_exp = FirehoseExporterConfigBuilder::new(
            "otel-stream".to_string(),
            Region::UsWest2,
            CompressionEncoding::Gzip,
            retry.clone(),
        )
        .with_endpoint(addr.clone())
        .build()
        .build_logs_exporter(logs_rx, None, test_creds_provider())
        .unwrap();

        let logs_req = FakeOTLP::logs_service_request_with_logs(1, 2);
        let jh_logs = tokio::spawn(logs_exp.start(CancellationToken::new()));
        logs_tx
            .send(vec![Message {
                metadata: None,
                request_context: None,
                payload: logs_req.resource_logs.clone(),
            }])
            .await
            .unwrap();
        drop(logs_tx);
        assert_ok!(jh_logs.await.unwrap());

        // Metrics with identity (none)
        let (metrics_tx, metrics_rx) = bounded::<Vec<Message<ResourceMetrics>>>(10);
        let metrics_exp = FirehoseExporterConfigBuilder::new(
            "otel-stream".to_string(),
            Region::UsWest2,
            CompressionEncoding::None,
            retry,
        )
        .with_endpoint(addr)
        .build()
        .build_metrics_exporter(metrics_rx, None, test_creds_provider())
        .unwrap();

        let metrics_req = FakeOTLP::metrics_service_request_with_metrics(1, 2);
        let jh_metrics = tokio::spawn(metrics_exp.start(CancellationToken::new()));
        metrics_tx
            .send(vec![Message {
                metadata: None,
                request_context: None,
                payload: metrics_req.resource_metrics.clone(),
            }])
            .await
            .unwrap();
        drop(metrics_tx);
        assert_ok!(jh_metrics.await.unwrap());

        let _ = shut_tx.send(());

        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 2);

        let raw_logs = BASE64_STANDARD
            .decode(&calls[0].body.records[0].data)
            .unwrap();
        assert_eq!(&raw_logs[..HEADER_LEN], &[0x49, 0x01, 0x02, 0x01]); // logs + gzip
        let decoded_logs: ExportLogsServiceRequest = http_decode_body(
            Bytes::from(raw_logs).slice(HEADER_LEN..),
            ContentEncoding::Gzip,
            RotelCounter::NoOpCounter,
            1,
        )
        .unwrap();
        assert_eq!(decoded_logs, logs_req);

        let raw_metrics = BASE64_STANDARD
            .decode(&calls[1].body.records[0].data)
            .unwrap();
        assert_eq!(&raw_metrics[..HEADER_LEN], &[0x49, 0x01, 0x03, 0x00]); // metrics + none
        let decoded_metrics: ExportMetricsServiceRequest = http_decode_body(
            Bytes::from(raw_metrics).slice(HEADER_LEN..),
            ContentEncoding::None,
            RotelCounter::NoOpCounter,
            1,
        )
        .unwrap();
        assert_eq!(decoded_metrics, metrics_req);
    }

    #[test_log::test(tokio::test)]
    async fn test_multi_round_partial_failure_and_ack() {
        init_crypto();
        use crate::topology::payload::{KafkaAcknowledgement, KafkaMetadata, MessageMetadata};

        let (addr, recorded, shut_tx) = start_mock_firehose_server(|call_idx, req| match call_idx {
            0 => {
                assert_eq!(req.records.len(), 3);
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 2,
                        "RequestResponses": [
                            { "ErrorCode": "InternalFailure", "ErrorMessage": "transient" },
                            { "RecordId": "ok-1" },
                            { "ErrorCode": "ServiceUnavailableException", "ErrorMessage": "slow down" }
                        ]
                    })
                    .to_string(),
                )
            }
            1 => {
                assert_eq!(req.records.len(), 2);
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 1,
                        "RequestResponses": [
                            { "RecordId": "ok-0-retry" },
                            { "ErrorCode": "ThrottlingException", "ErrorMessage": "throttled" }
                        ]
                    })
                    .to_string(),
                )
            }
            _ => {
                assert_eq!(req.records.len(), 1);
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 0,
                        "RequestResponses": [
                            { "RecordId": "ok-2-retry" }
                        ]
                    })
                    .to_string(),
                )
            }
        })
        .await;

        let (ack_tx, mut ack_rx) = bounded(2);
        let metadata = MessageMetadata::kafka(KafkaMetadata {
            offset: 42,
            partition: 0,
            topic_id: 1,
            ack_chan: Some(ack_tx),
        });

        let req_builder = FirehoseRequestBuilder::<ResourceSpans>::new(
            addr,
            "multi-round-stream".to_string(),
            CompressionEncoding::None,
        )
        .unwrap();

        let rec0 = Bytes::from_static(b"\x49\x01\x01\x00rec-0");
        let rec1 = Bytes::from_static(b"\x49\x01\x01\x00rec-1");
        let rec2 = Bytes::from_static(b"\x49\x01\x01\x00rec-2");
        let reqs = req_builder
            .build_requests_from_records(
                vec![rec0.clone(), rec1.clone(), rec2.clone()],
                Some(vec![metadata]),
            )
            .unwrap();

        let retry_cfg = RetryConfig::new(
            Duration::from_millis(5),
            Duration::from_millis(20),
            Duration::from_secs(2),
            false,
        );
        let client = Client::build(
            tls::Config::default(),
            Protocol::Http,
            FirehoseDecoder,
            DEFAULT_POOL_IDLE_TIMEOUT,
            DEFAULT_POOL_MAX_IDLE_PER_HOST,
        )
        .unwrap();
        let retry_layer = RetryPolicy::new(retry_cfg.clone(), Some(is_retryable_error));
        let retry_broadcast = retry_layer.retry_broadcast();
        let signing_builder =
            AwsSigningServiceBuilder::new("firehose", "us-west-2", test_creds_provider());

        let signed_client = ServiceBuilder::new()
            .layer_fn(|inner| signing_builder.clone().build(inner))
            .timeout(Duration::from_secs(5))
            .service(client);
        let interceptor = ResponseInterceptor::new(signed_client, retry_cfg, retry_broadcast);
        let mut svc = ServiceBuilder::new()
            .retry(retry_layer)
            .service(interceptor);

        use crate::exporters::http::acknowledger::Acknowledger;
        use tower::{Service, ServiceExt};
        let resp = svc
            .ready()
            .await
            .unwrap()
            .call(reqs.into_iter().next().unwrap())
            .await
            .unwrap();
        DefaultHTTPAcknowledger::default().acknowledge(&resp).await;
        let _ = shut_tx.send(());

        let ack = tokio::time::timeout(Duration::from_secs(1), ack_rx.next())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(ack, KafkaAcknowledgement::Ack(a) if a.offset == 42));

        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[1].body.records.len(), 2);
        assert_eq!(calls[1].body.records[0].data, BASE64_STANDARD.encode(&rec0));
        assert_eq!(calls[1].body.records[1].data, BASE64_STANDARD.encode(&rec2));
        assert_eq!(calls[2].body.records.len(), 1);
        assert_eq!(calls[2].body.records[0].data, BASE64_STANDARD.encode(&rec2));
    }

    #[test_log::test(tokio::test)]
    async fn test_whole_request_503_retries_via_tower_retry() {
        init_crypto();

        let (addr, recorded, shut_tx) = start_mock_firehose_server(|call_idx, req| {
            if call_idx == 0 {
                (
                    503,
                    r#"{"__type":"ServiceUnavailableException","message":"Try again"}"#.to_string(),
                )
            } else {
                let responses: Vec<serde_json::Value> = req
                    .records
                    .iter()
                    .enumerate()
                    .map(|(i, _)| serde_json::json!({ "RecordId": format!("rec-{}", i) }))
                    .collect();
                (
                    200,
                    serde_json::json!({
                        "FailedPutCount": 0,
                        "RequestResponses": responses
                    })
                    .to_string(),
                )
            }
        })
        .await;

        let (tx, rx) = bounded::<Vec<Message<ResourceSpans>>>(10);
        let retry = RetryConfig::new(
            Duration::from_millis(10),
            Duration::from_millis(30),
            Duration::from_secs(2),
            false,
        );
        let exporter = FirehoseExporterConfigBuilder::new(
            "retry-stream".to_string(),
            Region::UsWest2,
            CompressionEncoding::Zstd,
            retry,
        )
        .with_endpoint(addr)
        .build()
        .build_traces_exporter(rx, None, test_creds_provider())
        .unwrap();

        let jh = tokio::spawn(exporter.start(CancellationToken::new()));
        tx.send(vec![Message {
            metadata: None,
            request_context: None,
            payload: FakeOTLP::trace_service_request().resource_spans,
        }])
        .await
        .unwrap();
        drop(tx);

        assert_ok!(jh.await.unwrap());
        let _ = shut_tx.send(());

        let calls = recorded.lock().unwrap();
        assert_eq!(calls.len(), 2);
    }
}
