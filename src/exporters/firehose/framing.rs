// SPDX-License-Identifier: Apache-2.0

use crate::exporters::otlp::CompressionEncoding;
use crate::exporters::otlp::http_codec::http_encode_body_ref;
use crate::topology::payload::{OTLPFrom, OTLPInto};
use bytes::{Bytes, BytesMut};
use opentelemetry::{KeyValue, global};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{ResourceMetrics, ScopeMetrics};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};
use prost::Message as ProstMessage;
use tower::BoxError;
use tracing::warn;

/// Fixed 4-byte binary header length preceding every Firehose record payload.
pub const HEADER_LEN: usize = 4;

/// Byte 0: Magic byte `0x49` (`b'I'`).
pub const HEADER_MAGIC: u8 = 0x49;

/// Byte 1: Framing format version `0x01`.
pub const HEADER_VERSION: u8 = 0x01;

/// Maximum raw (pre-base64) Firehose record size: 1,000 KiB.
pub const MAX_RECORD_BYTES: usize = 1_024_000;

/// Maximum records per Firehose `PutRecordBatch` request.
pub const MAX_BATCH_RECORDS: usize = 500;

/// Maximum total raw (pre-base64) record data per Firehose `PutRecordBatch` request: 4 MiB.
pub const MAX_BATCH_BYTES: usize = 4_194_304;

/// Byte 2: Signal enum in the 4-byte compact binary record header.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Signal {
    Traces = 0x01,
    Logs = 0x02,
    Metrics = 0x03,
}

impl Signal {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Signal::Traces => "traces",
            Signal::Logs => "logs",
            Signal::Metrics => "metrics",
        }
    }
}

/// Byte 3: Content encoding enum in the 4-byte compact binary record header.
pub const fn content_encoding_byte(compression: &CompressionEncoding) -> u8 {
    match compression {
        CompressionEncoding::None => 0x00,
        CompressionEncoding::Gzip => 0x01,
        CompressionEncoding::Zstd => 0x02,
    }
}

/// Encode an OTLP protobuf request with the 4-byte compact binary record header:
/// `[0x49, 0x01, signal, content_encoding]` followed immediately by the encoded protobuf payload.
pub fn frame_record<T: ProstMessage>(
    signal: Signal,
    compression: &CompressionEncoding,
    msg: &T,
) -> Result<Bytes, BoxError> {
    let payload = http_encode_body_ref(msg, compression)
        .map_err(|e| format!("failed to encode Firehose OTLP payload: {}", e))?;

    let mut framed = BytesMut::with_capacity(HEADER_LEN + payload.len());
    framed.extend_from_slice(&[
        HEADER_MAGIC,
        HEADER_VERSION,
        signal as u8,
        content_encoding_byte(compression),
    ]);
    framed.extend_from_slice(&payload);
    Ok(framed.freeze())
}

/// Trait implemented by OTLP resource types so oversized Firehose records can be split cleanly.
pub trait FirehoseResource: Sized + Clone + Send + Sync + 'static {
    type Request: ProstMessage + OTLPFrom<Vec<Self>> + OTLPInto<Vec<Self>>;
    const SIGNAL: Signal;

    /// Attempt to split a single resource item into two smaller resource items.
    /// Returns `None` if the resource contains a single indivisible telemetry item.
    fn split(self) -> Option<(Self, Self)>;
}

impl FirehoseResource for ResourceSpans {
    type Request = ExportTraceServiceRequest;
    const SIGNAL: Signal = Signal::Traces;

    fn split(mut self) -> Option<(Self, Self)> {
        if self.scope_spans.len() > 1 {
            let mid = self.scope_spans.len() / 2;
            let right_scopes = self.scope_spans.split_off(mid);
            let right = ResourceSpans {
                resource: self.resource.clone(),
                scope_spans: right_scopes,
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        if self.scope_spans.len() == 1 && self.scope_spans[0].spans.len() > 1 {
            let mid = self.scope_spans[0].spans.len() / 2;
            let right_spans = self.scope_spans[0].spans.split_off(mid);
            let right_scope = ScopeSpans {
                scope: self.scope_spans[0].scope.clone(),
                spans: right_spans,
                schema_url: self.scope_spans[0].schema_url.clone(),
            };
            let right = ResourceSpans {
                resource: self.resource.clone(),
                scope_spans: vec![right_scope],
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        None
    }
}

impl FirehoseResource for ResourceLogs {
    type Request = ExportLogsServiceRequest;
    const SIGNAL: Signal = Signal::Logs;

    fn split(mut self) -> Option<(Self, Self)> {
        if self.scope_logs.len() > 1 {
            let mid = self.scope_logs.len() / 2;
            let right_scopes = self.scope_logs.split_off(mid);
            let right = ResourceLogs {
                resource: self.resource.clone(),
                scope_logs: right_scopes,
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        if self.scope_logs.len() == 1 && self.scope_logs[0].log_records.len() > 1 {
            let mid = self.scope_logs[0].log_records.len() / 2;
            let right_logs = self.scope_logs[0].log_records.split_off(mid);
            let right_scope = ScopeLogs {
                scope: self.scope_logs[0].scope.clone(),
                log_records: right_logs,
                schema_url: self.scope_logs[0].schema_url.clone(),
            };
            let right = ResourceLogs {
                resource: self.resource.clone(),
                scope_logs: vec![right_scope],
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        None
    }
}

impl FirehoseResource for ResourceMetrics {
    type Request = ExportMetricsServiceRequest;
    const SIGNAL: Signal = Signal::Metrics;

    fn split(mut self) -> Option<(Self, Self)> {
        if self.scope_metrics.len() > 1 {
            let mid = self.scope_metrics.len() / 2;
            let right_scopes = self.scope_metrics.split_off(mid);
            let right = ResourceMetrics {
                resource: self.resource.clone(),
                scope_metrics: right_scopes,
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        if self.scope_metrics.len() == 1 && self.scope_metrics[0].metrics.len() > 1 {
            let mid = self.scope_metrics[0].metrics.len() / 2;
            let right_metrics = self.scope_metrics[0].metrics.split_off(mid);
            let right_scope = ScopeMetrics {
                scope: self.scope_metrics[0].scope.clone(),
                metrics: right_metrics,
                schema_url: self.scope_metrics[0].schema_url.clone(),
            };
            let right = ResourceMetrics {
                resource: self.resource.clone(),
                scope_metrics: vec![right_scope],
                schema_url: self.schema_url.clone(),
            };
            return Some((self, right));
        }

        None
    }
}

/// Encode a slice of OTLP resources into one or more framed Firehose records, each guaranteed to be
/// `<= max_record_bytes` raw bytes (before base64).
///
/// Oversized batches are recursively split across resources, scopes, and individual items.
/// If a single indivisible item still exceeds `max_record_bytes`, it is dropped with a warning and
/// metric increment so the exporter never crashes or poisons the batch.
pub fn encode_and_split_resources<R: FirehoseResource>(
    resources: Vec<R>,
    compression: &CompressionEncoding,
    max_record_bytes: usize,
) -> Result<Vec<Bytes>, BoxError> {
    if resources.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    let mut stack = vec![resources];

    while let Some(chunk) = stack.pop() {
        if chunk.is_empty() {
            continue;
        }

        let req = R::Request::otlp_from(chunk);

        // Fast path for uncompressed payloads: avoid allocating oversized buffer before splitting.
        let oversized_uncompressed = matches!(compression, CompressionEncoding::None)
            && req.encoded_len() + HEADER_LEN > max_record_bytes;

        let framed_len = if oversized_uncompressed {
            req.encoded_len() + HEADER_LEN
        } else {
            let framed = frame_record(R::SIGNAL, compression, &req)?;
            if framed.len() <= max_record_bytes {
                out.push(framed);
                continue;
            }
            framed.len()
        };

        let mut resources = req.otlp_into();
        if resources.len() > 1 {
            let mid = resources.len() / 2;
            let right = resources.split_off(mid);
            // Push right first so left is popped and emitted in original order.
            stack.push(right);
            stack.push(resources);
        } else if let Some(single) = resources.pop() {
            match single.split() {
                Some((left, right)) => {
                    stack.push(vec![right]);
                    stack.push(vec![left]);
                }
                None => {
                    warn!(
                        signal = R::SIGNAL.as_str(),
                        encoded_bytes = framed_len,
                        max_record_bytes,
                        "Dropping indivisible OTLP item exceeding Firehose max record size"
                    );
                    let dropped_counter = global::meter("exporters")
                        .u64_counter("firehose_oversized_records_dropped")
                        .build();
                    dropped_counter.add(
                        1,
                        &[
                            KeyValue::new("exporter_type", "firehose"),
                            KeyValue::new("telemetry_type", R::SIGNAL.as_str()),
                        ],
                    );
                }
            }
        }
    }

    Ok(out)
}

/// Pack framed records into `PutRecordBatch` groups respecting both the max record count
/// (`<= max_batch_records`) and max total raw byte size (`<= max_batch_bytes`).
pub fn batch_records(
    records: Vec<Bytes>,
    max_batch_records: usize,
    max_batch_bytes: usize,
) -> Vec<Vec<Bytes>> {
    let mut batches = Vec::new();
    let mut curr_batch = Vec::new();
    let mut curr_bytes: usize = 0;

    for record in records {
        let rec_len = record.len();
        if !curr_batch.is_empty()
            && (curr_batch.len() >= max_batch_records || curr_bytes + rec_len > max_batch_bytes)
        {
            batches.push(curr_batch);
            curr_batch = Vec::new();
            curr_bytes = 0;
        }
        curr_bytes += rec_len;
        curr_batch.push(record);
    }

    if !curr_batch.is_empty() {
        batches.push(curr_batch);
    }

    batches
}
