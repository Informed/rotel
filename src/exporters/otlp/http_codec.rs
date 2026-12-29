// SPDX-License-Identifier: Apache-2.0

use crate::exporters::http::types::ContentEncoding;
use crate::exporters::otlp::CompressionEncoding;
use crate::exporters::otlp::errors::ExporterError;
use crate::telemetry::{Counter, RotelCounter};
use bytes::{Bytes, BytesMut};
use flate2::Compression as GZCompression;
use flate2::read::GzEncoder;
use flate2::write::GzDecoder;
use opentelemetry::KeyValue;
use std::io::{Read, Write};

pub fn http_decode_body<T: prost::Message + Default>(
    body: Bytes,
    encoding: ContentEncoding,
    failed: RotelCounter<u64>,
    count: u64,
) -> Result<T, ExporterError> {
    match encoding {
        ContentEncoding::None => match T::decode(body) {
            Ok(r) => Ok(r),
            Err(e) => {
                failed.add(count, &[KeyValue::new("error", "http.decode")]);
                Err(ExporterError::Generic(format!(
                    "failed to decode response: {}",
                    e
                )))
            }
        },
        ContentEncoding::Gzip => {
            let buf_out = Vec::new();
            let mut dec = GzDecoder::new(buf_out);
            if let Err(e) = dec.write_all(body.as_ref()) {
                failed.add(count, &[KeyValue::new("error", "http.decode.gzip")]);
                return Err(ExporterError::Generic(format!(
                    "failed to gzip decode response: {}",
                    e
                )));
            }

            match dec.finish() {
                Ok(buf) => match T::decode(Bytes::from(buf)) {
                    Ok(r) => Ok(r),
                    Err(e) => {
                        failed.add(count, &[KeyValue::new("error", "http.decode")]);
                        Err(ExporterError::Generic(format!(
                            "failed to decode response: {}",
                            e
                        )))
                    }
                },
                Err(e) => {
                    failed.add(count, &[KeyValue::new("error", "http.decode.gzip")]);
                    Err(ExporterError::Generic(format!(
                        "failed to finish gzip decode of response: {}",
                        e
                    )))
                }
            }
        }
        ContentEncoding::Zstd => match zstd::stream::decode_all(body.as_ref()) {
            Ok(buf) => match T::decode(Bytes::from(buf)) {
                Ok(r) => Ok(r),
                Err(e) => {
                    failed.add(count, &[KeyValue::new("error", "http.decode")]);
                    Err(ExporterError::Generic(format!(
                        "failed to decode response: {}",
                        e
                    )))
                }
            },
            Err(e) => {
                failed.add(count, &[KeyValue::new("error", "http.decode.zstd")]);
                Err(ExporterError::Generic(format!(
                    "failed to zstd decode response: {}",
                    e
                )))
            }
        },
    }
}

pub fn http_encode_body<T>(
    msg: T,
    compression: &CompressionEncoding,
) -> Result<Bytes, Box<dyn std::error::Error>>
where
    T: prost::Message,
{
    http_encode_body_ref(&msg, compression)
}

pub fn http_encode_body_ref<T>(
    msg: &T,
    compression: &CompressionEncoding,
) -> Result<Bytes, Box<dyn std::error::Error>>
where
    T: prost::Message,
{
    let mut uncompressed = BytesMut::with_capacity(msg.encoded_len());

    msg.encode(&mut uncompressed).unwrap();

    match compression {
        CompressionEncoding::None => Ok(uncompressed.freeze()),
        CompressionEncoding::Gzip => {
            let mut gz = GzEncoder::new(&uncompressed[..], GZCompression::default());
            let mut buffer = Vec::new();

            if let Err(e) = gz.read_to_end(&mut buffer) {
                return Err(format!("unable to gzip encode buffer: {}", e).into());
            }

            Ok(Bytes::from(buffer))
        }
        CompressionEncoding::Zstd => {
            let buffer =
                zstd::stream::encode_all(&uncompressed[..], zstd::DEFAULT_COMPRESSION_LEVEL)
                    .map_err(|e| format!("unable to zstd encode buffer: {}", e))?;

            Ok(Bytes::from(buffer))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use utilities::otlp::FakeOTLP;

    #[test]
    fn test_http_codec_zstd_roundtrip() {
        let msg = FakeOTLP::trace_service_request_with_spans(1, 5);
        let encoded = http_encode_body(msg.clone(), &CompressionEncoding::Zstd).unwrap();
        let decoded: ExportTraceServiceRequest =
            http_decode_body(encoded, ContentEncoding::Zstd, RotelCounter::NoOpCounter, 1).unwrap();
        assert_eq!(decoded, msg);
    }
}
