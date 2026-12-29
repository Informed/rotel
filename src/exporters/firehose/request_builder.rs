// SPDX-License-Identifier: Apache-2.0

use crate::exporters::firehose::FirehosePayload;
use crate::exporters::firehose::framing::{
    FirehoseResource, MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_RECORD_BYTES, batch_records,
    encode_and_split_resources,
};
use crate::exporters::http::request_builder_mapper::BuildRequest;
use crate::exporters::otlp::CompressionEncoding;
use crate::topology::payload::{Message, MessageMetadata};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Method, Request, Uri};
use http_body_util::Full;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use tower::BoxError;

pub const FIREHOSE_PUT_RECORD_BATCH_TARGET: &str = "Firehose_20150804.PutRecordBatch";
pub const FIREHOSE_CONTENT_TYPE: &str = "application/x-amz-json-1.1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FirehoseRecord {
    #[serde(rename = "Data")]
    pub data: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PutRecordBatchRequest {
    #[serde(rename = "DeliveryStreamName")]
    pub delivery_stream_name: String,
    #[serde(rename = "Records")]
    pub records: Vec<FirehoseRecord>,
}

#[derive(Clone)]
pub struct FirehoseRequestBuilder<Resource> {
    uri: Uri,
    base_headers: HeaderMap,
    stream_name: String,
    compression: CompressionEncoding,
    _phantom: PhantomData<Resource>,
}

impl<Resource> FirehoseRequestBuilder<Resource> {
    pub fn new(
        endpoint: String,
        stream_name: String,
        compression: CompressionEncoding,
    ) -> Result<Self, BoxError> {
        let parsed_url: url::Url = endpoint
            .parse()
            .map_err(|e| format!("failed to parse Firehose endpoint {}: {}", endpoint, e))?;
        let uri: Uri = parsed_url.to_string().parse()?;

        let mut base_headers = HeaderMap::new();
        base_headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static(FIREHOSE_CONTENT_TYPE),
        );
        base_headers.insert(
            "X-Amz-Target",
            HeaderValue::from_static(FIREHOSE_PUT_RECORD_BATCH_TARGET),
        );

        Ok(Self {
            uri,
            base_headers,
            stream_name,
            compression,
            _phantom: PhantomData,
        })
    }

    pub fn build_requests_from_records(
        &self,
        records: Vec<Bytes>,
        mut metadata: Option<Vec<MessageMetadata>>,
    ) -> Result<Vec<Request<FirehosePayload>>, BoxError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let batches = batch_records(records, MAX_BATCH_RECORDS, MAX_BATCH_BYTES);
        let total_batches = batches.len();
        let mut reqs = Vec::with_capacity(total_batches);

        for (idx, batch) in batches.into_iter().enumerate() {
            let encoded_records: Vec<FirehoseRecord> = batch
                .into_iter()
                .map(|raw| FirehoseRecord {
                    data: BASE64_STANDARD.encode(&raw),
                })
                .collect();

            let body_bytes = serde_json::to_vec(&PutRecordBatchRequest {
                delivery_stream_name: self.stream_name.clone(),
                records: encoded_records,
            })?;

            let mut req_builder = Request::builder()
                .uri(self.uri.clone())
                .method(Method::POST);

            let builder_headers = req_builder.headers_mut().unwrap();
            for (k, v) in self.base_headers.iter() {
                builder_headers.insert(k, v.clone());
            }

            let request = req_builder.body(Full::from(Bytes::from(body_bytes)))?;

            // Proper metadata assignment for reference counting:
            // - Single batch: take metadata (no cloning needed)
            // - Multiple batches: clone for earlier batches, take for last
            let batch_metadata = if idx == total_batches - 1 {
                metadata.take()
            } else {
                metadata.clone()
            };

            let (parts, body) = request.into_parts();
            let payload = FirehosePayload::new(body, batch_metadata);
            reqs.push(Request::from_parts(parts, payload));
        }

        Ok(reqs)
    }
}

impl<Resource> BuildRequest<Resource, FirehosePayload> for FirehoseRequestBuilder<Resource>
where
    Resource: FirehoseResource,
{
    type Output = Vec<Request<FirehosePayload>>;

    fn build(&self, input: Vec<Message<Resource>>) -> Result<Self::Output, BoxError> {
        let mut resources = Vec::new();
        let mut metadata_list = Vec::new();

        for msg in input {
            if let Some(meta) = msg.metadata {
                metadata_list.push(meta);
            }
            resources.extend(msg.payload);
        }

        if resources.is_empty() {
            return Ok(Vec::new());
        }

        let metadata = if metadata_list.is_empty() {
            None
        } else {
            Some(metadata_list)
        };

        let records = encode_and_split_resources(resources, &self.compression, MAX_RECORD_BYTES)?;
        self.build_requests_from_records(records, metadata)
    }
}
