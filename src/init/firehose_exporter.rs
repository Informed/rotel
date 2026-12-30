// SPDX-License-Identifier: Apache-2.0

use crate::exporters::otlp::CompressionEncoding;
use crate::exporters::shared::aws::Region;
use clap::Args;
use serde::Deserialize;

crate::define_exporter_retry_args!(
    FirehoseRetryArgs,
    "firehose-exporter",
    "ROTEL_FIREHOSE_EXPORTER",
    "AWS Firehose Exporter"
);

/// Resolve the default AWS region for the Firehose exporter:
/// `AWS_REGION` -> `AWS_DEFAULT_REGION` -> `us-west-2`.
pub fn default_firehose_region() -> Region {
    std::env::var("AWS_REGION")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("AWS_DEFAULT_REGION")
                .ok()
                .filter(|s| !s.is_empty())
        })
        .and_then(|s| s.parse().ok())
        .unwrap_or(Region::UsWest2)
}

#[derive(Debug, Clone, Args, Deserialize)]
#[serde(default)]
pub struct FirehoseExporterArgs {
    /// AWS Firehose delivery stream name (required when firehose exporter is active)
    #[arg(
        id("FIREHOSE_STREAM_NAME"),
        long("firehose-exporter-stream-name"),
        env = "ROTEL_FIREHOSE_EXPORTER_STREAM_NAME"
    )]
    pub stream_name: Option<String>,

    /// AWS Firehose region (falls back to AWS_REGION -> AWS_DEFAULT_REGION -> us-west-2)
    #[arg(
        id("FIREHOSE_REGION"),
        long("firehose-exporter-region"),
        env = "ROTEL_FIREHOSE_EXPORTER_REGION"
    )]
    pub region: Option<Region>,

    /// AWS Firehose endpoint override (defaults to https://firehose.<region>.amazonaws.com)
    #[arg(
        id("FIREHOSE_ENDPOINT"),
        long("firehose-exporter-endpoint"),
        env = "ROTEL_FIREHOSE_EXPORTER_ENDPOINT"
    )]
    pub endpoint: Option<String>,

    /// Compression encoding for Firehose record payloads (zstd, gzip, or none)
    #[arg(
        id("FIREHOSE_COMPRESSION"),
        value_enum,
        long("firehose-exporter-compression"),
        env = "ROTEL_FIREHOSE_EXPORTER_COMPRESSION",
        default_value = "zstd"
    )]
    pub compression: CompressionEncoding,

    /// AWS Firehose Exporter retry configuration
    #[command(flatten)]
    #[serde(flatten)]
    pub retry: FirehoseRetryArgs,
}

impl FirehoseExporterArgs {
    pub fn resolve_region(&self) -> Region {
        self.region.unwrap_or_else(default_firehose_region)
    }
}

impl Default for FirehoseExporterArgs {
    fn default() -> Self {
        Self {
            stream_name: None,
            region: None,
            endpoint: None,
            compression: CompressionEncoding::Zstd,
            retry: Default::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::init::args::{AgentRun, Exporter};
    use clap::{CommandFactory, Parser};

    #[derive(Debug, Parser)]
    struct TestCli {
        #[command(flatten)]
        agent: AgentRun,
    }

    #[test]
    fn test_firehose_clap_args_unique_and_parseable() {
        TestCli::command().debug_assert();

        let parsed = TestCli::try_parse_from([
            "rotel",
            "--exporter",
            "firehose",
            "--firehose-exporter-stream-name",
            "test-stream",
            "--firehose-exporter-region",
            "us-east-1",
            "--firehose-exporter-endpoint",
            "http://127.0.0.1:4566",
            "--firehose-exporter-compression",
            "gzip",
        ])
        .unwrap();

        assert_eq!(parsed.agent.exporter, Some(Exporter::Firehose));
        assert_eq!(
            parsed.agent.firehose_exporter.stream_name.as_deref(),
            Some("test-stream")
        );
        assert_eq!(
            parsed.agent.firehose_exporter.resolve_region().to_string(),
            "us-east-1"
        );
        assert_eq!(
            parsed.agent.firehose_exporter.endpoint.as_deref(),
            Some("http://127.0.0.1:4566")
        );
        assert_eq!(
            parsed.agent.firehose_exporter.compression,
            CompressionEncoding::Gzip
        );
    }
}
