// SPDX-License-Identifier: Apache-2.0

use http::HeaderValue;
use tower_http::BoxError;

#[derive(Debug, Clone, PartialEq)]
pub enum ContentEncoding {
    None,
    Gzip,
    Zstd,
}

impl TryFrom<&HeaderValue> for ContentEncoding {
    type Error = BoxError;

    fn try_from(value: &HeaderValue) -> Result<Self, Self::Error> {
        if value == "gzip" {
            Ok(ContentEncoding::Gzip)
        } else if value == "zstd" {
            Ok(ContentEncoding::Zstd)
        } else {
            Err(format!("unknown Content-Encoding: {:?}", value).into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_content_encoding_try_from() {
        assert_eq!(
            ContentEncoding::try_from(&HeaderValue::from_static("gzip")).unwrap(),
            ContentEncoding::Gzip
        );
        assert_eq!(
            ContentEncoding::try_from(&HeaderValue::from_static("zstd")).unwrap(),
            ContentEncoding::Zstd
        );
        assert!(ContentEncoding::try_from(&HeaderValue::from_static("br")).is_err());
    }
}
