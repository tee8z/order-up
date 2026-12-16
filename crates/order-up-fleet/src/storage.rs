//! Object-storage abstraction for watching Litestream LTX prefixes.
//!
//! Includes:
//! - [`LocalLtxStore`]: filesystem backend (`<root>/<dev_id>/ltx/...`) for tests & local dev.
//! - [`S3LtxStore`]: S3-compatible HTTP backend (AWS S3, R2, MinIO, Garage) using
//!   `reqwest` + AWS Signature V4 (`ListObjectsV2` + `GetObject`) with zero heavy SDK bloat.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use sha2::{Digest, Sha256};
use time::{format_description::FormatItem, macros::format_description, OffsetDateTime};

use crate::auth::hmac_sha256;
use crate::ltx::{parse_ltx_object_key, LtxObjectRef};

const AWS_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

const AWS_PATH_ENCODE_SET: &AsciiSet = &AWS_ENCODE_SET.remove(b'/');

const AMZ_DATE_FMT: &[FormatItem<'static>] =
    format_description!("[year][month][day]T[hour][minute][second]Z");
const SHORT_DATE_FMT: &[FormatItem<'static>] = format_description!("[year][month][day]");

/// Read-only object store interface for Litestream LTX replication prefixes.
#[async_trait]
pub trait LtxObjectStore: Send + Sync {
    /// Discovers developer IDs present under the configured root prefix.
    async fn list_developers(&self) -> Result<Vec<String>>;

    /// Lists all LTX objects for `dev_id` across compaction levels.
    async fn list_ltx_files(&self, dev_id: &str) -> Result<Vec<LtxObjectRef>>;

    /// Downloads raw bytes for one LTX object key.
    async fn get_object(&self, key: &str) -> Result<Vec<u8>>;
}

/// Validate developer ID segment against path traversal or control characters.
pub fn is_valid_dev_id(dev_id: &str) -> bool {
    !dev_id.is_empty()
        && dev_id.len() <= 64
        && !dev_id.starts_with('.')
        && dev_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Local directory backend watching `<root>/<dev_id>/ltx/<level>/<txid>.ltx`
/// (and also `<root>/<dev_id>/<level>/<txid>.ltx`).
#[derive(Debug, Clone)]
pub struct LocalLtxStore {
    root: PathBuf,
}

impl LocalLtxStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn collect_ltx_recursive(base: &Path, dir: &Path, out: &mut Vec<LtxObjectRef>) -> Result<()> {
        if !dir.is_dir() {
            return Ok(());
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                Self::collect_ltx_recursive(base, &path, out)?;
            } else if kind.is_file() {
                if let Ok(rel) = path.strip_prefix(base) {
                    let Some(rel_str) = rel.to_str() else {
                        continue;
                    };
                    if let Some(parsed) = parse_ltx_object_key(rel_str) {
                        out.push(parsed);
                    }
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl LtxObjectStore for LocalLtxStore {
    async fn list_developers(&self) -> Result<Vec<String>> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            if !root.exists() {
                return Ok(Vec::new());
            }
            let mut devs = BTreeSet::new();
            for entry in fs::read_dir(&root)
                .with_context(|| format!("cannot read local LTX root {}", root.display()))?
            {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    if let Some(name) = entry.file_name().to_str() {
                        if is_valid_dev_id(name) {
                            devs.insert(name.to_owned());
                        }
                    }
                }
            }
            Ok(devs.into_iter().collect())
        })
        .await?
    }

    async fn list_ltx_files(&self, dev_id: &str) -> Result<Vec<LtxObjectRef>> {
        if !is_valid_dev_id(dev_id) {
            bail!("invalid dev_id `{dev_id}`");
        }
        let root = self.root.clone();
        let dev_dir = root.join(dev_id);
        tokio::task::spawn_blocking(move || {
            let mut refs = Vec::new();
            if !dev_dir.is_symlink() {
                Self::collect_ltx_recursive(&root, &dev_dir, &mut refs)?;
            }
            refs.sort_by(|a, b| {
                a.min_txid
                    .cmp(&b.min_txid)
                    .then_with(|| a.max_txid.cmp(&b.max_txid))
                    .then_with(|| a.level.cmp(&b.level))
            });
            Ok(refs)
        })
        .await?
    }

    async fn get_object(&self, key: &str) -> Result<Vec<u8>> {
        let rel = Path::new(key);
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            bail!("unsafe local LTX object key `{key}`");
        }
        let path = self.root.join(rel);
        tokio::fs::read(&path)
            .await
            .with_context(|| format!("cannot read local LTX object {}", path.display()))
    }
}

/// S3-compatible read-only Litestream LTX store signed with AWS Signature V4.
#[derive(Clone)]
pub struct S3LtxStore {
    client: reqwest::Client,
    endpoint: url::Url,
    bucket: String,
    prefix: String,
    region: String,
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
    force_path_style: bool,
}

impl S3LtxStore {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint: &str,
        bucket: String,
        prefix: String,
        region: String,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
        force_path_style: bool,
    ) -> Result<Self> {
        let parsed = url::Url::parse(endpoint)
            .with_context(|| format!("invalid S3 endpoint URL `{endpoint}`"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            bail!("S3 endpoint must use http or https");
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()?;
        let normalized_prefix = prefix.trim_matches('/').to_owned();
        Ok(Self {
            client,
            endpoint: parsed,
            bucket,
            prefix: normalized_prefix,
            region,
            access_key_id,
            secret_access_key,
            session_token,
            force_path_style,
        })
    }

    fn build_request_url(&self, object_key: Option<&str>) -> Result<(String, String, String)> {
        let scheme = self.endpoint.scheme();
        let base_host = self
            .endpoint
            .host_str()
            .ok_or_else(|| anyhow!("S3 endpoint missing host"))?;
        let port_suffix = self
            .endpoint
            .port()
            .map(|p| format!(":{p}"))
            .unwrap_or_default();

        let (host, raw_path) = if self.force_path_style {
            let host = format!("{base_host}{port_suffix}");
            let path = match object_key {
                Some(k) if !k.is_empty() => {
                    format!("/{}/{}", self.bucket, k.trim_start_matches('/'))
                }
                _ => format!("/{}/", self.bucket),
            };
            (host, path)
        } else {
            let host = format!("{}.{base_host}{port_suffix}", self.bucket);
            let path = match object_key {
                Some(k) if !k.is_empty() => format!("/{}", k.trim_start_matches('/')),
                _ => "/".to_owned(),
            };
            (host, path)
        };

        let canonical_uri = utf8_percent_encode(&raw_path, AWS_PATH_ENCODE_SET).to_string();
        let url_base = format!("{scheme}://{host}{canonical_uri}");
        Ok((url_base, host, canonical_uri))
    }

    async fn signed_get(
        &self,
        object_key: Option<&str>,
        mut query: Vec<(String, String)>,
    ) -> Result<Vec<u8>> {
        let (url_base, host, canonical_uri) = self.build_request_url(object_key)?;
        query.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let canonical_query = query
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(k, AWS_ENCODE_SET),
                    utf8_percent_encode(v, AWS_ENCODE_SET)
                )
            })
            .collect::<Vec<_>>()
            .join("&");

        let now = OffsetDateTime::now_utc();
        let amz_date = now.format(AMZ_DATE_FMT)?;
        let short_date = now.format(SHORT_DATE_FMT)?;
        let payload_hash = hex::encode(Sha256::digest([]));

        let mut signed_headers_list = vec![
            ("host", host.clone()),
            ("x-amz-content-sha256", payload_hash.clone()),
            ("x-amz-date", amz_date.clone()),
        ];
        if let Some(ref token) = self.session_token {
            signed_headers_list.push(("x-amz-security-token", token.clone()));
        }
        signed_headers_list.sort_by(|a, b| a.0.cmp(b.0));

        let canonical_headers = signed_headers_list
            .iter()
            .map(|(k, v)| format!("{k}:{}\n", v.trim()))
            .collect::<String>();
        let signed_headers = signed_headers_list
            .iter()
            .map(|(k, _)| *k)
            .collect::<Vec<_>>()
            .join(";");

        let canonical_request = format!(
            "GET\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{short_date}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        let k_date = hmac_sha256(
            format!("AWS4{}", self.secret_access_key).as_bytes(),
            short_date.as_bytes(),
        );
        let k_region = hmac_sha256(&k_date, self.region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key_id
        );

        let full_url = if canonical_query.is_empty() {
            url_base
        } else {
            format!("{url_base}?{canonical_query}")
        };

        let mut req = self
            .client
            .get(&full_url)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("authorization", authorization);
        if let Some(ref token) = self.session_token {
            req = req.header("x-amz-security-token", token);
        }

        let resp = req.send().await?;
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            bail!(
                "S3 GET {} failed with HTTP {}: {}",
                full_url,
                status.as_u16(),
                String::from_utf8_lossy(&body[..body.len().min(256)])
            );
        }
        Ok(body.to_vec())
    }

    fn base_prefix_with_slash(&self) -> String {
        if self.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.prefix)
        }
    }
}

/// Lightweight XML tag extractor for S3 `ListObjectsV2` responses.
fn extract_xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut results = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        let raw = &after[..end];
        results.push(unescape_xml(raw));
        rest = &after[end + close.len()..];
    }
    results
}

fn unescape_xml(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

#[async_trait]
impl LtxObjectStore for S3LtxStore {
    async fn list_developers(&self) -> Result<Vec<String>> {
        let base = self.base_prefix_with_slash();
        let mut devs = BTreeSet::new();
        let mut continuation: Option<String> = None;

        loop {
            let mut query = vec![
                ("list-type".to_owned(), "2".to_owned()),
                ("delimiter".to_owned(), "/".to_owned()),
            ];
            if !base.is_empty() {
                query.push(("prefix".to_owned(), base.clone()));
            }
            if let Some(ref token) = continuation {
                query.push(("continuation-token".to_owned(), token.clone()));
            }
            let bytes = self.signed_get(None, query).await?;
            let xml = String::from_utf8_lossy(&bytes);
            for pref in extract_xml_tags(&xml, "Prefix") {
                if let Some(stripped) = pref.strip_prefix(&base) {
                    let dev = stripped.trim_matches('/');
                    if is_valid_dev_id(dev) {
                        devs.insert(dev.to_owned());
                    }
                }
            }
            let truncated = extract_xml_tags(&xml, "IsTruncated")
                .first()
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
            if !truncated {
                break;
            }
            continuation = extract_xml_tags(&xml, "NextContinuationToken")
                .into_iter()
                .next();
            if continuation.is_none() {
                break;
            }
        }
        Ok(devs.into_iter().collect())
    }

    async fn list_ltx_files(&self, dev_id: &str) -> Result<Vec<LtxObjectRef>> {
        if !is_valid_dev_id(dev_id) {
            bail!("invalid dev_id `{dev_id}`");
        }
        let dev_prefix = format!("{}{dev_id}/", self.base_prefix_with_slash());
        let mut refs = Vec::new();
        let mut continuation: Option<String> = None;

        loop {
            let mut query = vec![
                ("list-type".to_owned(), "2".to_owned()),
                ("prefix".to_owned(), dev_prefix.clone()),
            ];
            if let Some(ref token) = continuation {
                query.push(("continuation-token".to_owned(), token.clone()));
            }
            let bytes = self.signed_get(None, query).await?;
            let xml = String::from_utf8_lossy(&bytes);
            for key in extract_xml_tags(&xml, "Key") {
                if !key.starts_with(&dev_prefix)
                    || key.split('/').any(|part| matches!(part, "." | ".."))
                {
                    bail!("object outside trusted replica prefix");
                }
                if let Some(parsed) = parse_ltx_object_key(&key) {
                    refs.push(parsed);
                }
            }
            let truncated = extract_xml_tags(&xml, "IsTruncated")
                .first()
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
            if !truncated {
                break;
            }
            continuation = extract_xml_tags(&xml, "NextContinuationToken")
                .into_iter()
                .next();
            if continuation.is_none() {
                break;
            }
        }

        refs.sort_by(|a, b| {
            a.min_txid
                .cmp(&b.min_txid)
                .then_with(|| a.max_txid.cmp(&b.max_txid))
                .then_with(|| a.level.cmp(&b.level))
        });
        Ok(refs)
    }

    async fn get_object(&self, key: &str) -> Result<Vec<u8>> {
        self.signed_get(Some(key), Vec::new()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xml_list_objects_parsing_extracts_devs_and_keys() {
        let sample = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <CommonPrefixes><Prefix>order-up/alice/</Prefix></CommonPrefixes>
  <CommonPrefixes><Prefix>order-up/bob/</Prefix></CommonPrefixes>
  <Contents><Key>order-up/alice/ltx/0000/0000000000000001-0000000000000001.ltx</Key></Contents>
</ListBucketResult>"#;
        let prefixes = extract_xml_tags(sample, "Prefix");
        assert_eq!(prefixes, vec!["order-up/alice/", "order-up/bob/"]);
        let keys = extract_xml_tags(sample, "Key");
        assert_eq!(keys.len(), 1);
        let parsed = parse_ltx_object_key(&keys[0]).unwrap();
        assert_eq!(parsed.min_txid, 1);
        assert_eq!(parsed.max_txid, 1);
    }
}
