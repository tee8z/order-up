//! Object-storage abstraction for watching Litestream LTX prefixes.
//!
//! Includes:
//! - [`LocalLtxStore`]: filesystem backend (`<root>/<dev_id>/ltx/...`) for tests & local dev.
//! - [`S3LtxStore`]: S3-compatible HTTP backend (AWS S3, R2, MinIO, Garage) using
//!   `reqwest` + AWS Signature V4 (`ListObjectsV2` + `GetObject`) with zero heavy SDK bloat.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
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

    /// Stores supplying versions must reject changes between listing and read.
    async fn get_listed_object(&self, obj: &LtxObjectRef) -> Result<Vec<u8>> {
        self.get_object(&obj.key).await
    }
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

#[cfg(unix)]
fn local_version(metadata: &fs::Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    Some(format!(
        "{}:{}:{}:{}:{}",
        metadata.dev(),
        metadata.ino(),
        metadata.ctime(),
        metadata.ctime_nsec(),
        metadata.len()
    ))
}

#[cfg(not(unix))]
fn local_version(_: &fs::Metadata) -> Option<String> {
    None
}

impl LocalLtxStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn object_path(&self, key: &str) -> Result<PathBuf> {
        let rel = Path::new(key);
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            bail!("unsafe local LTX object key `{key}`");
        }
        Ok(self.root.join(rel))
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
                    if let Some(mut parsed) = parse_ltx_object_key(rel_str) {
                        parsed.version = local_version(&entry.metadata()?);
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
        let path = self.object_path(key)?;
        tokio::fs::read(&path)
            .await
            .with_context(|| format!("cannot read local LTX object {}", path.display()))
    }

    async fn get_listed_object(&self, obj: &LtxObjectRef) -> Result<Vec<u8>> {
        let Some(expected) = obj.version.clone() else {
            return self.get_object(&obj.key).await;
        };
        let path = self.object_path(&obj.key)?;
        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut file = fs::File::open(&path)?;
            let matches =
                |metadata: &fs::Metadata| local_version(metadata).as_ref() == Some(&expected);
            ensure!(
                matches(&file.metadata()?),
                "local LTX changed since listing"
            );
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            ensure!(
                matches(&file.metadata()?) && matches(&fs::symlink_metadata(path)?),
                "local LTX changed during read"
            );
            Ok(bytes)
        })
        .await?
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
        expected_etag: Option<&str>,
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
        if let Some(expected) = expected_etag.filter(|_| status.is_success()) {
            verify_etag(resp.headers(), expected)?;
        }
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

// Decode each entity exactly once. Continuation tokens are opaque, including
// any whitespace or literal entity-like text in the decoded value.
fn unescape_xml(mut raw: &str) -> Result<String> {
    let mut out = String::with_capacity(raw.len());
    while let Some((text, escaped)) = raw.split_once('&') {
        out.push_str(text);
        let (entity, rest) = escaped
            .split_once(';')
            .context("incomplete S3 XML entity")?;
        out.push(match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let code = if let Some(hex) = entity.strip_prefix("#x") {
                    u32::from_str_radix(hex, 16)?
                } else {
                    entity
                        .strip_prefix('#')
                        .context("invalid S3 XML entity")?
                        .parse()?
                };
                char::from_u32(code).context("invalid S3 XML character")?
            }
        });
        raw = rest;
    }
    out.push_str(raw);
    Ok(out)
}

fn list_body(bytes: &[u8]) -> Result<&str> {
    let mut xml = std::str::from_utf8(bytes)?
        .trim_start_matches('\u{feff}')
        .trim();
    if xml
        .strip_prefix("<?xml")
        .is_some_and(|s| s.starts_with(char::is_whitespace))
    {
        xml = xml
            .split_once("?>")
            .context("incomplete S3 XML declaration")?
            .1
            .trim_start();
    }
    let (root, body) = xml.split_once('>').context("missing S3 listing root")?;
    ensure!(
        root.strip_prefix("<ListBucketResult")
            .is_some_and(
                |attrs| (attrs.is_empty() || attrs.starts_with(char::is_whitespace))
                    && !attrs.contains('<')
                    && !attrs.trim_end().ends_with('/')
            ),
        "invalid S3 listing root"
    );
    body.strip_suffix("</ListBucketResult>")
        .context("incomplete S3 listing")
}

fn verify_etag(headers: &reqwest::header::HeaderMap, expected: &str) -> Result<()> {
    let tags = headers.get_all(reqwest::header::ETAG);
    let mut tags = tags.iter();
    ensure!(
        tags.next().map(|tag| tag.as_bytes()) == Some(expected.as_bytes()) && tags.next().is_none(),
        "S3 ETag changed since listing"
    );
    Ok(())
}

#[derive(Default)]
struct ListPage {
    prefixes: Vec<String>,
    objects: BTreeMap<String, Option<String>>,
    continuation: Option<String>,
}

// ListObjectsV2 uses simple text elements and containers. Require balanced
// elements and unambiguous top-level pagination before exposing any results.
fn parse_list_page(bytes: &[u8], seen: &mut BTreeSet<String>) -> Result<ListPage> {
    let mut body = list_body(bytes)?.trim();
    let mut page = ListPage::default();
    let mut stack = Vec::new();
    let mut truncated = None;
    let mut key = None;
    let mut etag = None;
    while !body.is_empty() {
        let (tag, rest) = body
            .strip_prefix('<')
            .and_then(|s| s.split_once('>'))
            .context("invalid S3 listing element")?;
        body = rest.trim_start();
        if let Some(name) = tag.strip_prefix('/') {
            ensure!(
                stack.pop() == Some(name.trim_end()),
                "unbalanced S3 listing"
            );
            if name.trim_end() == "Contents" {
                let key = key.take().context("missing S3 object key")?;
                ensure!(
                    page.objects.insert(key, etag.take()).is_none(),
                    "duplicate S3 object"
                );
            }
            continue;
        }
        let empty = tag.ends_with('/');
        let name = tag.strip_suffix('/').unwrap_or(tag).trim_end();
        ensure!(
            !name.is_empty()
                && !name.contains(['<', '/'])
                && !name.contains(char::is_whitespace)
                && name != "ListBucketResult",
            "invalid S3 listing element"
        );
        let value = if empty {
            ""
        } else {
            stack.push(name);
            let (text, remaining) = rest.split_at(rest.find('<').context("incomplete S3 listing")?);
            body = remaining;
            if matches!(
                name,
                "IsTruncated" | "NextContinuationToken" | "Key" | "ETag" | "Prefix"
            ) {
                ensure!(body.starts_with("</"), "nested S3 listing value");
            }
            text
        };
        match name {
            "IsTruncated" => {
                ensure!(
                    stack.len() == 1 && truncated.is_none(),
                    "invalid S3 truncation flag"
                );
                truncated = Some(value.trim().parse::<bool>()?);
            }
            "NextContinuationToken" => {
                ensure!(
                    stack.len() == 1 && page.continuation.is_none(),
                    "invalid S3 continuation token"
                );
                let token = unescape_xml(value)?;
                ensure!(!token.trim().is_empty(), "empty S3 continuation token");
                page.continuation = Some(token);
            }
            "Contents" => ensure!(!empty && stack.len() == 1, "invalid S3 object"),
            "Key" | "ETag" => {
                ensure!(
                    stack.as_slice() == ["Contents", name],
                    "misplaced S3 object field"
                );
                let field = if name == "Key" { &mut key } else { &mut etag };
                let decoded = unescape_xml(value)?;
                ensure!(
                    field.is_none() && !decoded.trim().is_empty(),
                    "duplicate or empty S3 object field"
                );
                *field = Some(decoded);
            }
            "Prefix" => page.prefixes.push(unescape_xml(value)?),
            _ => {}
        }
    }
    ensure!(stack.is_empty(), "unclosed S3 listing element");
    ensure!(
        truncated == Some(page.continuation.is_some()),
        "inconsistent S3 pagination"
    );
    if let Some(token) = &page.continuation {
        ensure!(seen.insert(token.clone()), "repeated S3 continuation token");
    }
    Ok(page)
}

#[async_trait]
impl LtxObjectStore for S3LtxStore {
    async fn list_developers(&self) -> Result<Vec<String>> {
        let base = self.base_prefix_with_slash();
        let mut devs = BTreeSet::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = BTreeSet::new();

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
            let bytes = self.signed_get(None, query, None).await?;
            let page = parse_list_page(&bytes, &mut seen_tokens)?;
            for pref in page.prefixes {
                if let Some(stripped) = pref.strip_prefix(&base) {
                    let dev = stripped.trim_matches('/');
                    if is_valid_dev_id(dev) {
                        devs.insert(dev.to_owned());
                    }
                }
            }
            continuation = page.continuation;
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
        let mut seen_keys = BTreeSet::new();
        let mut refs = Vec::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = BTreeSet::new();

        loop {
            let mut query = vec![
                ("list-type".to_owned(), "2".to_owned()),
                ("prefix".to_owned(), dev_prefix.clone()),
            ];
            if let Some(ref token) = continuation {
                query.push(("continuation-token".to_owned(), token.clone()));
            }
            let bytes = self.signed_get(None, query, None).await?;
            let page = parse_list_page(&bytes, &mut seen_tokens)?;
            for (key, version) in page.objects {
                if !key.starts_with(&dev_prefix)
                    || key.split('/').any(|part| matches!(part, "." | ".."))
                {
                    bail!("object outside trusted replica prefix");
                }
                if let Some(mut parsed) = parse_ltx_object_key(&key) {
                    ensure!(seen_keys.insert(key), "duplicate S3 object across pages");
                    parsed.version = version;
                    refs.push(parsed);
                }
            }
            continuation = page.continuation;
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
        self.signed_get(Some(key), Vec::new(), None).await
    }

    async fn get_listed_object(&self, obj: &LtxObjectRef) -> Result<Vec<u8>> {
        self.signed_get(Some(&obj.key), Vec::new(), obj.version.as_deref())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listing(body: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{body}</ListBucketResult>"#
        )
    }

    #[test]
    fn s3_listing_requires_complete_envelope_and_consistent_pagination() {
        let yes = "<IsTruncated>true</IsTruncated>";
        let no = "<IsTruncated>false</IsTruncated>";
        let token = "<NextContinuationToken>a</NextContinuationToken>";
        let mut seen = BTreeSet::new();
        for body in [
            String::new(),
            "<IsTruncated>maybe</IsTruncated>".into(),
            format!("{no}{no}"),
            format!("{no}{yes}{token}"),
            format!("{no}{token}"),
            format!("{no}<NextContinuationToken/>"),
            yes.into(),
            format!("{yes}<NextContinuationToken></NextContinuationToken>"),
            format!("{yes}<NextContinuationToken> </NextContinuationToken>"),
            format!("{yes}{token}{token}"),
            format!("{yes}{token}<NextContinuationToken>b</NextContinuationToken>"),
            format!("{no}<Contents><Key>alice/1.ltx</Key>"),
            format!("<Contents>{no}</Contents>"),
        ] {
            assert!(
                parse_list_page(listing(&body).as_bytes(), &mut seen).is_err(),
                "{body}"
            );
        }
        let complete = listing(no);
        let partial = complete.strip_suffix("</ListBucketResult>").unwrap();
        assert!(parse_list_page(partial.as_bytes(), &mut seen).is_err());
        assert!(parse_list_page(format!("{complete}{complete}").as_bytes(), &mut seen).is_err());
        let invalid =
            b"<ListBucketResult><IsTruncated>false</IsTruncated><Key>\xff</Key></ListBucketResult>";
        assert!(parse_list_page(invalid, &mut seen).is_err());
        assert!(seen.is_empty());
    }

    #[test]
    fn truncated_s3_listing_preserves_opaque_tokens_and_requires_progress() {
        let mut seen = BTreeSet::new();
        let page = |token| {
            listing(&format!(
            "<IsTruncated>true</IsTruncated><NextContinuationToken>{token}</NextContinuationToken>"
        ))
        };
        for (encoded, token) in [(" a+/=&amp;lt;&#x2b;&#43; ", " a+/=&lt;++ "), ("b", "b")] {
            let parsed = parse_list_page(page(encoded).as_bytes(), &mut seen).unwrap();
            assert_eq!(parsed.continuation.as_deref(), Some(token));
        }
        assert!(parse_list_page(page(" a+/=&amp;lt;++ ").as_bytes(), &mut seen).is_err());
        let end =
            listing("<ContinuationToken>b</ContinuationToken><IsTruncated>false</IsTruncated>");
        assert!(parse_list_page(end.as_bytes(), &mut seen)
            .unwrap()
            .continuation
            .is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_read_rejects_replacement_under_the_same_key() {
        let tmp = tempfile::tempdir().unwrap();
        let store = LocalLtxStore::new(tmp.path().to_owned());
        let dir = tmp.path().join("alice");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("1.ltx");
        fs::write(&path, b"old").unwrap();
        let old = store.list_ltx_files("alice").await.unwrap().pop().unwrap();
        assert!(old.version.is_some());
        assert_eq!(store.get_listed_object(&old).await.unwrap(), b"old");

        let replacement = tmp.path().join("replacement");
        fs::write(&replacement, b"new").unwrap();
        fs::rename(replacement, path).unwrap();
        assert!(store.get_listed_object(&old).await.is_err());
        let new = store.list_ltx_files("alice").await.unwrap().pop().unwrap();
        assert_ne!(old.version, new.version);
        assert_eq!(store.get_listed_object(&new).await.unwrap(), b"new");
    }

    #[test]
    fn s3_etags_belong_to_their_own_contents_in_either_order() {
        let xml = listing(
            r#"<IsTruncated>false</IsTruncated>
            <Contents><Key>a</Key><ETag>&quot;one&quot;</ETag></Contents>
            <Contents><Key>b</Key></Contents>
            <Contents><ETag>"three-2"</ETag><Key>c</Key></Contents>"#,
        );
        let page = parse_list_page(xml.as_bytes(), &mut BTreeSet::new()).unwrap();
        assert_eq!(page.objects["a"].as_deref(), Some("\"one\""));
        assert_eq!(page.objects["b"], None);
        assert_eq!(page.objects["c"].as_deref(), Some("\"three-2\""));
    }

    #[test]
    fn s3_listing_rejects_ambiguous_object_versions() {
        for contents in [
            "<Key>a</Key><ETag>v</ETag><ETag>v</ETag>",
            "<Key>a</Key><ETag>v</ETag><ETag>w</ETag>",
            "<Key>a</Key><Key>b</Key>",
            "<Key>a</Key><ETag/>",
            "<ETag>v</ETag>",
            "<Key>a</Key></Contents><Contents><Key>a</Key>",
        ] {
            let xml = listing(&format!(
                "<IsTruncated>false</IsTruncated><Contents>{contents}</Contents>"
            ));
            assert!(
                parse_list_page(xml.as_bytes(), &mut BTreeSet::new()).is_err(),
                "{contents}"
            );
        }
    }

    #[test]
    fn s3_get_requires_exactly_one_matching_etag_when_listed() {
        use reqwest::header::{HeaderMap, HeaderValue, ETAG};
        let mut headers = HeaderMap::new();
        let expected = "\"one\"";
        assert!(verify_etag(&headers, expected).is_err());
        headers.insert(ETAG, HeaderValue::from_static(expected));
        verify_etag(&headers, expected).unwrap();
        assert!(verify_etag(&headers, "\"two\"").is_err());
        headers.append(ETAG, HeaderValue::from_static(expected));
        assert!(verify_etag(&headers, expected).is_err());
    }

    #[test]
    fn xml_list_objects_parsing_extracts_devs_and_keys() {
        let sample = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <CommonPrefixes><Prefix>order-up/alice/</Prefix></CommonPrefixes>
  <CommonPrefixes><Prefix>order-up/bob/</Prefix></CommonPrefixes>
  <Contents><Key>order-up/alice/ltx/0000/0000000000000001-0000000000000001.ltx</Key></Contents>
</ListBucketResult>"#;
        let page = parse_list_page(sample.as_bytes(), &mut BTreeSet::new()).unwrap();
        assert_eq!(page.prefixes, vec!["order-up/alice/", "order-up/bob/"]);
        assert_eq!(page.objects.len(), 1);
        let parsed = parse_ltx_object_key(page.objects.keys().next().unwrap()).unwrap();
        assert_eq!(parsed.min_txid, 1);
        assert_eq!(parsed.max_txid, 1);
    }
}
