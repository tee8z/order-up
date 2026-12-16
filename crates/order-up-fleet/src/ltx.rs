//! Litestream LTX (`LTX1`) parser, encoder, compaction planner, and incremental
//! page applier for warm per-developer SQLite replicas.
//!
//! Reads Litestream's indexed LZ4 blocks and the legacy fixtures produced here.
//! Check the file checksum before applying pages or publishing a new snapshot.

mod indexed;

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::{anyhow, bail, Context, Result};

pub const LTX_MAGIC: &[u8; 4] = b"LTX1";
pub const LTX_HEADER_SIZE: usize = 100;
pub const LTX_TRAILER_SIZE: usize = 16;

/// Legacy file-level flag. Indexed Litestream objects use per-page flags.
pub const HEADER_FLAG_COMPRESS_LZ4: u32 = 1 << 0;
pub const HEADER_FLAG_NO_CHECKSUM: u32 = 1 << 1;

/// Page header flag bit 0 (`PageHeaderFlagSize` in LTX v3): a 4-byte compressed
/// payload length precedes the LZ4-compressed page payload.
pub const PAGE_FLAG_SIZE: u16 = 1 << 0;

/// Parsed 100-byte LTX header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxHeader {
    pub flags: u32,
    pub page_size: u32,
    pub commit: u32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub timestamp_ms: i64,
    pub pre_apply_checksum: u64,
    pub wal_offset: i64,
    pub wal_size: i64,
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub node_id: u64,
}

impl LtxHeader {
    pub fn is_snapshot(&self) -> bool {
        self.min_txid == 1
    }

    pub fn is_lz4(&self) -> bool {
        (self.flags & HEADER_FLAG_COMPRESS_LZ4) != 0
    }

    pub fn no_checksum(&self) -> bool {
        (self.flags & HEADER_FLAG_NO_CHECKSUM) != 0
    }
}

/// One decoded SQLite database page from an LTX file (1-based page number).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxPage {
    pub pgno: u32,
    pub data: Vec<u8>,
}

/// Decoded LTX file containing header, all modified pages, and trailer checksums.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxFile {
    pub header: LtxHeader,
    pub pages: Vec<LtxPage>,
    pub post_apply_checksum: u64,
    pub file_checksum: u64,
}

/// Metadata parsed from an LTX object key such as
/// `order-up/alice/ltx/0000/0000000000000001-0000000000000001.ltx`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxObjectRef {
    pub key: String,
    /// Opaque store version from the listing, when available.
    pub version: Option<String>,
    pub level: u32,
    pub min_txid: u64,
    pub max_txid: u64,
}

/// Parses an LTX filename (`<16-hex-min>-<16-hex-max>.ltx` or `<16-hex>.ltx`) and
/// optional numeric/hex compaction level directory (`0000`, `0001`, ...).
pub fn parse_ltx_object_key(key: &str) -> Option<LtxObjectRef> {
    let trimmed = key.trim_matches('/');
    let file_name = trimmed.rsplit('/').next()?;
    let stem = file_name.strip_suffix(".ltx")?;
    let (min_txid, max_txid) = if let Some((a, b)) = stem.split_once('-') {
        let min = u64::from_str_radix(a, 16).ok()?;
        let max = u64::from_str_radix(b, 16).ok()?;
        (min, max)
    } else {
        let tx = u64::from_str_radix(stem, 16).ok()?;
        (tx, tx)
    };
    if min_txid == 0 || max_txid < min_txid {
        return None;
    }
    let parent = trimmed.rsplit('/').nth(1);
    let level = parent
        .and_then(|seg| {
            if seg.len() <= 4 && seg.chars().all(|c| c.is_ascii_hexdigit()) {
                u32::from_str_radix(seg, 16).ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    Some(LtxObjectRef {
        key: key.to_owned(),
        version: None,
        level,
        min_txid,
        max_txid,
    })
}

/// Computes the minimal ordered sequence of LTX files needed to advance a warm
/// replica from `applied_txid` (`0` = empty) to the latest available `max_txid`.
///
/// Prefers compacted higher-level files that jump further ahead when catching up,
/// then trails level-0 incremental files for low-latency live updates. Returns
/// an empty plan if already current or if any gap prevents reaching the tip.
pub fn plan_ltx_catchup(applied_txid: u64, available: &[LtxObjectRef]) -> Vec<LtxObjectRef> {
    let mut plan = Vec::new();
    let mut cursor = applied_txid;
    let max_overall = available.iter().map(|r| r.max_txid).max().unwrap_or(0);
    // Each chosen range strictly advances the cursor, at most once per object.
    while cursor < max_overall {
        let next_needed = cursor + 1;
        // Pick an LTX file covering `next_needed` that reaches the furthest `max_txid`,
        // preferring higher compaction level on ties (fewer files to download).
        let best = available
            .iter()
            .filter(|r| r.min_txid <= next_needed && r.max_txid >= next_needed)
            .max_by(|a, b| {
                a.max_txid
                    .cmp(&b.max_txid)
                    .then_with(|| a.level.cmp(&b.level))
                    .then_with(|| b.min_txid.cmp(&a.min_txid))
            });
        let Some(chosen) = best else {
            return Vec::new();
        };
        cursor = chosen.max_txid;
        plan.push(chosen.clone());
    }
    plan
}

/// Legacy fixture checksum, with zero initial state and no final complement.
pub fn crc64_iso(bytes: &[u8]) -> u64 {
    const POLY: u64 = 0xD800_0000_0000_0000;
    let mut crc = 0u64;
    for &byte in bytes {
        crc ^= u64::from(byte);
        for _ in 0..8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
        }
    }
    crc
}

/// Encodes a valid uncompressed LTX v2 file (100-byte header + 4-byte `pgno`
/// frames + 4-byte `0` terminator + 16-byte trailer with CRC-64-ISO file checksum).
pub fn encode_ltx(
    page_size: u32,
    commit: u32,
    min_txid: u64,
    max_txid: u64,
    timestamp_ms: i64,
    pages: &[(u32, &[u8])],
) -> Result<Vec<u8>> {
    validate_page_size(page_size)?;
    let mut buf = Vec::with_capacity(
        LTX_HEADER_SIZE + pages.len() * (4 + page_size as usize) + 4 + LTX_TRAILER_SIZE,
    );
    buf.extend_from_slice(LTX_MAGIC);
    buf.extend_from_slice(&HEADER_FLAG_NO_CHECKSUM.to_be_bytes());
    buf.extend_from_slice(&page_size.to_be_bytes());
    buf.extend_from_slice(&commit.to_be_bytes());
    buf.extend_from_slice(&min_txid.to_be_bytes());
    buf.extend_from_slice(&max_txid.to_be_bytes());
    buf.extend_from_slice(&timestamp_ms.to_be_bytes());
    buf.extend_from_slice(&0u64.to_be_bytes()); // pre_apply_checksum
    buf.extend_from_slice(&0i64.to_be_bytes()); // wal_offset
    buf.extend_from_slice(&0i64.to_be_bytes()); // wal_size
    buf.extend_from_slice(&0u32.to_be_bytes()); // wal_salt1
    buf.extend_from_slice(&0u32.to_be_bytes()); // wal_salt2
    buf.extend_from_slice(&0u64.to_be_bytes()); // node_id
    buf.extend_from_slice(&[0u8; 20]); // reserved
    debug_assert_eq!(buf.len(), LTX_HEADER_SIZE);

    for (pgno, data) in pages {
        if *pgno == 0 {
            bail!("invalid LTX page number 0");
        }
        if data.len() != page_size as usize {
            bail!(
                "page {pgno} length {} does not match page_size {page_size}",
                data.len()
            );
        }
        buf.extend_from_slice(&pgno.to_be_bytes());
        buf.extend_from_slice(data);
    }
    // Zero page-number sentinel ends page block.
    buf.extend_from_slice(&0u32.to_be_bytes());
    // Trailer: post_apply_checksum (8 bytes) + file_checksum (8 bytes, over everything prior).
    buf.extend_from_slice(&0u64.to_be_bytes());
    let file_checksum = crc64_iso(&buf);
    buf.extend_from_slice(&file_checksum.to_be_bytes());
    Ok(buf)
}

/// Encodes a complete SQLite database file as an LTX snapshot (`min_txid = 1`, `max_txid = 1`).
pub fn encode_sqlite_snapshot_as_ltx(db_bytes: &[u8], timestamp_ms: i64) -> Result<Vec<u8>> {
    let page_size = sqlite_page_size(db_bytes)?;
    let ps = page_size as usize;
    if !db_bytes.len().is_multiple_of(ps) {
        bail!(
            "SQLite file length {} is not a multiple of page_size {ps}",
            db_bytes.len()
        );
    }
    let commit = (db_bytes.len() / ps) as u32;
    let pages: Vec<(u32, &[u8])> = db_bytes
        .chunks_exact(ps)
        .enumerate()
        .map(|(idx, chunk)| (idx as u32 + 1, chunk))
        .collect();
    encode_ltx(page_size, commit, 1, 1, timestamp_ms, &pages)
}

/// Encodes only the pages that changed between `prev_db` and `next_db` as an
/// incremental LTX delta (`min_txid = txid`, `max_txid = txid`).
pub fn encode_sqlite_delta_as_ltx(
    prev_db: &[u8],
    next_db: &[u8],
    txid: u64,
    timestamp_ms: i64,
) -> Result<Vec<u8>> {
    let page_size = sqlite_page_size(next_db)?;
    let ps = page_size as usize;
    if !next_db.len().is_multiple_of(ps) {
        bail!(
            "SQLite file length {} is not a multiple of page_size {ps}",
            next_db.len()
        );
    }
    let commit = (next_db.len() / ps) as u32;
    let mut pages = Vec::new();
    for (idx, chunk) in next_db.chunks_exact(ps).enumerate() {
        let prev_chunk = prev_db.get(idx * ps..(idx + 1) * ps);
        if prev_chunk != Some(chunk) {
            pages.push((idx as u32 + 1, chunk));
        }
    }
    encode_ltx(page_size, commit, txid, txid, timestamp_ms, &pages)
}

fn sqlite_page_size(db_bytes: &[u8]) -> Result<u32> {
    if db_bytes.len() < 100 || &db_bytes[..16] != b"SQLite format 3\0" {
        bail!("input is not a valid SQLite 3 database header");
    }
    let raw = u16::from_be_bytes([db_bytes[16], db_bytes[17]]);
    let ps = if raw == 1 { 65_536 } else { u32::from(raw) };
    validate_page_size(ps)?;
    Ok(ps)
}

fn validate_page_size(ps: u32) -> Result<()> {
    if !(512..=65_536).contains(&ps) || !ps.is_power_of_two() {
        bail!("invalid SQLite page size {ps}");
    }
    Ok(())
}

fn read_u32_be(buf: &[u8], offset: usize) -> Result<u32> {
    let slice: [u8; 4] = buf
        .get(offset..offset + 4)
        .ok_or_else(|| anyhow!("unexpected EOF reading u32 at offset {offset}"))?
        .try_into()?;
    Ok(u32::from_be_bytes(slice))
}

fn read_u16_be(buf: &[u8], offset: usize) -> Result<u16> {
    let slice: [u8; 2] = buf
        .get(offset..offset + 2)
        .ok_or_else(|| anyhow!("unexpected EOF reading u16 at offset {offset}"))?
        .try_into()?;
    Ok(u16::from_be_bytes(slice))
}

fn read_u64_be(buf: &[u8], offset: usize) -> Result<u64> {
    let slice: [u8; 8] = buf
        .get(offset..offset + 8)
        .ok_or_else(|| anyhow!("unexpected EOF reading u64 at offset {offset}"))?
        .try_into()?;
    Ok(u64::from_be_bytes(slice))
}

fn read_i64_be(buf: &[u8], offset: usize) -> Result<i64> {
    let slice: [u8; 8] = buf
        .get(offset..offset + 8)
        .ok_or_else(|| anyhow!("unexpected EOF reading i64 at offset {offset}"))?
        .try_into()?;
    Ok(i64::from_be_bytes(slice))
}

/// Decodes an LTX file from raw bytes, validating header magic, page size,
/// frame boundaries, and CRC-64-ISO file checksum.
pub fn decode_ltx(bytes: &[u8]) -> Result<LtxFile> {
    if bytes.len() < LTX_HEADER_SIZE + LTX_TRAILER_SIZE {
        bail!(
            "LTX file too short ({} bytes, minimum {})",
            bytes.len(),
            LTX_HEADER_SIZE + LTX_TRAILER_SIZE
        );
    }
    if &bytes[0..4] != LTX_MAGIC {
        bail!("invalid LTX magic (expected LTX1)");
    }

    let trailer_start = bytes.len() - LTX_TRAILER_SIZE;
    let post_apply_checksum = read_u64_be(bytes, trailer_start)?;
    let file_checksum = read_u64_be(bytes, trailer_start + 8)?;
    if file_checksum == 0 {
        bail!("missing LTX file checksum");
    }

    let header = LtxHeader {
        flags: read_u32_be(bytes, 4)?,
        page_size: read_u32_be(bytes, 8)?,
        commit: read_u32_be(bytes, 12)?,
        min_txid: read_u64_be(bytes, 16)?,
        max_txid: read_u64_be(bytes, 24)?,
        timestamp_ms: read_i64_be(bytes, 32)?,
        pre_apply_checksum: read_u64_be(bytes, 40)?,
        wal_offset: read_i64_be(bytes, 48)?,
        wal_size: read_i64_be(bytes, 56)?,
        wal_salt1: read_u32_be(bytes, 64)?,
        wal_salt2: read_u32_be(bytes, 68)?,
        node_id: read_u64_be(bytes, 72)?,
    };
    validate_page_size(header.page_size)?;
    if header.min_txid == 0 || header.max_txid < header.min_txid {
        bail!(
            "invalid LTX txid range {}-{}",
            header.min_txid,
            header.max_txid
        );
    }

    let body = &bytes[LTX_HEADER_SIZE..trailer_start];
    let ps = header.page_size as usize;
    if header.flags & !(HEADER_FLAG_COMPRESS_LZ4 | HEADER_FLAG_NO_CHECKSUM) != 0 {
        bail!("unsupported LTX header flags");
    }
    // A legacy raw file ends in a four-byte zero page. An indexed file
    // ends in the nonzero byte length of the page index.
    let legacy_raw = body.ends_with(&[0; 4]) && body.len() % (ps + 4) == 4;
    let pages = if !header.is_lz4() && !legacy_raw {
        indexed::decode(bytes, &header, post_apply_checksum, file_checksum)?
    } else {
        if file_checksum != crc64_iso(&bytes[..bytes.len() - 8]) {
            bail!("legacy LTX file checksum mismatch");
        }
        if header.is_lz4() {
            decode_pages_v3_lz4(body, ps)?
        } else {
            decode_pages_uncompressed(body, ps)?
        }
    };

    Ok(LtxFile {
        header,
        pages,
        post_apply_checksum,
        file_checksum,
    })
}

fn decode_pages_uncompressed(body: &[u8], page_size: usize) -> Result<Vec<LtxPage>> {
    let mut pages = Vec::new();
    let mut pos = 0usize;
    while pos + 4 <= body.len() {
        let pgno = read_u32_be(body, pos)?;
        pos += 4;
        if pgno == 0 {
            break;
        }
        if pos + page_size > body.len() {
            bail!("truncated uncompressed LTX page {pgno} at offset {pos}");
        }
        pages.push(LtxPage {
            pgno,
            data: body[pos..pos + page_size].to_vec(),
        });
        pos += page_size;
    }
    Ok(pages)
}

fn decode_pages_v3_lz4(body: &[u8], page_size: usize) -> Result<Vec<LtxPage>> {
    let mut pages = Vec::new();
    let mut pos = 0usize;
    while pos + 6 <= body.len() {
        let pgno = read_u32_be(body, pos)?;
        let flags = read_u16_be(body, pos + 4)?;
        pos += 6;
        if pgno == 0 {
            break;
        }
        let data = if (flags & PAGE_FLAG_SIZE) != 0 {
            let compressed_len = read_u32_be(body, pos)? as usize;
            pos += 4;
            if pos + compressed_len > body.len() {
                bail!("truncated LZ4 LTX page {pgno} at offset {pos}");
            }
            let compressed = &body[pos..pos + compressed_len];
            pos += compressed_len;
            lz4_flex::block::decompress(compressed, page_size)
                .map_err(|e| anyhow!("LZ4 decompress failed for page {pgno}: {e}"))?
        } else {
            if pos + page_size > body.len() {
                bail!("truncated raw LTX v3 page {pgno} at offset {pos}");
            }
            let raw = body[pos..pos + page_size].to_vec();
            pos += page_size;
            raw
        };
        if data.len() != page_size {
            bail!(
                "decompressed page {pgno} length {} != page_size {page_size}",
                data.len()
            );
        }
        pages.push(LtxPage { pgno, data });
    }
    Ok(pages)
}

/// Applies an [`LtxFile`] incrementally into `work_path` and atomically publishes
/// a consistent immutable read snapshot at `snapshot_path` via temp file + rename.
///
/// Only the single LTX watcher task writes to `work_path`, while
/// `sole_writer::ReadOnlyDatabase` and DuckDB read `snapshot_path` with zero lock
/// contention or torn pages.
pub fn apply_ltx_to_warm_cache(
    ltx: &LtxFile,
    work_path: &Path,
    snapshot_path: &Path,
) -> Result<()> {
    apply_ltx_to_work_db(ltx, work_path)?;
    publish_snapshot_atomically(work_path, snapshot_path)
}

/// Apply one file to private scratch space. Fleet publishes only after the
/// complete batch reaches its listed tip and passes identity validation.
pub(crate) fn apply_ltx_to_work_db(ltx: &LtxFile, work_path: &Path) -> Result<()> {
    if let Some(parent) = work_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut file = if ltx.header.is_snapshot() {
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(work_path)
            .with_context(|| format!("cannot create work db {}", work_path.display()))?
    } else {
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(work_path)
            .with_context(|| format!("cannot open work db {}", work_path.display()))?
    };

    let page_size = u64::from(ltx.header.page_size);
    for page in &ltx.pages {
        let offset = u64::from(page.pgno - 1) * page_size;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&page.data)?;
    }
    let target_len = u64::from(ltx.header.commit) * page_size;
    file.set_len(target_len)?;
    file.sync_data()?;
    Ok(())
}

/// Copies `source_db` into a sibling staging file, fsyncs it, and atomically
/// renames it onto `snapshot_path`.
pub fn publish_snapshot_atomically(source_db: &Path, snapshot_path: &Path) -> Result<()> {
    if let Some(parent) = snapshot_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file_name = snapshot_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("replica.db");
    let staging = snapshot_path.with_file_name(format!(".{file_name}.staging"));
    fs::copy(source_db, &staging).with_context(|| {
        format!(
            "failed to stage snapshot {} -> {}",
            source_db.display(),
            staging.display()
        )
    })?;
    if let Ok(f) = File::open(&staging) {
        let _ = f.sync_data();
    }
    fs::rename(&staging, snapshot_path).with_context(|| {
        format!(
            "failed to publish snapshot {} -> {}",
            staging.display(),
            snapshot_path.display()
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ltx_key_parsing_and_compaction_plan() {
        let a =
            parse_ltx_object_key("order-up/alice/ltx/0000/0000000000000001-0000000000000001.ltx")
                .unwrap();
        assert_eq!(a.level, 0);
        assert_eq!(a.min_txid, 1);
        assert_eq!(a.max_txid, 1);

        let compacted =
            parse_ltx_object_key("order-up/alice/ltx/0001/0000000000000001-0000000000000005.ltx")
                .unwrap();
        let l0_6 =
            parse_ltx_object_key("order-up/alice/ltx/0000/0000000000000006-0000000000000006.ltx")
                .unwrap();
        let l0_7 =
            parse_ltx_object_key("order-up/alice/ltx/0000/0000000000000007-0000000000000007.ltx")
                .unwrap();

        let plan = plan_ltx_catchup(0, &[a, compacted.clone(), l0_6.clone(), l0_7.clone()]);
        assert_eq!(plan, vec![compacted, l0_6, l0_7.clone()]);

        // Already at txid 6 only fetches txid 7.
        let tail = plan_ltx_catchup(6, std::slice::from_ref(&l0_7));
        assert_eq!(tail, vec![l0_7]);
    }

    #[test]
    fn catchup_requires_a_chain_to_the_tip_even_with_a_valid_prefix() {
        let first = parse_ltx_object_key("1-3.ltx").unwrap();
        let tail = parse_ltx_object_key("6.ltx").unwrap();
        let mut listing = vec![first.clone(), tail.clone()];
        assert!(plan_ltx_catchup(0, &listing).is_empty());
        assert!(plan_ltx_catchup(2, &listing).is_empty());
        assert!(plan_ltx_catchup(3, &listing).is_empty());

        let bridge = parse_ltx_object_key("3-5.ltx").unwrap();
        listing.push(bridge.clone());
        assert_eq!(plan_ltx_catchup(0, &listing), vec![first, bridge, tail]);
    }

    #[test]
    fn encode_decode_and_incremental_apply_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("alice.work.db");
        let snap = dir.path().join("alice.db");

        let mut p1 = vec![0x11u8; 4096];
        p1[..16].copy_from_slice(b"SQLite format 3\0");
        p1[16..18].copy_from_slice(&4096u16.to_be_bytes());
        let p2 = vec![0x22u8; 4096];

        let mut db_v1 = Vec::new();
        db_v1.extend_from_slice(&p1);
        db_v1.extend_from_slice(&p2);

        let snap_bytes = encode_sqlite_snapshot_as_ltx(&db_v1, 1_700_000_000_000).unwrap();
        let decoded = decode_ltx(&snap_bytes).unwrap();
        assert_eq!(decoded.header.commit, 2);
        assert_eq!(decoded.pages.len(), 2);
        apply_ltx_to_warm_cache(&decoded, &work, &snap).unwrap();
        assert_eq!(fs::read(&snap).unwrap(), db_v1);

        // Modify page 2 and append page 3 as incremental delta txid=2.
        let mut db_v2 = db_v1.clone();
        db_v2[4096] = 0x99;
        db_v2.extend_from_slice(&vec![0x33u8; 4096]);

        let delta_bytes = encode_sqlite_delta_as_ltx(&db_v1, &db_v2, 2, 1_700_000_001_000).unwrap();
        let delta = decode_ltx(&delta_bytes).unwrap();
        assert_eq!(delta.header.min_txid, 2);
        assert_eq!(delta.header.commit, 3);
        assert_eq!(delta.pages.len(), 2); // page 2 + page 3 only, page 1 untouched
        apply_ltx_to_warm_cache(&delta, &work, &snap).unwrap();
        assert_eq!(fs::read(&snap).unwrap(), db_v2);
    }

    #[test]
    fn decode_rejects_corrupted_checksum() {
        let mut p1 = vec![0xABu8; 4096];
        p1[..16].copy_from_slice(b"SQLite format 3\0");
        p1[16..18].copy_from_slice(&4096u16.to_be_bytes());
        let mut raw = encode_sqlite_snapshot_as_ltx(&p1, 1_700_000_000_000).unwrap();
        raw[120] ^= 0xFF;
        assert!(decode_ltx(&raw).is_err());
    }
}
