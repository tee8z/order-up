//! Litestream 0.5 stores a sequence of individually compressed pages followed
//! by a page index. The file checksum covers the decoded page bytes, but the
//! original headers, size prefixes, index, and post-apply checksum.
use super::{
    read_u16_be, read_u32_be, read_u64_be, LtxHeader, LtxPage, LTX_HEADER_SIZE, LTX_TRAILER_SIZE,
    PAGE_FLAG_SIZE,
};
use anyhow::{ensure, Context, Result};

const CRC: crc::Crc<u64> = crc::Crc::<u64>::new(&crc::CRC_64_GO_ISO);
const CHECKSUM_FLAG: u64 = 1 << 63;

fn take_varint(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first().context("truncated LTX index")?;
        *input = rest;
        ensure!(shift < 63 || byte <= 1, "overflowing LTX index entry");
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    anyhow::bail!("invalid LTX index entry")
}

pub(super) fn decode(
    bytes: &[u8],
    header: &LtxHeader,
    post_apply: u64,
    checksum: u64,
) -> Result<Vec<LtxPage>> {
    if header.is_snapshot() || header.no_checksum() {
        ensure!(
            header.pre_apply_checksum == 0,
            "unexpected LTX pre-apply checksum"
        );
    } else {
        ensure!(
            header.pre_apply_checksum & CHECKSUM_FLAG != 0,
            "invalid LTX pre-apply checksum"
        );
    }
    if header.no_checksum() {
        ensure!(post_apply == 0, "unexpected LTX post-apply checksum");
    } else {
        ensure!(
            post_apply & CHECKSUM_FLAG != 0,
            "invalid LTX post-apply checksum"
        );
    }
    let mut database_checksum = CHECKSUM_FLAG;
    // SQLite reserves the page containing PENDING_BYTE for file locks.
    let lock_page = 0x4000_0000 / header.page_size + 1;
    let size_pos = bytes.len() - LTX_TRAILER_SIZE - 8;
    let index_size = usize::try_from(read_u64_be(bytes, size_pos)?)?;
    let index_start = size_pos
        .checked_sub(index_size)
        .context("invalid LTX index size")?;
    ensure!(index_start >= LTX_HEADER_SIZE + 6, "missing LTX page block");
    let mut index = &bytes[index_start..size_pos];
    let block = &bytes[..index_start];
    let mut hash = CRC.digest();
    hash.update(&block[..LTX_HEADER_SIZE]);
    let mut pos = LTX_HEADER_SIZE;
    let mut pages = Vec::new();
    let mut previous = 0;
    let page_size = header.page_size as usize;
    loop {
        let pgno = read_u32_be(block, pos)?;
        let flags = read_u16_be(block, pos + 4)?;
        if pgno == 0 {
            ensure!(
                flags == 0 && pos + 6 == index_start,
                "invalid LTX page terminator"
            );
            break;
        }
        ensure!(
            pgno > previous && pgno <= header.commit && pgno != lock_page,
            "invalid LTX page number {pgno}"
        );
        ensure!(
            flags == PAGE_FLAG_SIZE,
            "unsupported LTX page flags {flags}"
        );
        let size = read_u32_be(block, pos + 6)? as usize;
        let payload = pos + 10;
        let end = payload
            .checked_add(size)
            .context("LTX page size overflow")?;
        let compressed = block.get(payload..end).context("truncated LTX block")?;
        ensure!(
            take_varint(&mut index)? == u64::from(pgno)
                && take_varint(&mut index)? == pos as u64
                && take_varint(&mut index)? == (end - pos) as u64,
            "incorrect LTX page index for page {pgno}"
        );
        let data = lz4_flex::block::decompress(compressed, page_size)
            .with_context(|| format!("invalid LZ4 block on page {pgno}"))?;
        ensure!(data.len() == page_size, "incorrect LTX page length");
        hash.update(&block[pos..payload]);
        hash.update(&data);
        if header.is_snapshot() && !header.no_checksum() {
            let mut page = CRC.digest();
            page.update(&pgno.to_be_bytes());
            page.update(&data);
            database_checksum = CHECKSUM_FLAG | (database_checksum ^ page.finalize());
        }
        pages.push(LtxPage { pgno, data });
        pos = end;
        previous = pgno;
    }
    ensure!(index == [0], "invalid LTX index terminator");
    if header.is_snapshot() {
        // Unique, increasing page numbers in range plus the count prove coverage.
        let expected = header.commit - u32::from(header.commit >= lock_page);
        ensure!(pages.len() == expected as usize, "incomplete LTX snapshot");
        ensure!(
            header.no_checksum() || database_checksum == post_apply,
            "LTX snapshot checksum mismatch"
        );
    }
    hash.update(&bytes[pos..bytes.len() - 8]);
    ensure!(
        (CHECKSUM_FLAG | hash.finalize()) == checksum,
        "LTX file checksum mismatch"
    );
    Ok(pages)
}

#[cfg(test)]
mod tests;
