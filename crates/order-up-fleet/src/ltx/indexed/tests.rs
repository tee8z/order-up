use super::*;
use crate::ltx::{apply_ltx_to_warm_cache, decode_ltx};
use sqlx::{sqlite::SqliteConnectOptions, ConnectOptions};

// Independent vector from Litestream 0.5.17 "replicate -once" to a file URL.
// Fresh SQLite db: page_size=512, journal_mode=WAL, CREATE TABLE demo(id
// INTEGER PRIMARY KEY), INSERT INTO demo VALUES (42). No Fleet encoder involved.
fn snapshot() -> Vec<u8> {
    hex::decode(concat!(
        "4c54583100000002000002000000000400000000000000010000000000000001000001a27cc2d5c3",
        "0000000000000000000000000000002000000000000008605fb3fbf50dd46dad0000000000000000",
        "0000000000000000000000000000000000000000000000010001000000f4f61253514c6974652066",
        "6f726d6174203300020002020040202000000003000000040001000c100015011a000f020007ff04",
        "03002e95c80d0000000300fa0001c1015200fa2d00070f02005bfc0e560306172d2d01617461626c",
        "655f6c69746573747265616d5f6c6f636b1000ec04435245415445205441424c45201e00fd072028",
        "696420494e5445474552296d0207172b2b01811159003873657168004f7365710357000638736571",
        "5600f502205052494d415259204b45592c207365716f00f9073d0106171515015f7461626c656465",
        "6d6f64656d6f0258004064656d6f4c0000a200014c00b052494d415259204b455929000000020001",
        "00000021cf0d0000000101fc0001fc00000200ffd2000200c00000000000000000022a0200000000",
        "030001000000208f0d000000000200000200ffd2000200000200c000000000000000000000000000",
        "0000040001000000208f0d000000000200000200ffd2000200000200c00000000000000000000000",
        "000000000000000164fe0102e2022b038d032a04b7032a0000000000000000110000000000000000",
        "d458f9d7d3657bbd",
    ))
    .unwrap()
}

#[tokio::test]
async fn applies_litestream_snapshot_to_readable_sqlite() -> Result<()> {
    let file = decode_ltx(&snapshot())?;
    assert!(file.header.no_checksum());
    assert_eq!(file.pages.len(), 4);
    let dir = tempfile::tempdir()?;
    let published = dir.path().join("published.db");
    apply_ltx_to_warm_cache(&file, &dir.path().join("work.db"), &published)?;
    let mut conn = SqliteConnectOptions::new()
        .filename(published)
        .read_only(true)
        .connect()
        .await?;
    let ids = sqlx::query_scalar::<_, i64>("SELECT id FROM demo")
        .fetch_all(&mut conn)
        .await?;
    assert_eq!(ids, [42]);
    Ok(())
}

#[test]
fn rejects_corrupt_blocks_indexes_and_missing_checksums() {
    let raw = snapshot();
    // Compressed size, literal SQLite payload, block terminator, first offset,
    // end of index, index length, file checksum. Database checksums are off.
    for (pos, expected) in [
        (106, "truncated LTX block"),
        (112, "file checksum mismatch"),
        (486, "page terminator"),
        (488, "incorrect LTX page index"),
        (503, "index terminator"),
        (504, "invalid LTX index size"),
        (527, "file checksum mismatch"),
    ] {
        let mut changed = raw.clone();
        changed[pos] ^= 1;
        let error = decode_ltx(&changed).unwrap_err();
        assert!(error.to_string().contains(expected), "byte {pos}: {error}");
    }
    let mut missing = raw.clone();
    missing[520..].fill(0);
    assert!(decode_ltx(&missing).is_err());
    for end in 0..raw.len() {
        assert!(decode_ltx(&raw[..end]).is_err(), "truncated at {end}");
    }
}

#[test]
fn snapshot_requires_every_database_page() {
    let mut raw = snapshot();
    raw[12..16].copy_from_slice(&5u32.to_be_bytes());
    let error = decode_ltx(&raw).unwrap_err();
    assert!(error.to_string().contains("incomplete LTX snapshot"));
}

#[test]
fn index_varints_reject_overflow_and_truncation() {
    assert!(take_varint(&mut &[0xff; 10][..]).is_err());
    assert!(take_varint(&mut &[0x80][..]).is_err());
}
