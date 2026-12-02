//! Block cache rows can store a block as zstd-compressed JSON in `data_zstd`,
//! with a placeholder in `data` that keeps queries for the timestamp working
//! and lets versions of `graph-node` without this code see a block without data

use graph::anyhow::{anyhow, ensure};
use graph::prelude::{Error, serde_json as json};

/// The key that distinguishes a placeholder from the JSON for a block. Readers
/// delete blocks they can't uncompress, so a new format needs a new key
const PLACEHOLDER_KEY: &str = "__zstd";

/// The largest uncompressed block we are willing to read, so that corrupted
/// data can't make us run out of memory
const MAX_BLOCK_SIZE: u64 = 512 * 1024 * 1024;

/// Return `true` if the block is in `data_zstd`. When this is `false`, ignore
/// `data_zstd`: code that doesn't know about it leaves an outdated value behind
/// when it overwrites a block
pub(crate) fn is_placeholder(data: &json::Value) -> bool {
    data.get(PLACEHOLDER_KEY).is_some()
}

/// Uncompress the contents of `data_zstd`, which is the JSON that would
/// otherwise have been stored in `data`
pub(crate) fn decompress(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let size = zstd::zstd_safe::get_frame_content_size(bytes)
        .map_err(|_| anyhow!("not a zstd frame"))?
        .ok_or_else(|| anyhow!("zstd frame does not contain the uncompressed size"))?;
    ensure!(
        size <= MAX_BLOCK_SIZE,
        "uncompressed size {size} is bigger than the maximum of {MAX_BLOCK_SIZE}"
    );
    Ok(zstd::bulk::decompress(bytes, size as usize)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use graph::components::ethereum::CachedBlock;
    use graph::prelude::serde_json::json;

    fn decompress(bytes: &[u8]) -> Result<json::Value, Error> {
        Ok(json::from_slice(&super::decompress(bytes)?)?)
    }

    fn compress(value: &json::Value) -> Vec<u8> {
        let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
        compressor.include_checksum(true).unwrap();
        compressor.compress(&json::to_vec(value).unwrap()).unwrap()
    }

    #[test]
    fn decompress_returns_what_was_compressed() {
        // The number is too big for a u64 or f64
        let text = r#"{"block":{"number":"0x1","difficulty":123456789012345678901234567890},
                       "transaction_receipts":[{"status":"0x1"}]}"#;
        let value: json::Value = json::from_str(text).unwrap();
        assert_eq!(value, decompress(&compress(&value)).unwrap());
    }

    #[test]
    fn decompress_rejects_damaged_data() {
        let value = json!({ "block": { "hash": "0xdeadbeef".repeat(100) } });
        let bytes = compress(&value);

        decompress(&[]).unwrap_err();
        decompress(b"{}").unwrap_err();
        decompress(&bytes[..bytes.len() - 1]).unwrap_err();

        // The checksum is in the last 4 bytes of the frame
        let mut wrong_checksum = bytes.clone();
        *wrong_checksum.last_mut().unwrap() ^= 1;
        decompress(&wrong_checksum).unwrap_err();
    }

    #[test]
    fn decompress_rejects_huge_blocks() {
        // A frame header without any data that claims an uncompressed size
        // of 2^40 bytes
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0xe0];
        frame.extend((1u64 << 40).to_le_bytes());
        let err = decompress(&frame).unwrap_err().to_string();
        assert!(err.contains("bigger than the maximum"), "got: {err}");
    }

    #[test]
    fn placeholder_is_not_a_block() {
        let placeholder = json!({ "timestamp": "0x65a4351d", PLACEHOLDER_KEY: true });
        assert!(is_placeholder(&placeholder));
        assert!(!is_placeholder(&json!({ "timestamp": "0x65a4351d" })));
        assert!(!is_placeholder(&json::Value::Null));

        // Code that doesn't know about placeholders must not mistake them
        // for a block and treat the block as not cached
        assert!(CachedBlock::from_json(placeholder.clone()).is_none());
        let wrapped = json!({ "block": placeholder, "transaction_receipts": [] });
        assert!(CachedBlock::from_json(wrapped).is_none());
    }
}
