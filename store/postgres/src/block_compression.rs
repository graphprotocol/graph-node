//! Block cache rows can store a block as zstd-compressed JSON in `data_zstd`,
//! with a placeholder in `data` that keeps queries for the timestamp working
//! and lets versions of `graph-node` without this code see a block without data

use std::fmt;
use std::str::FromStr;

use graph::anyhow::{anyhow, ensure};
use graph::prelude::{Error, serde_json as json};
use serde::{Deserialize, Serialize};

/// The key that distinguishes a placeholder from the JSON for a block. Readers
/// delete blocks they can't uncompress, so a new format needs a new key
const PLACEHOLDER_KEY: &str = "__zstd";

/// The largest uncompressed block we are willing to read, so that corrupted
/// data can't make us run out of memory
const MAX_BLOCK_SIZE: u64 = 512 * 1024 * 1024;

/// How to store blocks that are added to the block cache
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub enum BlockCompression {
    /// Leave compression to Postgres
    #[default]
    None,
    /// Compress blocks with zstd at the given level before storing them
    Zstd(i32),
}

impl BlockCompression {
    /// Levels above this need a lot of memory to compress and uncompress
    const MAX_LEVEL: i32 = 19;

    /// Return what to store in `data` and `data_zstd` for a block whose JSON is
    /// `block`, or `None` if the block should be stored as it is
    pub(crate) fn encode(
        &self,
        block: &json::Value,
    ) -> Result<Option<(json::Value, Vec<u8>)>, Error> {
        let BlockCompression::Zstd(level) = self else {
            return Ok(None);
        };
        let Some(placeholder) = placeholder(block) else {
            return Ok(None);
        };
        let text = json::to_vec(block)?;
        ensure!(
            text.len() as u64 <= MAX_BLOCK_SIZE,
            "the block is too large with {} bytes",
            text.len()
        );
        Ok(Some((placeholder, compress(*level, &text)?)))
    }
}

impl FromStr for BlockCompression {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        if s == "none" {
            return Ok(BlockCompression::None);
        }
        s.strip_prefix("zstd:")
            .and_then(|level| level.parse().ok())
            .filter(|level| (1..=Self::MAX_LEVEL).contains(level))
            .map(BlockCompression::Zstd)
            .ok_or_else(|| {
                anyhow!(
                    "invalid block compression `{s}`: must be `none` or `zstd:<level>` \
                     with a level between 1 and {}",
                    Self::MAX_LEVEL
                )
            })
    }
}

impl TryFrom<String> for BlockCompression {
    type Error = Error;

    fn try_from(s: String) -> Result<Self, Error> {
        s.parse()
    }
}

impl fmt::Display for BlockCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BlockCompression::None => write!(f, "none"),
            BlockCompression::Zstd(level) => write!(f, "zstd:{level}"),
        }
    }
}

impl From<BlockCompression> for String {
    fn from(compression: BlockCompression) -> Self {
        compression.to_string()
    }
}

/// Return the value for `data` for a compressed block, or `None` if the block
/// should not be compressed
fn placeholder(block: &json::Value) -> Option<json::Value> {
    let inner = block.get("block").unwrap_or(block);
    // The query that deletes blocks without a body looks inside `data`
    if inner.get("data") == Some(&json::Value::Null) {
        return None;
    }
    let timestamp = inner.get("timestamp").filter(|ts| ts.is_string())?;
    Some(json::json!({ "timestamp": timestamp, PLACEHOLDER_KEY: true }))
}

fn compress(level: i32, text: &[u8]) -> Result<Vec<u8>, Error> {
    let mut compressor = zstd::bulk::Compressor::new(level)?;
    compressor.include_checksum(true)?;
    Ok(compressor.compress(text)?)
}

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
        super::compress(1, &json::to_vec(value).unwrap()).unwrap()
    }

    #[test]
    fn parse_block_compression() {
        let cases = [
            ("none", BlockCompression::None),
            ("zstd:1", BlockCompression::Zstd(1)),
            ("zstd:19", BlockCompression::Zstd(19)),
        ];
        for (text, exp) in cases {
            let act: BlockCompression = text.parse().unwrap();
            assert_eq!(exp, act);
            assert_eq!(text, act.to_string());
        }
        for text in ["", "zstd", "zstd:", "zstd:0", "zstd:20", "zstd:-1", "lz4:1"] {
            text.parse::<BlockCompression>().unwrap_err();
        }
    }

    #[test]
    fn encode_keeps_timestamp_and_block() {
        let compression = BlockCompression::Zstd(1);
        let full = json!({ "block": { "timestamp": "0x1", "hash": "0x2" },
                           "transaction_receipts": [{ "status": "0x1" }] });
        let light = full["block"].clone();

        for block in [full, light] {
            let (data, data_zstd) = compression.encode(&block).unwrap().unwrap();
            assert!(is_placeholder(&data));
            assert_eq!("0x1", data["timestamp"]);
            assert_eq!(block, decompress(&data_zstd).unwrap());
            assert_eq!(None, BlockCompression::None.encode(&block).unwrap());
        }
    }

    #[test]
    fn encode_skips_blocks_it_must_not_compress() {
        let compression = BlockCompression::Zstd(1);
        for block in [
            json::Value::Null,
            json!({ "block": null }),
            json!({ "block": { "hash": "0x2" } }),
            json!({ "block": { "timestamp": "1", "data": null } }),
        ] {
            assert_eq!(None, compression.encode(&block).unwrap(), "{block}");
        }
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
