use diesel::sql_types::{Binary, Nullable};
use diesel_derives::QueryableByName;
use graph::prelude::hex;
use graph::prelude::transaction_receipt::LightTransactionReceipt;
use itertools::Itertools;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::convert::TryFrom;

/// The receipts in the JSON for a block. Skipping everything else is a lot
/// faster than reading the whole block
#[derive(Deserialize)]
pub(crate) struct BlockReceipts {
    #[serde(default)]
    pub(crate) transaction_receipts: Vec<RawTransactionReceipt>,
}

/// Type that comes straight out of a SQL query, or out of the JSON for a block.
/// Both must produce the same receipts
#[derive(Deserialize, QueryableByName)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawTransactionReceipt {
    #[diesel(sql_type = Binary)]
    #[serde(deserialize_with = "hex_bytes")]
    transaction_hash: Vec<u8>,
    #[diesel(sql_type = Binary)]
    #[serde(deserialize_with = "hex_bytes")]
    transaction_index: Vec<u8>,
    #[diesel(sql_type = Nullable<Binary>)]
    #[serde(default, deserialize_with = "optional_hex_bytes")]
    block_hash: Option<Vec<u8>>,
    #[diesel(sql_type = Nullable<Binary>)]
    #[serde(default, deserialize_with = "optional_hex_bytes")]
    block_number: Option<Vec<u8>>,
    #[diesel(sql_type = Nullable<Binary>)]
    #[serde(default, deserialize_with = "optional_hex_bytes")]
    gas_used: Option<Vec<u8>>,
    #[diesel(sql_type = Nullable<Binary>)]
    #[serde(default, deserialize_with = "optional_hex_bytes")]
    status: Option<Vec<u8>>,
}

fn hex_bytes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let text = String::deserialize(deserializer)?;
    hex_to_bytes(&text).map_err(D::Error::custom)
}

fn optional_hex_bytes<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<u8>>, D::Error> {
    let text = Option::<String>::deserialize(deserializer)?;
    text.map(|text| hex_to_bytes(&text))
        .transpose()
        .map_err(D::Error::custom)
}

/// Do the same as the SQL function `ethereum_hex_to_bytea`
fn hex_to_bytes(text: &str) -> Result<Vec<u8>, anyhow::Error> {
    let digits = text
        .strip_prefix("0x")
        .filter(|digits| !digits.is_empty())
        .ok_or_else(|| anyhow::anyhow!("invalid hexadecimal string `{text}`"))?;
    let bytes = if digits.len() % 2 == 0 {
        hex::decode(digits)
    } else {
        hex::decode(format!("0{digits}"))
    };
    bytes.map_err(|e| anyhow::anyhow!("invalid hexadecimal string `{text}`: {e}"))
}

impl TryFrom<RawTransactionReceipt> for LightTransactionReceipt {
    type Error = anyhow::Error;

    fn try_from(value: RawTransactionReceipt) -> Result<Self, Self::Error> {
        let RawTransactionReceipt {
            transaction_hash,
            transaction_index,
            block_hash,
            block_number,
            gas_used,
            status,
        } = value;

        let transaction_hash = drain_vector(transaction_hash)?;
        let transaction_index = drain_vector(transaction_index)?;
        let block_hash = block_hash.map(drain_vector).transpose()?;
        let block_number = block_number.map(drain_vector).transpose()?;
        let gas_used = gas_used.map(drain_vector).transpose()?;

        // Convert big-endian bytes to numbers
        let transaction_index = u64::from_be_bytes(transaction_index);
        let block_number = block_number.map(u64::from_be_bytes);
        let gas_used = gas_used.map(u64::from_be_bytes).unwrap_or(0);

        // Status is non-zero for success, zero for failure. Works for any byte length.
        // Defaults to true for pre-Byzantium receipts (no status field), consistent with alloy.
        let status = status
            .map(|bytes| bytes.iter().any(|&b| b != 0))
            .unwrap_or(true);

        Ok(LightTransactionReceipt {
            transaction_hash: transaction_hash.into(),
            transaction_index,
            block_hash: block_hash.map(Into::into),
            block_number,
            gas_used,
            status,
        })
    }
}

/// Converts Vec<u8> to [u8; N], where N is the vector's expected length.
/// Fails if input size is larger than output size.
pub(crate) fn drain_vector<const N: usize>(input: Vec<u8>) -> Result<[u8; N], anyhow::Error> {
    anyhow::ensure!(input.len() <= N, "source is larger than output");
    let mut output = [0u8; N];
    let start = output.len() - input.len();
    output[start..].iter_mut().set_from(input);
    Ok(output)
}

#[test]
fn test_hex_to_bytes() {
    assert_eq!(vec![1], hex_to_bytes("0x1").unwrap());
    assert_eq!(vec![0], hex_to_bytes("0x0").unwrap());
    assert_eq!(
        vec![0xde, 0xad, 0xbe, 0xef],
        hex_to_bytes("0xdeadbeef").unwrap()
    );
    for text in ["", "0x", "1", "0xzz"] {
        hex_to_bytes(text).unwrap_err();
    }
}

#[test]
fn test_receipts_from_block() {
    use graph::prelude::serde_json::{self as json, json};

    fn read(block: &str) -> Result<Vec<(u64, bool, u64)>, anyhow::Error> {
        let block: BlockReceipts = json::from_str(block)?;
        block
            .transaction_receipts
            .into_iter()
            .map(LightTransactionReceipt::try_from)
            .map_ok(|r| (r.transaction_index, r.status, r.gas_used))
            .collect()
    }
    let receipts = |value: json::Value| read(&json!({ "transaction_receipts": value }).to_string());
    let hash = format!("0x{}", "ab".repeat(32));

    // Receipts from before the Byzantium fork do not have a status
    let act = receipts(json!([
        { "transactionHash": hash, "transactionIndex": "0x1", "status": "0x0" },
        { "transactionHash": hash, "transactionIndex": "0x2", "status": null },
        { "transactionHash": hash, "transactionIndex": "0x3", "status": "0x1", "gasUsed": "0x5208" },
    ]))
    .unwrap();
    assert_eq!(vec![(1, false, 0), (2, true, 0), (3, true, 21000)], act);

    // Everything but the receipts is ignored, and escapes in text are read
    let block = format!(
        r#"{{"block": {{"difficulty": 123456789012345678901234567890, "uncles": [1.5, null]}},
            "transaction_receipts": [
              {{"logs": [{{"data": "0x"}}], "transactionIndex": "\u0030x7",
                "transactionHash": "{hash}", "root": 12}}]}}"#
    );
    assert_eq!(vec![(7, true, 0)], read(&block).unwrap());
    for block in [
        "{}",
        r#"{"hash": "0x1"}"#,
        r#"{"transaction_receipts": []}"#,
    ] {
        assert!(read(block).unwrap().is_empty());
    }

    for value in [
        json!(null),
        json!("0x1"),
        json!({}),
        json!([null]),
        json!([{ "transactionIndex": "0x1" }]),
        json!([{ "transactionHash": null, "transactionIndex": "0x1" }]),
        json!([{ "transactionHash": hash, "transactionIndex": 1 }]),
        json!([{ "transactionHash": hash, "transactionIndex": "1" }]),
        json!([{ "transactionHash": hash, "transactionIndex": "0x1", "status": true }]),
        json!([{ "transactionHash": hash, "transactionIndex": "0x1", "status": "0xzz" }]),
    ] {
        receipts(value.clone()).expect_err(&value.to_string());
    }
    read(r#"{"transaction_receipts": []"#).unwrap_err();
}

#[test]
fn test_drain_vector() {
    let input = vec![191, 153, 17];
    let expected_output = [0, 0, 0, 0, 0, 191, 153, 17];
    let result = drain_vector(input).expect("failed to drain vector into array");
    assert_eq!(result, expected_output);
}
