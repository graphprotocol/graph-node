use std::collections::HashMap;

use crate::{env::ENV_VARS, prelude::BlockNumber};

/// Mean blocks per epoch from the Epoch Block Oracle over epochs 1415–1425
const EPOCH_BLOCKS: &[(&str, BlockNumber)] = &[
    ("mainnet", 7_200),
    ("arbitrum-one", 307_890),
    ("base", 43_337),
    ("optimism", 43_337),
    ("gnosis", 16_668),
    ("matic", 57_781),
    ("bsc", 192_514),
    ("avalanche", 90_018),
    ("celo", 86_674),
    ("unichain", 86_674),
    ("sonic", 51_354),
    ("zksync-era", 12_109),
    ("scroll", 10_887),
    ("linea", 9_580),
    ("rootstock", 2_832),
];

/// Blocks per epoch for each chain, with overrides from the config file.
/// Sizes `prune: auto` so the current epoch's start block, which allocation
/// closes need a POI for, is not pruned.
#[derive(Clone, Debug, Default)]
pub struct EpochBlocks(HashMap<String, BlockNumber>);

impl EpochBlocks {
    pub fn new(overrides: HashMap<String, BlockNumber>) -> Self {
        EpochBlocks(overrides)
    }

    /// Blocks of history that cover one epoch on `chain`. Chains with no
    /// known epoch length get the longest one.
    pub fn history_blocks(&self, chain: &str) -> BlockNumber {
        let epoch = self.0.get(chain).copied().unwrap_or_else(|| {
            EPOCH_BLOCKS
                .iter()
                .find(|(name, _)| *name == chain)
                .map(|(_, blocks)| *blocks)
                .unwrap_or_else(|| EPOCH_BLOCKS.iter().map(|(_, b)| *b).fold(0, i32::max))
        });
        Self::pad(epoch)
    }

    /// History for `prune: auto` on `chain`; `GRAPH_MIN_HISTORY_BLOCKS` wins when set
    pub fn auto_history_blocks(&self, chain: &str) -> BlockNumber {
        ENV_VARS
            .min_history_blocks
            .unwrap_or_else(|| self.history_blocks(chain))
    }

    /// Adds half an epoch: epochs can have more blocks than the mean, and the
    /// POI block stays at the previous epoch's start while the oracle is late
    pub fn pad(epoch: BlockNumber) -> BlockNumber {
        epoch.saturating_add(epoch / 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_blocks() {
        let built_in = |chain: &str| EPOCH_BLOCKS.iter().find(|(n, _)| *n == chain).unwrap().1;
        let longest = EPOCH_BLOCKS.iter().map(|(_, b)| *b).max().unwrap();
        let epochs = EpochBlocks::new(HashMap::from([
            ("mainnet".to_string(), 1_000),
            ("new-chain".to_string(), 2_000),
            ("huge".to_string(), BlockNumber::MAX),
        ]));

        assert_eq!(
            epochs.history_blocks("matic"),
            EpochBlocks::pad(built_in("matic"))
        );
        // Config overrides a built-in chain and adds a new one
        assert_eq!(epochs.history_blocks("mainnet"), 1_500);
        assert_eq!(epochs.history_blocks("new-chain"), 3_000);
        // Unknown chains get the longest built-in epoch, not the longest override
        assert_eq!(epochs.history_blocks("unknown"), EpochBlocks::pad(longest));
        assert_eq!(epochs.history_blocks("huge"), BlockNumber::MAX);
    }
}
