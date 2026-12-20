// Conversion of lib/model/blockpullreorderer.go.

use protocol::{BlockInfo, DeviceID};

pub(crate) trait BlockPullReorderer: Send + Sync {
    fn reorder(&self, blocks: Vec<BlockInfo>) -> Vec<BlockInfo>;
}

pub(crate) fn new_block_pull_reorderer(
    order: config::BlockPullOrder,
    id: DeviceID,
    other_devices: &[DeviceID],
) -> Box<dyn BlockPullReorderer> {
    match order {
        config::BLOCK_PULL_ORDER_RANDOM => Box::new(RandomOrderBlockPullReorderer),
        config::BLOCK_PULL_ORDER_IN_ORDER => Box::new(InOrderBlockPullReorderer),
        _ => Box::new(new_standard_block_pull_reorderer(id, other_devices)),
    }
}

pub(crate) struct InOrderBlockPullReorderer;

impl BlockPullReorderer for InOrderBlockPullReorderer {
    fn reorder(&self, blocks: Vec<BlockInfo>) -> Vec<BlockInfo> {
        blocks
    }
}

pub(crate) struct RandomOrderBlockPullReorderer;

impl BlockPullReorderer for RandomOrderBlockPullReorderer {
    fn reorder(&self, mut blocks: Vec<BlockInfo>) -> Vec<BlockInfo> {
        rand::shuffle(&mut blocks);
        blocks
    }
}

/// Go's `shuffle func(any)`, replaced by tests.
pub(crate) type ShuffleFn = Box<dyn Fn(&mut [BlockInfo]) + Send + Sync>;

pub(crate) struct StandardBlockPullReorderer {
    pub(crate) my_index: i64,
    pub(crate) count: i64,
    /// Used for test
    pub(crate) shuffle: ShuffleFn,
}

pub(crate) fn new_standard_block_pull_reorderer(
    id: DeviceID,
    other_devices: &[DeviceID],
) -> StandardBlockPullReorderer {
    let _ = (id, other_devices);
    todo!("blockpullreorderer.go:newStandardBlockPullReorderer")
}

impl BlockPullReorderer for StandardBlockPullReorderer {
    fn reorder(&self, blocks: Vec<BlockInfo>) -> Vec<BlockInfo> {
        let _ = blocks;
        todo!("blockpullreorderer.go:standardBlockPullReorderer.Reorder")
    }
}

pub(crate) fn chunk(blocks: &[BlockInfo], part_count: usize) -> Vec<Vec<BlockInfo>> {
    if part_count == 0 {
        return vec![blocks.to_vec()];
    }
    let count = blocks.len();
    let chunk_size = count.div_ceil(part_count);
    let mut parts = Vec::with_capacity(part_count);
    let mut i = 0;
    while i < count {
        let end = (i + chunk_size).min(count);
        parts.push(blocks[i..end].to_vec());
        i += chunk_size;
    }
    parts
}
