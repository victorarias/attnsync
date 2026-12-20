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

/// Go's `shuffle func(any)`, replaced by tests. Go only ever shuffles the
/// chunk index slice with it, so it takes the indexes.
pub(crate) type ShuffleFn = Box<dyn Fn(&mut [usize]) + Send + Sync>;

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
    let mut all_devices = other_devices.to_vec();
    all_devices.push(id);
    all_devices.sort_by(|a, b| a.compare(b));
    // Find our index
    let mut my_index: i64 = -1;
    for (i, dev) in all_devices.iter().enumerate() {
        if *dev == id {
            my_index = i as i64;
            break;
        }
    }
    if my_index < 0 {
        panic!("bug: could not find my own index");
    }
    StandardBlockPullReorderer {
        my_index,
        count: all_devices.len() as i64,
        shuffle: Box::new(rand::shuffle::<usize>),
    }
}

impl BlockPullReorderer for StandardBlockPullReorderer {
    fn reorder(&self, blocks: Vec<BlockInfo>) -> Vec<BlockInfo> {
        if blocks.is_empty() {
            return blocks;
        }

        // Split the blocks into len(allDevices) chunks. Chunk count might be less than device count, if there are more
        // devices than blocks.
        let chunks = chunk(&blocks, self.count as usize);

        let mut new_blocks = Vec::with_capacity(blocks.len());

        // First add our own chunk. We might fall off the list if there are more devices than chunks...
        let my_index = self.my_index as usize;
        if my_index < chunks.len() {
            new_blocks.extend_from_slice(&chunks[my_index]);
        }

        // The rest of the chunks we fetch in a random order in whole chunks.
        // Generate chunk index slice and shuffle it
        let mut indexes: Vec<usize> = Vec::with_capacity(chunks.len().saturating_sub(1));
        for i in 0..chunks.len() {
            if i != my_index {
                indexes.push(i);
            }
        }

        (self.shuffle)(&mut indexes);

        // Append the chunks in the order of the index slices.
        for idx in indexes {
            new_blocks.extend_from_slice(&chunks[idx]);
        }

        new_blocks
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
