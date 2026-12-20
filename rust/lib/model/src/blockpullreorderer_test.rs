// Conversion of lib/model/blockpullreorderer_test.go.

use protocol::{BlockInfo, DeviceID};

use crate::testutils_test::{DEVICE1, DEVICE2, MY_ID};
use crate::{
    BlockPullReorderer, InOrderBlockPullReorderer, chunk, new_standard_block_pull_reorderer,
};

fn some_blocks() -> Vec<BlockInfo> {
    vec![
        BlockInfo {
            offset: 1,
            ..Default::default()
        },
        BlockInfo {
            offset: 2,
            ..Default::default()
        },
        BlockInfo {
            offset: 3,
            ..Default::default()
        },
    ]
}

#[test]
fn test_chunk() {
    struct Args {
        blocks: Vec<BlockInfo>,
        part_count: usize,
    }
    let some_blocks = some_blocks();
    let tests: Vec<(&str, Args, Vec<Vec<BlockInfo>>)> = vec![
        (
            "one",
            Args {
                blocks: some_blocks.clone(),
                part_count: 1,
            },
            vec![some_blocks.clone()],
        ),
        (
            "two",
            Args {
                blocks: some_blocks.clone(),
                part_count: 2,
            },
            vec![some_blocks[..2].to_vec(), some_blocks[2..].to_vec()],
        ),
        (
            "three",
            Args {
                blocks: some_blocks.clone(),
                part_count: 3,
            },
            vec![
                some_blocks[..1].to_vec(),
                some_blocks[1..2].to_vec(),
                some_blocks[2..].to_vec(),
            ],
        ),
        (
            "four",
            Args {
                blocks: some_blocks.clone(),
                part_count: 4,
            },
            vec![
                some_blocks[..1].to_vec(),
                some_blocks[1..2].to_vec(),
                some_blocks[2..].to_vec(),
            ],
        ),
        // Never happens as myIdx would be -1, so we'd return in order.
        (
            "zero",
            Args {
                blocks: some_blocks.clone(),
                part_count: 0,
            },
            vec![some_blocks.clone()],
        ),
        (
            "empty-one",
            Args {
                blocks: Vec::new(),
                part_count: 1,
            },
            vec![],
        ),
        (
            "empty-zero",
            Args {
                blocks: Vec::new(),
                part_count: 0,
            },
            vec![Vec::new()],
        ),
    ];
    for (name, args, want) in tests {
        let got = chunk(&args.blocks, args.part_count);
        assert_eq!(got, want, "{}: chunk() = {:?}, want {:?}", name, got, want);
    }
}

#[test]
fn test_in_order_block_pull_reorderer_reorder() {
    let tests = vec![("basic", some_blocks(), some_blocks())];
    for (name, blocks, want) in tests {
        let in_ = InOrderBlockPullReorderer;
        let got = in_.reorder(blocks);
        assert_eq!(
            got, want,
            "{}: Reorder() = {:?}, want {:?}",
            name, got, want
        );
    }
}

#[test]
fn test_standard_block_pull_reorderer_reorder() {
    // Order the devices, so we know their ordering ahead of time.
    let mut devices: Vec<DeviceID> = vec![*MY_ID, *DEVICE1, *DEVICE2];
    devices.sort_by(|a, b| a.compare(b));

    let blocks = |i: &[i64]| -> Vec<BlockInfo> {
        let mut b = Vec::with_capacity(i.len());
        for &v in i {
            b.push(BlockInfo {
                offset: v,
                ..Default::default()
            });
        }
        b
    };
    struct Case {
        name: &'static str,
        my_id: DeviceID,
        devices: Vec<DeviceID>,
        blocks: Vec<BlockInfo>,
        want: Vec<BlockInfo>,
    }
    let tests = vec![
        Case {
            name: "front",
            my_id: devices[0],
            devices: vec![devices[1], devices[2]],
            blocks: blocks(&[1, 2, 3]),
            want: blocks(&[1, 2, 3]),
        },
        Case {
            name: "back",
            my_id: devices[2],
            devices: vec![devices[0], devices[1]],
            blocks: blocks(&[1, 2, 3]),
            want: blocks(&[3, 1, 2]),
        },
        Case {
            name: "few-blocks",
            my_id: devices[2],
            devices: vec![devices[0], devices[1]],
            blocks: blocks(&[1]),
            want: blocks(&[1]),
        },
        Case {
            name: "more-than-one-block",
            my_id: devices[1],
            devices: vec![devices[0]],
            blocks: blocks(&[1, 2, 3, 4]),
            want: blocks(&[3, 4, 1, 2]),
        },
        Case {
            name: "empty-blocks",
            my_id: devices[0],
            devices: vec![devices[1]],
            blocks: blocks(&[]),
            want: blocks(&[]),
        },
    ];
    for tt in tests {
        let mut p = new_standard_block_pull_reorderer(tt.my_id, &tt.devices);
        p.shuffle = Box::new(|_| {}); // Noop shuffle
        let got = p.reorder(tt.blocks);
        assert_eq!(
            got, tt.want,
            "{}: reorderBlocksForDevices() = {:?}, want {:?} (my idx: {}, count {})",
            tt.name, got, tt.want, p.my_index, p.count
        );
    }
}
