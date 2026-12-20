// Conversion of lib/config/blockpullorder.go.

use std::fmt;

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct BlockPullOrder(pub i32);

pub const BLOCK_PULL_ORDER_STANDARD: BlockPullOrder = BlockPullOrder(0);
pub const BLOCK_PULL_ORDER_RANDOM: BlockPullOrder = BlockPullOrder(1);
pub const BLOCK_PULL_ORDER_IN_ORDER: BlockPullOrder = BlockPullOrder(2);

impl fmt::Display for BlockPullOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            BLOCK_PULL_ORDER_STANDARD => "standard",
            BLOCK_PULL_ORDER_RANDOM => "random",
            BLOCK_PULL_ORDER_IN_ORDER => "inOrder",
            _ => "unknown",
        })
    }
}

impl BlockPullOrder {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"standard" => BLOCK_PULL_ORDER_STANDARD,
            b"random" => BLOCK_PULL_ORDER_RANDOM,
            b"inOrder" => BLOCK_PULL_ORDER_IN_ORDER,
            _ => BLOCK_PULL_ORDER_STANDARD,
        };
        Ok(())
    }
}

crate::encoding::text_marshaler!(BlockPullOrder, BLOCK_PULL_ORDER_STANDARD);
