// Conversion of lib/config/pullorder.go.

use std::fmt;

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PullOrder(pub i32);

pub const PULL_ORDER_RANDOM: PullOrder = PullOrder(0);
pub const PULL_ORDER_ALPHABETIC: PullOrder = PullOrder(1);
pub const PULL_ORDER_SMALLEST_FIRST: PullOrder = PullOrder(2);
pub const PULL_ORDER_LARGEST_FIRST: PullOrder = PullOrder(3);
pub const PULL_ORDER_OLDEST_FIRST: PullOrder = PullOrder(4);
pub const PULL_ORDER_NEWEST_FIRST: PullOrder = PullOrder(5);

impl fmt::Display for PullOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            PULL_ORDER_RANDOM => "random",
            PULL_ORDER_ALPHABETIC => "alphabetic",
            PULL_ORDER_SMALLEST_FIRST => "smallestFirst",
            PULL_ORDER_LARGEST_FIRST => "largestFirst",
            PULL_ORDER_OLDEST_FIRST => "oldestFirst",
            PULL_ORDER_NEWEST_FIRST => "newestFirst",
            _ => "unknown",
        })
    }
}

impl PullOrder {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"random" => PULL_ORDER_RANDOM,
            b"alphabetic" => PULL_ORDER_ALPHABETIC,
            b"smallestFirst" => PULL_ORDER_SMALLEST_FIRST,
            b"largestFirst" => PULL_ORDER_LARGEST_FIRST,
            b"oldestFirst" => PULL_ORDER_OLDEST_FIRST,
            b"newestFirst" => PULL_ORDER_NEWEST_FIRST,
            _ => PULL_ORDER_RANDOM,
        };
        Ok(())
    }
}

crate::encoding::text_marshaler!(PullOrder, PULL_ORDER_RANDOM);
