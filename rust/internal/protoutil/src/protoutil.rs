use std::sync::LazyLock;

use go::errors::{self, Error};

static ERR_BUFFER_TOO_SMALL: LazyLock<Error> = LazyLock::new(|| errors::new("buffer too small"));

/// Marshals `pb` into the front of `buf`, returning the length written.
pub fn marshal_to(buf: &mut [u8], pb: &impl prost::Message) -> Result<usize, Error> {
    let sz = pb.encoded_len();
    if buf.len() < sz {
        return Err(ERR_BUFFER_TOO_SMALL.clone());
    } else if sz == 0 {
        return Ok(0);
    }
    let mut out = &mut buf[..sz];
    // Encoding into a slice cannot reallocate (Go's "can't happen" panic);
    // the only failure is a short buffer, ruled out above.
    pb.encode(&mut out)
        .map_err(|e| errors::new(e.to_string()))?;
    Ok(sz)
}
