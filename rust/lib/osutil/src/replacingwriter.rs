// Conversion of lib/osutil/replacingwriter.go.

use std::io::Write;

pub struct ReplacingWriter<W: Write> {
    pub writer: W,
    pub from: u8,
    pub to: Vec<u8>,
}

impl<W: Write> Write for ReplacingWriter<W> {
    /// Returns the input bytes consumed, as `io::Write` requires: each
    /// replaced `from` byte counts once. Go counts a replacement only when
    /// `to` is non-empty and fully written, so its count falls short of the
    /// input when `to` is empty, which would make `write_all` resend bytes.
    /// Go returns the count together with an error; here an error from the
    /// final write wins over the count.
    fn write(&mut self, bs: &[u8]) -> std::io::Result<usize> {
        let mut written = 0;
        let mut bs = bs;

        let mut newline_idx = bs.iter().position(|&b| b == self.from);
        while let Some(idx) = newline_idx {
            match self.writer.write(&bs[..idx]) {
                Ok(n) => written += n,
                Err(_) => break,
            }
            if !self.to.is_empty() {
                // Go shadows err here, so a failed replacement write only
                // ends the loop; the rest of bs is still written below.
                if self.writer.write_all(&self.to).is_err() {
                    break;
                }
            }
            written += 1;
            bs = &bs[idx + 1..];
            newline_idx = bs.iter().position(|&b| b == self.from);
        }

        let n = self.writer.write(bs)?;
        written += n;

        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

/// LineEndingsWriter returns a writer that writes platform-appropriate line
/// endings. (This is a no-op on non-Windows platforms.)
///
/// Only the non-Windows behaviour is converted, so the writer comes back as
/// it was given.
pub fn line_endings_writer<W: Write>(w: W) -> W {
    w
}
