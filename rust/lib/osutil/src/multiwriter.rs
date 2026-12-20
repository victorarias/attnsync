// Conversion of lib/osutil/multiwriter.go.

use std::io::Write;

use go::errors::Error;

/// TolerantMultiWriter writes to all of its writers, like io.MultiWriter,
/// except that a failing write to one writer does not prevent writing to the
/// others.
pub struct TolerantMultiWriter(pub Vec<Box<dyn Write + Send>>);

impl Write for TolerantMultiWriter {
    /// Go returns the largest count together with the joined errors; a Rust
    /// writer returns one or the other, so any failure is the result.
    fn write(&mut self, p: &[u8]) -> std::io::Result<usize> {
        let mut n = 0;
        let mut errs = Vec::new();

        for w in &mut self.0 {
            match w.write(p) {
                Ok(written) => n = n.max(written),
                Err(err) => errs.push(Error::from(err)),
            }
        }

        match go::errors::join(errs) {
            Some(err) => Err(err.into()),
            None => Ok(n),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        for w in &mut self.0 {
            w.flush()?;
        }
        Ok(())
    }
}
