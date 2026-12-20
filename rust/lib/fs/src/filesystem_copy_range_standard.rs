// Conversion of lib/fs/filesystem_copy_range_standard.go.

use go::errors::{self, Error};

use crate::filesystem::File;

pub(crate) fn copy_range_standard(
    src: &dyn File,
    dst: &dyn File,
    mut src_offset: i64,
    mut dst_offset: i64,
    mut size: i64,
) -> Result<(), Error> {
    const BUF_SIZE: i64 = 4 << 20;

    let mut buf = vec![0u8; BUF_SIZE as usize];

    // TODO: In go 1.15, we should use file.ReadFrom that uses copy_file_range underneath.

    // ReadAt and WriteAt does not modify the position of the file.
    while size > 0 {
        if size < BUF_SIZE {
            buf.truncate(size as usize);
        }
        let n = match src.read_at(&mut buf, src_offset) {
            Ok(n) => n,
            Err(err) => {
                if errors::is(&err, &errors::EOF) {
                    return Err(errors::ERR_UNEXPECTED_EOF.clone());
                }
                return Err(err);
            }
        };
        dst.write_at(&buf[..n], dst_offset)?;
        src_offset += n as i64;
        dst_offset += n as i64;
        size -= n as i64;
    }

    Ok(())
}
