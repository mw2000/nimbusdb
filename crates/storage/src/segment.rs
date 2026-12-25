//! Segment files are numbered logs. A `.base` file is a sealed checkpoint that
//! supersedes every smaller file number.

use std::fs;
use std::io;
use std::path::Path;

use crate::frame::CORRUPT;

/// Segment file naming and directory scanning.
pub struct Segment;

impl Segment {
    /// The file name for segment `id`: `NNNNNNNNNNNNNNNNNNNN.base` when
    /// sealed, `.log` otherwise.
    #[must_use]
    pub fn filename(id: u64, sealed: bool) -> String {
        let ext = if sealed { "base" } else { "log" };
        format!("{id:020}.{ext}")
    }

    /// List segment ids with their sealed flags, sorted ascending.
    /// # Errors
    /// Rejects any entry that is not a segment or the checkpoint staging file.
    pub fn scan(dir: &Path) -> io::Result<Vec<(u64, bool)>> {
        let mut list = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(CORRUPT)?;
            if name == "nimbus.tmp" {
                continue;
            }
            let (number, ext) = name.split_once('.').ok_or(CORRUPT)?;
            if number.len() != 20
                || !number.bytes().all(|b| b.is_ascii_digit())
                || !matches!(ext, "log" | "base")
                || !entry.file_type()?.is_file()
            {
                return Err(io::Error::new(
                    CORRUPT,
                    "expected a dedicated Rust NimbusDB directory",
                ));
            }
            list.push((number.parse().map_err(|_| CORRUPT)?, ext == "base"));
        }
        list.sort_unstable();
        Ok(list)
    }
}
