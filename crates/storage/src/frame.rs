//! A commit is one frame, even when a batch crosses the rotation threshold.
//! Header: magic, body length, inverted length, CRC32(body). All integers little endian.
//! Body: repeated (key length, value length or DELETE, expiry in ns, key, value).

use std::io::{self, BufRead, ErrorKind};

/// Frame checksum or layout failure, also used for foreign directory entries.
pub const CORRUPT: ErrorKind = ErrorKind::InvalidData;

const RECORD: usize = 12;
const DELETE: u16 = u16::MAX;

/// The commit frame codec. One frame per commit, encoded and replayed by the
/// same code so recovery sees exactly what a writer indexed.
pub struct Frame;

impl Frame {
    /// Magic plus length, inverted length and checksum, all little endian.
    pub const HEADER: usize = 16;
    /// The largest body one commit may carry, including record metadata.
    pub const LIMIT: usize = 8 << 20;

    /// Validate the combined encoded size of staged records.
    /// # Errors
    /// Rejects more than [`Frame::LIMIT`] bytes per commit.
    pub fn check_batch(bytes: usize) -> io::Result<()> {
        if bytes > Self::LIMIT {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    /// Encode changes into `out`, replacing its contents, calling `on_record`
    /// with each change and the byte offset of its value within the frame
    /// body, measured from the end of the header.
    /// # Errors
    /// Rejects empty commits, invalid records and bodies over [`Frame::LIMIT`].
    pub fn encode<'a>(
        out: &mut Vec<u8>,
        changes: impl Iterator<Item = Change<'a>>,
        mut on_record: impl FnMut(Change<'a>, u64),
    ) -> io::Result<()> {
        out.clear();
        out.extend_from_slice(b"NDB1");
        out.resize(Self::HEADER, 0);
        for change in changes {
            Self::check_batch(out.len() - Self::HEADER + change.size()?)?;
            let value = change.value.unwrap_or_default();
            let len =
                change.value.map_or(DELETE, |v| u16::try_from(v.len()).expect("bounded value"));
            out.extend_from_slice(
                &u16::try_from(change.key.len()).expect("bounded key").to_le_bytes(),
            );
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(&change.expiry.to_le_bytes());
            out.extend_from_slice(change.key);
            let value_offset = (out.len() - Self::HEADER) as u64;
            on_record(change, value_offset);
            out.extend_from_slice(value);
        }
        let body = &out[Self::HEADER..];
        if body.is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        assert!((RECORD..=Self::LIMIT).contains(&body.len()));
        let size = u32::try_from(body.len()).expect("bounded frame");
        let crc = crc32fast::hash(body);
        out[4..8].copy_from_slice(&size.to_le_bytes());
        out[8..12].copy_from_slice(&(!size).to_le_bytes());
        out[12..16].copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }

    /// Read one frame at `pos` and replay its records. Returns the position
    /// after the frame, or `None` for a torn tail: a short final append that
    /// only a damaged length field must never look like.
    /// # Errors
    /// Rejects bad magic, damaged lengths, checksum failures and oversized frames.
    pub fn read(
        reader: &mut impl BufRead,
        scratch: &mut Vec<u8>,
        pos: u64,
        remaining: u64,
        apply: impl FnMut(Change<'_>, u64),
    ) -> io::Result<Option<u64>> {
        let mut header = [0; Self::HEADER];
        if remaining < Self::HEADER as u64 {
            let partial = &mut header[..usize::try_from(remaining).expect("partial header")];
            reader.read_exact(partial)?;
            if !b"NDB1".starts_with(&partial[..partial.len().min(4)]) {
                return Err(CORRUPT.into());
            }
            return Ok(None);
        }
        reader.read_exact(&mut header)?;
        let [magic, size, inverse, checksum] = header.as_chunks::<4>().0 else { unreachable!() };
        let len = u32::from_le_bytes(*size);
        if magic != b"NDB1"
            || len != !u32::from_le_bytes(*inverse)
            || !(RECORD..=Self::LIMIT).contains(&(len as usize))
        {
            return Err(CORRUPT.into());
        }
        let size = Self::HEADER as u64 + u64::from(len);
        if remaining < size {
            return Ok(None);
        }
        // Borrow the buffered frame directly. Only boundary crossings need a copy.
        let len = len as usize;
        let buffered = reader.fill_buf()?;
        let consumed;
        let body = if let Some(body) = buffered.get(..len) {
            consumed = len;
            body
        } else {
            consumed = 0;
            scratch.resize(len, 0);
            reader.read_exact(scratch)?;
            scratch.as_slice()
        };
        if crc32fast::hash(body) != u32::from_le_bytes(*checksum) {
            return Err(CORRUPT.into());
        }
        Self::replay(body, pos + Self::HEADER as u64, apply)?;
        reader.consume(consumed);
        Ok(Some(pos + size))
    }

    /// Replay records from an already checksummed body, calling `apply` with
    /// each change and the byte offset of its value.
    /// # Errors
    /// Rejects records that fail [`Change::size`] validation.
    pub fn replay(
        mut bytes: &[u8],
        mut offset: u64,
        mut apply: impl FnMut(Change<'_>, u64),
    ) -> io::Result<()> {
        while !bytes.is_empty() {
            let (header, rest) = bytes.split_at_checked(RECORD).ok_or(CORRUPT)?;
            let key_len = u16::from_le_bytes([header[0], header[1]]) as usize;
            let len = u16::from_le_bytes([header[2], header[3]]);
            let expiry = u64::from_le_bytes(header[4..].try_into().expect("fixed header"));
            let (key, rest) = rest.split_at_checked(key_len).ok_or(CORRUPT)?;
            let (data, tail) = rest
                .split_at_checked(if len == DELETE { 0 } else { len as usize })
                .ok_or(CORRUPT)?;
            let change = Change { key, value: (len != DELETE).then_some(data), expiry };
            let size = change.size().map_err(|_| CORRUPT)?;
            offset += size as u64;
            apply(change, offset - data.len() as u64);
            bytes = tail;
        }
        Ok(())
    }
}

/// A borrowed record in one atomic commit.
#[derive(Clone, Copy)]
pub struct Change<'a> {
    /// Byte string identifying the record.
    pub key: &'a [u8],
    /// `None` is a tombstone, distinct from an empty value.
    pub value: Option<&'a [u8]>,
    /// Absolute Unix time in nanoseconds, or zero for a tombstone.
    pub expiry: u64,
}

impl Change<'_> {
    /// Return the encoded size including record metadata.
    /// # Errors
    /// Rejects records larger than 32 KiB or tombstones with an expiry.
    pub fn size(self) -> io::Result<usize> {
        let size = RECORD + self.key.len() + self.value.map_or(0, <[u8]>::len);
        if size > 32 * 1024 || (self.value.is_none() && self.expiry != 0) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(size)
    }
}
