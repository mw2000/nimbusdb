//! A commit is one frame, even when a batch crosses the rotation threshold.
//! Header: magic, body length, inverted length, CRC32(body). All integers little endian.
//! Body: repeated (key length, value length or DELETE, expiry in ns, key, value).

use std::io::{self, ErrorKind};

/// Frame checksum or layout failure, also used for foreign directory entries.
pub const CORRUPT: ErrorKind = ErrorKind::InvalidData;

/// Encoded record metadata: key length, value length, expiry.
pub const RECORD: usize = 12;
/// The value length that marks a tombstone.
pub const DELETE: u16 = u16::MAX;

/// The commit frame codec. Hint blocks share the same checksummed envelope
/// under a different magic.
pub struct Frame;

impl Frame {
    /// Magic plus length, inverted length and checksum, all little endian.
    pub const HEADER: usize = 16;
    /// The largest body one commit may carry, including record metadata.
    pub const LIMIT: usize = 8 << 20;
    /// Marks a commit frame.
    pub const MAGIC: &[u8; 4] = b"NDB1";

    /// Validate the combined encoded size of staged records.
    /// # Errors
    /// Rejects more than [`Frame::LIMIT`] bytes per commit.
    pub fn check_batch(bytes: usize) -> io::Result<()> {
        if bytes > Self::LIMIT {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    /// Append one commit frame to `out`, which is left as it was on failure.
    /// # Errors
    /// Rejects empty commits, invalid records and bodies over [`Frame::LIMIT`].
    pub fn encode<'a>(
        out: &mut Vec<u8>,
        changes: impl Iterator<Item = Change<'a>>,
    ) -> io::Result<()> {
        let start = out.len();
        let result = Self::extend(out, changes);
        if result.is_err() {
            out.truncate(start);
        }
        result
    }

    /// Append one commit frame to `out`, which may be left with part of it.
    /// # Errors
    /// See [`Frame::encode`].
    pub fn extend<'a>(
        out: &mut Vec<u8>,
        changes: impl Iterator<Item = Change<'a>>,
    ) -> io::Result<()> {
        let start = out.len();
        out.resize(start + Self::HEADER, 0);
        let body = out.len();
        for change in changes {
            Self::check_batch(out.len() - body + change.size()?)?;
            let value = change.value.unwrap_or_default();
            let len =
                change.value.map_or(DELETE, |v| u16::try_from(v.len()).expect("bounded value"));
            let mut header = [0; RECORD];
            header[..2].copy_from_slice(
                &u16::try_from(change.key.len()).expect("bounded key").to_le_bytes(),
            );
            header[2..4].copy_from_slice(&len.to_le_bytes());
            header[4..].copy_from_slice(&change.expiry.to_le_bytes());
            out.extend_from_slice(&header);
            out.extend_from_slice(change.key);
            out.extend_from_slice(value);
        }
        if out.len() == body {
            return Err(ErrorKind::InvalidInput.into());
        }
        Self::close(Self::MAGIC, &mut out[start..]);
        Ok(())
    }

    /// Cut the first frame off `frames`, which this process just encoded, and
    /// return it whole. Skips every check that [`Frame::split`] makes.
    #[must_use]
    pub fn next(frames: &[u8]) -> (&[u8], &[u8]) {
        let len = u32::from_le_bytes(frames[4..8].try_into().expect("fixed header"));
        frames.split_at(Self::HEADER + len as usize)
    }

    /// Fill in the envelope header reserved at the front of `block`.
    pub fn close(magic: &[u8; 4], block: &mut [u8]) {
        let (header, body) = block.split_at_mut(Self::HEADER);
        assert!((RECORD..=Self::LIMIT).contains(&body.len()));
        let size = u32::try_from(body.len()).expect("bounded frame");
        header[..4].copy_from_slice(magic);
        header[4..8].copy_from_slice(&size.to_le_bytes());
        header[8..12].copy_from_slice(&(!size).to_le_bytes());
        header[12..].copy_from_slice(&crc32fast::hash(body).to_le_bytes());
    }

    /// Verify the envelope at the front of `bytes` and return its body, or
    /// `None` for a torn tail: a short final append that a damaged length
    /// field must never look like.
    /// # Errors
    /// Rejects bad magic, damaged lengths, checksum failures and oversized frames.
    pub fn split<'a>(magic: &[u8; 4], bytes: &'a [u8]) -> io::Result<Option<&'a [u8]>> {
        let Some((header, rest)) = bytes.split_first_chunk::<{ Self::HEADER }>() else {
            if !magic.starts_with(&bytes[..bytes.len().min(4)]) {
                return Err(CORRUPT.into());
            }
            return Ok(None);
        };
        let [found, size, inverse, checksum] = header.as_chunks::<4>().0 else { unreachable!() };
        let len = u32::from_le_bytes(*size);
        if found != magic
            || len != !u32::from_le_bytes(*inverse)
            || !(RECORD..=Self::LIMIT).contains(&(len as usize))
        {
            return Err(CORRUPT.into());
        }
        let Some(body) = rest.get(..len as usize) else {
            return Ok(None);
        };
        if crc32fast::hash(body) != u32::from_le_bytes(*checksum) {
            return Err(CORRUPT.into());
        }
        Ok(Some(body))
    }
}

/// Walks the changes in one frame body, yielding each with the byte offset of
/// its value.
#[derive(Clone)]
pub struct Body<'a> {
    bytes: &'a [u8],
    offset: u64,
}

impl<'a> Body<'a> {
    /// Walk `bytes`, a frame body that starts at `offset` in its segment.
    #[must_use]
    pub fn new(bytes: &'a [u8], offset: u64) -> Self {
        Self { bytes, offset }
    }

    /// The next change, or `None` at the end.
    /// # Errors
    /// Rejects records that fail [`Change::size`] validation.
    pub fn advance(&mut self) -> io::Result<Option<(Change<'a>, u64)>> {
        if self.bytes.is_empty() {
            return Ok(None);
        }
        let (header, rest) = self.bytes.split_first_chunk::<RECORD>().ok_or(CORRUPT)?;
        let key_len = u16::from_le_bytes([header[0], header[1]]) as usize;
        let len = u16::from_le_bytes([header[2], header[3]]);
        let expiry = u64::from_le_bytes(header[4..].try_into().expect("fixed header"));
        let (key, rest) = rest.split_at_checked(key_len).ok_or(CORRUPT)?;
        let (data, tail) =
            rest.split_at_checked(if len == DELETE { 0 } else { len as usize }).ok_or(CORRUPT)?;
        let change = Change { key, value: (len != DELETE).then_some(data), expiry };
        let value = self.offset + (RECORD + key_len) as u64;
        self.offset += change.size().map_err(|_| CORRUPT)? as u64;
        self.bytes = tail;
        Ok(Some((change, value)))
    }
}

/// Walks the commit frames of one segment, yielding each change with the byte
/// offset of its value. A torn tail ends the walk with [`Records::end`] short
/// of the segment length; the caller decides whether that is legal.
pub struct Records<'a> {
    bytes: &'a [u8],
    body: Body<'a>,
    end: usize,
}

impl<'a> Records<'a> {
    /// Walk `bytes`, which starts at offset zero of a segment.
    #[must_use]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, body: Body::new(&[], 0), end: 0 }
    }

    /// The offset after the last whole frame reached so far.
    #[must_use]
    pub fn end(&self) -> usize {
        self.end
    }

    /// The next change, or `None` at the end or at a torn tail.
    /// # Errors
    /// Rejects damaged frames and records that fail [`Change::size`] validation.
    pub fn advance(&mut self) -> io::Result<Option<(Change<'a>, u64)>> {
        if let Some(record) = self.body.advance()? {
            return Ok(Some(record));
        }
        if self.end == self.bytes.len() {
            return Ok(None);
        }
        let Some(body) = Frame::split(Frame::MAGIC, &self.bytes[self.end..])? else {
            return Ok(None);
        };
        self.body = Body::new(body, (self.end + Frame::HEADER) as u64);
        self.end += Frame::HEADER + body.len();
        self.body.advance()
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
