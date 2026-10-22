//! Bounded-memory byte sources shared by session-door adapters and producers.
use sha2::{Digest, Sha256};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Mutex;

/// An immutable cut with a producer-computed SHA-256 (lowercase hex).
///
/// The producer must keep the bytes, length and digest consistent for the entire
/// transfer. `read_at` may return short reads, but must make progress before EOF
/// at or above the last confirmed durable offset. A suffix source may refuse
/// older reads after the adapter acknowledges that prefix via `confirmed`.
/// Normal resumes use the recorded durable prefix. If the door reports a later
/// durable offset, an immutable admission journal must reach that offset, and
/// the adapter must verify the remote prefix before confirming it.
pub trait CutSource {
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn digest(&self) -> &str;
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    /// The adapter has confirmed this logical prefix durably exists in the door.
    /// The door may not have uploaded it to the cloud yet, so a suffix-backed
    /// producer may persist that checkpoint but must keep the bytes until
    /// `cloud_confirmed` reaches them.
    fn confirmed(&self, _offset: u64) -> io::Result<()> {
        Ok(())
    }
    /// The door reports that its cloud copy holds this logical prefix.
    /// Suffix-backed producers may now discard local bytes below it, and never
    /// beyond it. A producer that has confirmed a shorter durable prefix
    /// discards only up to that prefix.
    fn cloud_confirmed(&self, _offset: u64) -> io::Result<()> {
        Ok(())
    }
    /// The remote prefix this producer has already verified and recorded.
    fn durable_prefix(&self) -> io::Result<Option<super::CutRange>> {
        Ok(None)
    }
    /// An admission is a request to append a fixed byte range to Engram.
    /// Returns the highest exclusive end offset durably saved in this source's
    /// local request journal before sending. It counts from the start of the full
    /// stream, not the local suffix; it does not mean Engram confirmed the bytes.
    fn inflight_end(&self) -> io::Result<Option<u64>> {
        Ok(None)
    }
    fn admitting(&self, _from: u64, _end: u64) -> io::Result<()> {
        Ok(())
    }
    /// Compute an intermediate prefix digest without reconstructing discarded bytes.
    fn digest_at(&self, end: u64) -> io::Result<String> {
        if end == self.len() {
            Ok(self.digest().into())
        } else {
            Err(io::Error::other("intermediate prefix digest unavailable"))
        }
    }
}

/// A borrowed in-memory cut; the digest is already computed by the producer.
pub struct MemorySource<'a> {
    bytes: &'a [u8],
    digest: &'a str,
}
impl<'a> MemorySource<'a> {
    pub fn new(bytes: &'a [u8], digest: &'a str) -> Self {
        Self { bytes, digest }
    }
}
impl CutSource for MemorySource<'_> {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
    fn digest(&self) -> &str {
        self.digest
    }
    fn read_at(&self, offset: u64, mut buf: &mut [u8]) -> io::Result<usize> {
        let start = usize::try_from(offset)
            .ok()
            .filter(|start| *start <= self.bytes.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset outside cut"))?;
        buf.write(&self.bytes[start..])
    }
}

/// A seekable file cut. The caller supplies its sealed length and digest and
/// must not modify the file until the transfer completes. No file-sized buffer
/// or second checksum pass is needed to construct this source.
pub struct FileSource {
    file: Mutex<std::fs::File>,
    len: u64,
    digest: String,
}
impl FileSource {
    pub fn new(file: std::fs::File, len: u64, digest: String) -> io::Result<Self> {
        if file.metadata()?.len() < len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short cut file",
            ));
        }
        Ok(Self {
            file: Mutex::new(file),
            len,
            digest,
        })
    }
}
impl CutSource for FileSource {
    fn len(&self) -> u64 {
        self.len
    }
    fn digest(&self) -> &str {
        &self.digest
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self
            .len
            .checked_sub(offset)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset outside cut"))?;
        let count = remaining.min(buf.len() as u64) as usize;
        let mut file = self
            .file
            .lock()
            .map_err(|_| io::Error::other("cut file lock poisoned"))?;
        file.seek(SeekFrom::Start(offset))?;
        file.read(&mut buf[..count])
    }
}

/// A sink that hashes only successfully written bytes, without retaining them.
/// Finalization returns the sink and the lowercase SHA-256 of its byte stream.
pub struct DigestWriter<W> {
    inner: W,
    hash: Sha256,
}
impl<W> DigestWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            hash: Sha256::new(),
        }
    }
    pub fn finish(self) -> (W, String) {
        (self.inner, format!("{:x}", self.hash.finalize()))
    }
}
impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(buf)?;
        self.hash.update(&buf[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_data::digest;

    #[test]
    fn memory_and_file_sources_read_only_the_sealed_range() {
        let hash = digest(b"abc");
        let memory = MemorySource::new(b"abc", &hash);
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"abc later tail").unwrap();
        let disk = FileSource::new(file, 3, hash.clone()).unwrap();
        for source in [&memory as &dyn CutSource, &disk] {
            let mut buf = [0; 8];
            assert_eq!(source.len(), 3);
            assert_eq!(source.digest(), hash);
            assert_eq!(source.read_at(1, &mut buf).unwrap(), 2);
            assert_eq!(&buf[..2], b"bc");
            assert_eq!(source.read_at(3, &mut buf).unwrap(), 0);
            assert_eq!(
                source.read_at(4, &mut buf).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    #[test]
    fn digest_writer_hashes_only_successfully_written_bytes() {
        struct ShortSink(Vec<u8>);
        impl Write for ShortSink {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                let count = buf.len().min(2);
                self.0.extend_from_slice(&buf[..count]);
                Ok(count)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut writer = DigestWriter::new(ShortSink(Vec::new()));
        writer.write_all(b"abcde").unwrap();
        let (sink, hash) = writer.finish();
        assert_eq!(sink.0, b"abcde");
        assert_eq!(hash, digest(b"abcde"));
    }
}
