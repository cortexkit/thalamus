use std::{
    cell::Cell,
    io::{self, BufRead, Read},
};

pub(crate) const ITEM_BYTES: usize = 256 * 1024 * 1024;

pub(crate) fn too_large() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "a cut item exceeds 256 MiB")
}

/// A JSONL line can span multiple reads. Check each segment
/// before appending it so even a torn final line cannot exceed the budget.
pub(crate) fn line(input: &mut impl BufRead, out: &mut Vec<u8>) -> io::Result<usize> {
    line_with_limit(input, out, ITEM_BYTES)
}

pub(crate) fn line_with_limit(
    input: &mut impl BufRead,
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<usize> {
    out.clear();
    loop {
        let chunk = input.fill_buf()?;
        if chunk.is_empty() {
            return Ok(out.len());
        }
        let newline = chunk.iter().position(|&b| b == b'\n');
        let len = newline.unwrap_or(chunk.len());
        if out.len() + len > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("a journal line exceeds {limit} bytes"),
            ));
        }
        let consumed = len + usize::from(newline.is_some());
        let needed = out.len() + consumed;
        if needed > out.capacity() {
            let capacity = needed.max((out.capacity() * 2).min(limit + 1));
            out.reserve_exact(capacity - out.len());
        }
        out.extend_from_slice(&chunk[..consumed]);
        input.consume(consumed);
        if newline.is_some() {
            return Ok(out.len());
        }
    }
}

/// Scope serde's streaming reader to one member or record at a time, before
/// serde can collect strings or raw values of unbounded length.
pub(crate) struct Budget {
    limit: usize,
    left: Cell<usize>,
}

impl Budget {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            left: Cell::new(limit),
        }
    }

    pub(crate) fn reset(&self) {
        self.left.set(self.limit);
    }

    pub(crate) fn read<'a>(&'a self, input: impl Read + 'a) -> impl Read + 'a {
        struct Limited<'a, R>(&'a Cell<usize>, R);
        impl<R: Read> Read for Limited<'_, R> {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                let left = self.0.get();
                if left == 0 && !out.is_empty() {
                    return Err(too_large());
                }
                let len = out.len().min(left);
                let read = self.1.read(&mut out[..len])?;
                self.0.set(left - read);
                Ok(read)
            }
        }
        Limited(&self.left, input)
    }
}
