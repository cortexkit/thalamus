//! A real SSE body whose text is sent before the terminal marker. Holding the
//! terminal marker keeps the native reply unstored across a module-only restart.
use super::{ModelHold, Shared};
use std::{
    io::{self, Cursor, Read},
    time::{Duration, Instant},
};

pub(super) struct HeldStream {
    prefix: Cursor<Vec<u8>>,
    tail: Cursor<Vec<u8>>,
    shared: Shared,
    model: String,
    released: bool,
}
impl HeldStream {
    pub(super) fn new(payload: String, shared: Shared, model: String) -> Self {
        let end = payload
            .rmatch_indices("data: ")
            .nth(1)
            .expect("scripted OpenAI terminal chunk")
            .0;
        let mut prefix = payload.as_bytes()[..end].to_vec();
        // Make the partial body larger than the HTTP writer's buffer, so its real
        // text delta is flushed before the next read waits for release.
        prefix.extend_from_slice(format!(": {}\n\n", " ".repeat(16 * 1024)).as_bytes());
        Self {
            prefix: Cursor::new(prefix),
            tail: Cursor::new(payload.into_bytes()[end..].to_vec()),
            shared,
            model,
            released: false,
        }
    }
}
impl Read for HeldStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let read = self.prefix.read(buffer)?;
        if read != 0 {
            return Ok(read);
        }
        if !self.released {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut state = self.shared.0.lock().unwrap();
            while state.model_holds.get(&self.model) == Some(&ModelHold::Received) {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the midstream model release was lost",
                    ));
                }
                state = self
                    .shared
                    .1
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
            state.model_holds.remove(&self.model);
            self.released = true;
        }
        self.tail.read(buffer)
    }
}
