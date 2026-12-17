//! A real SSE body whose text is sent before the terminal marker. Holding the
//! terminal marker keeps the native reply unstored across a module-only restart.
use super::{model_holds::Ticket, Shared};
use std::{
    io::{self, Cursor, Read},
    time::{Duration, Instant},
};

pub(super) struct HeldStream {
    prefix: Cursor<Vec<u8>>,
    tail: Cursor<Vec<u8>>,
    shared: Shared,
    model: String,
    ticket: Ticket,
    started: bool,
    released: bool,
    report_prefix: bool,
}
impl HeldStream {
    pub(super) fn new(
        mut payload: String,
        shared: Shared,
        model: String,
        ticket: Ticket,
        prefix_end: Option<usize>,
    ) -> Self {
        let end = prefix_end
            .map(|end| {
                // Pad with an SSE comment so tiny_http flushes the short prefix before
                // reading the held suffix. The model client ignores the padding.
                let comment = ":

"
                .repeat(8192);
                payload.insert_str(end, &comment);
                end + comment.len()
            })
            .unwrap_or_else(|| {
                payload
                    .rfind(
                        "event: message_delta
",
                    )
                    .unwrap_or_else(|| {
                        payload
                            .rmatch_indices("data: ")
                            .nth(1)
                            .expect("scripted OpenAI terminal chunk")
                            .0
                    })
            });
        let mut prefix = payload.as_bytes()[..end].to_vec();
        // Make the partial body larger than the HTTP writer's buffer, so its real
        // text delta is flushed before the next read waits for release.
        prefix.extend_from_slice(format!(": {}\n\n", " ".repeat(16 * 1024)).as_bytes());
        Self {
            prefix: Cursor::new(prefix),
            tail: Cursor::new(payload.into_bytes()[end..].to_vec()),
            shared,
            model,
            ticket,
            started: false,
            released: false,
            report_prefix: prefix_end.is_some(),
        }
    }
}
impl Read for HeldStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if !self.started {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut state = self.shared.0.lock().unwrap();
            while state.midstream_prefix_holds.contains(&self.model) {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the midstream prefix release was lost",
                    ));
                }
                state = self
                    .shared
                    .1
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
            self.started = true;
        }
        let read = self.prefix.read(buffer)?;
        if read != 0 {
            return Ok(read);
        }
        if !self.released {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut state = self.shared.0.lock().unwrap();
            if self.report_prefix && state.model_holds.is_held(&self.model, self.ticket) {
                state.held_prefixes.insert(self.model.clone());
                self.shared.1.notify_all();
            }
            while state.model_holds.is_held(&self.model, self.ticket) {
                if Instant::now() >= deadline {
                    state.model_holds.expire(&self.model, self.ticket);
                    self.shared.1.notify_all();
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
            self.released = true;
        }
        self.tail.read(buffer)
    }
}
