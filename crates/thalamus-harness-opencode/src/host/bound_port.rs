//! OpenCode 1.18.35's serve command prints this exact line after binding, even
//! when `--port 0` makes it choose a port. Stderr is never used for discovery.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::oneshot;

const PREFIX: &[u8] = b"opencode server listening on http://127.0.0.1:";

pub(super) fn parse(line: &[u8]) -> Option<u16> {
    let digits = line.strip_prefix(PREFIX)?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let port: u16 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    (port != 0 && port != 9999).then_some(port)
}

pub(super) fn forward(
    mut input: UnixStream,
    mut log: UnixStream,
    send: oneshot::Sender<u16>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let mut send = Some(send);
    let mut line = Vec::new();
    let mut overlong = false;
    let mut buffer = [0; 8192];
    let mut pending_log = Vec::new();
    while !stop.load(Ordering::Acquire) {
        let n = match input.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue
            }
            Err(e) => return Err(e),
        };
        if send.is_some() {
            for byte in &buffer[..n] {
                if *byte == b'\n' {
                    if !overlong {
                        if let Some(port) = parse(&line) {
                            if let Some(send) = send.take() {
                                let _ = send.send(port);
                            }
                        }
                    }
                    line.clear();
                    overlong = false;
                } else if line.len() < 128 && !overlong {
                    line.push(*byte);
                } else {
                    overlong = true;
                    line.clear();
                }
            }
        }
        // Forward short stdout lines together. Otherwise the extra reader could
        // put a stderr line between two pieces of a stdout credential, preventing
        // the existing redactor from recognising that credential. Long output is
        // still streamed in bounded chunks rather than buffered until newline.
        for byte in &buffer[..n] {
            pending_log.push(*byte);
            if *byte == b'\n' || pending_log.len() == 8192 {
                log.write_all(&pending_log)?;
                pending_log.clear();
            }
        }
    }
    log.write_all(&pending_log)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_the_pinned_serve_line_with_a_usable_loopback_port() {
        assert_eq!(
            parse(b"opencode server listening on http://127.0.0.1:4096"),
            Some(4096)
        );
        for line in [
            "opencode server listening on http://127.0.0.1:0",
            "opencode server listening on http://127.0.0.1:9999",
            "opencode server listening on http://127.0.0.1:65536",
            "opencode server listening on http://127.0.0.1:1234/",
            "opencode server listening on http://127.0.0.1:+1234",
            "opencode server listening on http://localhost:1234",
            "opencode server listening on http://0.0.0.0:1234",
            "opencode server listening on http://127.0.0.1:1234\r",
            "log: opencode server listening on http://127.0.0.1:1234",
        ] {
            assert_eq!(parse(line.as_bytes()), None, "{line}");
        }
    }

    #[test]
    fn fragmented_stdout_after_an_overlong_line_still_discovers_the_port() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let (mut logged, log) = UnixStream::pair().unwrap();
        let (send, receive) = oneshot::channel();
        let reader = std::thread::spawn(move || {
            forward(input, log, send, Arc::new(AtomicBool::new(false))).unwrap()
        });
        output.write_all(&[b'N'; 256]).unwrap();
        output.write_all(b"\n").unwrap();
        for byte in b"opencode server listening on http://127.0.0.1:32123\n" {
            output.write_all(&[*byte]).unwrap();
        }
        drop(output);
        assert_eq!(receive.blocking_recv().unwrap(), 32123);
        let mut bytes = Vec::new();
        logged.read_to_end(&mut bytes).unwrap();
        reader.join().unwrap();
        assert!(bytes.ends_with(b"http://127.0.0.1:32123\n"));
    }
}
