use std::io::{self, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};

/// Have a child write the executable so the test process never opens it for writing.
/// A concurrent fork could otherwise inherit the writer until exec and cause ETXTBSY,
/// even after the test closes its own descriptor; waiting for the writer child avoids that race.
pub fn write_executable(path: &Path, mut contents: impl Read) -> io::Result<()> {
    let result = (|| {
        let mut child = Command::new("/bin/sh")
            .args(["-c", include_str!("executable.sh"), "fixture-writer"])
            .arg(path)
            .stdin(Stdio::piped())
            .spawn()?;
        let mut stdin = child.stdin.take().expect("piped fixture stdin");
        let copied = io::copy(&mut contents, &mut stdin).and_then(|_| stdin.flush());
        drop(stdin);
        let status = child.wait()?;
        copied?;
        if !status.success() {
            return Err(io::Error::other(format!("writer exited with {status}")));
        }
        Ok(())
    })();
    result.map_err(|error: io::Error| {
        io::Error::new(
            error.kind(),
            format!("write executable {}: {error}", path.display()),
        )
    })
}
