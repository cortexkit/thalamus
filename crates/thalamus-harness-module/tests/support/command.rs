/// The library forbids unsafe pre-exec hooks. A shell exec sets the umask only
/// for the child process tree without changing the parallel Rust test runner.
pub fn private_child(program: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new("/bin/sh");
    command.args(["-c", "umask 022; exec \"$@\"", "private-test-child"]);
    command.arg(program);
    command
}
