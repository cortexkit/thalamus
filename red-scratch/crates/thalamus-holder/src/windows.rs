use std::io::{self, PipeReader, PipeWriter, Write};
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, OwnedHandle};
use std::process::Command;
use thalamus_harness::process_identity::{
    windows_inheritable, windows_launch_environment, WindowsHelperChild, WindowsLaunch,
    WindowsStdio,
};

pub(super) fn input_pipe() -> io::Result<(OwnedHandle, PipeWriter)> {
    let (reader, writer) = io::pipe()?;
    Ok((windows_inheritable(reader.as_handle())?, writer))
}

pub(super) fn output_pipe() -> io::Result<(PipeReader, OwnedHandle)> {
    let (reader, writer) = io::pipe()?;
    Ok((reader, windows_inheritable(writer.as_handle())?))
}

pub(super) fn token_pipe(token: &str) -> io::Result<OwnedHandle> {
    if token.is_empty() || token.len() > 512 {
        return Err(io::Error::other("the plugin token must be 1 to 512 bytes"));
    }
    let (reader, mut writer) = input_pipe()?;
    writer.write_all(token.as_bytes())?;
    Ok(reader)
}

pub(super) fn handle_argument(handle: &OwnedHandle) -> String {
    (handle.as_raw_handle() as usize).to_string()
}

pub(super) fn spawn_helper(
    command: &Command,
    stderr: &impl AsHandle,
    inherited: &[BorrowedHandle<'_>],
) -> io::Result<(WindowsHelperChild, (PipeWriter, PipeReader))> {
    let (stdin, input) = input_pipe()?;
    let (output, stdout) = output_pipe()?;
    let stderr = windows_inheritable(stderr.as_handle())?;
    let program = std::fs::canonicalize(command.get_program())?;
    let args: Vec<_> = command.get_args().map(ToOwned::to_owned).collect();
    let environment = windows_launch_environment(command, false)?;
    let child = WindowsHelperChild::spawn(WindowsLaunch {
        executable: &program,
        args: &args,
        environment: Some(&environment),
        working_dir: command.get_current_dir(),
        stdio: WindowsStdio {
            stdin: stdin.as_handle(),
            stdout: stdout.as_handle(),
            stderr: stderr.as_handle(),
        },
        inherited_handles: inherited,
    })?;
    Ok((child, (input, output)))
}
