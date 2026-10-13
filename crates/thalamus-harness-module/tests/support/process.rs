/// Child processes create directories after launch, so give only their process tree
/// a conventional umask rather than inheriting a group-writable runner's mask.
pub fn set_test_child_umask(command: &mut std::process::Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o022);
                Ok(())
            });
        }
    }
    #[cfg(not(unix))]
    let _ = command;
}
