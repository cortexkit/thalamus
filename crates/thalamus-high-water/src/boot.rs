//! This boot's identity: tells a process crash (the drive kept every commit) apart from
//! a machine crash or power loss (commits since the last drive flush may be gone).

/// An identifier that stays the same for the whole time the machine is up and changes
/// on every boot, or `None` when the system offers none. A caller that gets `None`
/// cannot tell a process crash from a machine crash, so the open check treats every
/// unclean restart as a machine crash.
#[cfg(not(all(feature = "test-support", not(test))))]
pub fn boot_identity() -> Option<String> {
    platform()
}

/// Tests in other crates drop stores without a clean close and reopen them, expecting a
/// process crash. Reading the host would make them fail on machines with no boot
/// identity, so the `test-support` feature, enabled only from dev-dependencies, gives
/// every caller in the process one fixed identity. This crate's own unit tests (`test`)
/// still read the platform so they check the real implementation.
#[cfg(all(feature = "test-support", not(test)))]
pub fn boot_identity() -> Option<String> {
    Some(format!("{TEST_BOOT_IDENTITY_OVERRIDE}{TEST_BOOT_IDENTITY}"))
}

#[cfg(all(feature = "test-support", not(test)))]
const TEST_BOOT_IDENTITY: &str = "thalamus-high-water-test-boot-identity-v1";
#[cfg(all(feature = "test-support", not(test)))]
const TEST_BOOT_IDENTITY_OVERRIDE: &str = "test-boot-identity-override:";

#[cfg(target_os = "macos")]
#[cfg_attr(all(feature = "test-support", not(test)), allow(dead_code))]
fn platform() -> Option<String> {
    // The boot session UUID is new on every boot. Older systems without it still have
    // the boot time, which also changes on every boot.
    if let Some(uuid) = sysctl(c"kern.bootsessionuuid") {
        let uuid = String::from_utf8_lossy(&uuid)
            .trim_end_matches('\0')
            .trim()
            .to_string();
        if !uuid.is_empty() {
            return Some(format!("bootsessionuuid:{uuid}"));
        }
    }
    let time = sysctl(c"kern.boottime")?;
    let size = std::mem::size_of::<libc::timeval>();
    if time.len() < size {
        return None;
    }
    // SAFETY: the buffer holds at least one `timeval`, which the kernel wrote; the read
    // is unaligned because a Vec<u8> has byte alignment.
    let value: libc::timeval = unsafe { std::ptr::read_unaligned(time.as_ptr().cast()) };
    Some(format!("boottime:{}.{}", value.tv_sec, value.tv_usec))
}

#[cfg(target_os = "macos")]
fn sysctl(name: &std::ffi::CStr) -> Option<Vec<u8>> {
    let mut size: libc::size_t = 0;
    // SAFETY: a null output buffer asks only for the value's size, written to `size`.
    let status = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 || size == 0 {
        return None;
    }
    let mut buffer = vec![0u8; size];
    // SAFETY: `buffer` is writable for `size` bytes, and the kernel writes at most that
    // many and reports how many it wrote.
    let status = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            buffer.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 {
        return None;
    }
    buffer.truncate(size);
    Some(buffer)
}

#[cfg(target_os = "linux")]
#[cfg_attr(all(feature = "test-support", not(test)), allow(dead_code))]
fn platform() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| format!("boot_id:{id}"))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
#[cfg_attr(all(feature = "test-support", not(test)), allow(dead_code))]
fn platform() -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    #[test]
    fn this_machine_reports_a_stable_boot_identity() {
        let first = super::boot_identity();
        assert_eq!(super::boot_identity(), first);

        #[cfg(target_os = "macos")]
        assert!(first
            .as_deref()
            .is_some_and(|identity| !identity.is_empty()));

        #[cfg(target_os = "linux")]
        match std::fs::read_to_string("/proc/sys/kernel/random/boot_id") {
            Ok(contents) => {
                // Same `boot_id:` prefix the stores' sidecars have always recorded, so a
                // deploy never reads an existing sidecar as written on another boot.
                let id = contents.trim();
                let expected = (!id.is_empty()).then(|| format!("boot_id:{id}"));
                assert_eq!(first, expected);
            }
            Err(_) => assert_eq!(first, None),
        }
    }
}
