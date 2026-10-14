use std::path::Path;

/// Return a kernel process listing containing arguments and environment values.
///
/// Keeping this in-process avoids launching a process just to identify another child.
#[cfg(target_os = "linux")]
pub fn process_listing(_runs_root: &Path) -> Option<String> {
    let mut listing = String::new();
    for entry in std::fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        let (Ok(cmdline), Ok(environ)) = (
            std::fs::read(entry.path().join("cmdline")),
            std::fs::read(entry.path().join("environ")),
        ) else {
            listing.push_str(&format!("{pid} \n"));
            continue;
        };
        let words = |raw: &[u8]| {
            raw.split(|b| *b == 0)
                .filter(|word| !word.is_empty())
                .map(listing_field)
                .collect::<Vec<_>>()
        };
        let mut fields = words(&cmdline);
        if fields.is_empty() {
            listing.push_str(&format!("{pid} \n"));
            continue;
        }
        fields.extend(words(&environ));
        listing.push_str(&format!("{pid} {}\n", fields.join(" ")));
    }
    Some(listing)
}

/// Query macOS's process table and argument buffers without spawning `ps`.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub fn process_listing(_runs_root: &Path) -> Option<String> {
    let mut arg_max: libc::c_int = 0;
    let mut size = std::mem::size_of_val(&arg_max);
    let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
    // SAFETY: the MIB and output pointers reference live, correctly sized storage;
    // a null new-value pointer makes this a read-only kernel query.
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as _,
            (&mut arg_max as *mut libc::c_int).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    } != 0
        || size != std::mem::size_of_val(&arg_max)
        || arg_max <= 0
    {
        return None;
    }

    // SAFETY: a null buffer with zero size asks libproc for the current pid count.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count <= 0 {
        return None;
    }
    let mut pids = vec![0 as libc::pid_t; count as usize + 256];
    loop {
        let bytes = pids
            .len()
            .checked_mul(std::mem::size_of::<libc::pid_t>())?
            .try_into()
            .ok()?;
        // SAFETY: the initialized pid buffer is writable for exactly `bytes` bytes.
        let count = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
        if count <= 0 {
            return None;
        }
        if (count as usize) < pids.len() {
            pids.truncate(count as usize);
            break;
        }
        pids.resize(pids.len() * 2, 0);
    }

    let mut listing = String::new();
    let mut buffer = vec![0_u8; arg_max as usize];
    for pid in pids.into_iter().filter(|pid| *pid > 0) {
        let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
        let mut size = buffer.len();
        // SAFETY: sysctl receives a live MIB and a writable buffer of `size` bytes.
        // It reports the initialized output length through `size`; no pointers escape.
        if unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as _,
                buffer.as_mut_ptr().cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        } != 0
        {
            listing.push_str(&format!("{pid} \n"));
            continue;
        }
        let Some(command) = buffer.get(..size).and_then(parse_procargs) else {
            listing.push_str(&format!("{pid} \n"));
            continue;
        };
        listing.push_str(&format!("{pid} {command}\n"));
    }
    Some(listing)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn listing_field(raw: &[u8]) -> String {
    String::from_utf8_lossy(raw)
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// Decode KERN_PROCARGS2 without treating the exec path or its padding as argv.
#[cfg(target_os = "macos")]
pub(crate) fn parse_procargs(buffer: &[u8]) -> Option<String> {
    fn word<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
        let end = rest.iter().position(|byte| *byte == 0)?;
        let value = &rest[..end];
        *rest = &rest[end + 1..];
        Some(value)
    }

    let argc = i32::from_ne_bytes(buffer.get(..4)?.try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let mut rest = &buffer[4..];
    word(&mut rest)?; // The executable path precedes the NUL-padded argv block.
    let start = rest.iter().position(|byte| *byte != 0)?;
    rest = &rest[start..];
    let mut fields = Vec::new();
    for _ in 0..argc {
        let argument = word(&mut rest)?;
        if !argument.is_empty() {
            fields.push(listing_field(argument));
        }
    }
    // Environment strings follow exactly argc arguments; an empty string ends them.
    while !rest.is_empty() {
        let variable = word(&mut rest)?;
        if variable.is_empty() {
            break;
        }
        fields.push(listing_field(variable));
    }
    Some(fields.join(" "))
}
