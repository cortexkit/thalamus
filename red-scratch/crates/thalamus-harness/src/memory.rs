//! How much memory the computer has, for limits that follow it.
use std::sync::OnceLock;

/// The installed memory in bytes; `None` when the system doesn't say.
pub fn installed() -> Option<u64> {
    static INSTALLED: OnceLock<Option<u64>> = OnceLock::new();
    *INSTALLED.get_or_init(read)
}

/// `limit`, but no more than a twentieth of the installed memory.
pub fn at_most_a_twentieth(limit: usize) -> usize {
    capped(limit, installed())
}

fn capped(limit: usize, installed: Option<u64>) -> usize {
    installed
        .and_then(|bytes| usize::try_from(bytes / 20).ok())
        .map_or(limit, |share| limit.min(share))
}

#[cfg(unix)]
fn read() -> Option<u64> {
    // SAFETY: both calls only read a number of the system.
    let (pages, size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(size).ok()?)
        .filter(|bytes| *bytes > 0)
}

#[cfg(windows)]
fn read() -> Option<u64> {
    #[repr(C)]
    struct MemoryStatus {
        length: u32,
        load: u32,
        total: u64,
        /// The page file's and the address space's sizes, which nothing here reads.
        rest: [u64; 6],
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatus) -> i32;
    }
    let mut status = MemoryStatus {
        length: std::mem::size_of::<MemoryStatus>() as u32,
        load: 0,
        total: 0,
        rest: [0; 6],
    };
    // SAFETY: `status` is a writable structure of the length it states.
    let read = unsafe { GlobalMemoryStatusEx(&mut status) } != 0;
    (read && status.total > 0).then_some(status.total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_is_at_most_a_twentieth_of_the_installed_memory() {
        const GIB: usize = 1 << 30;
        assert_eq!(capped(GIB, Some(4 << 30)), 4 * GIB / 20);
        assert_eq!(capped(GIB, Some(64 << 30)), GIB);
        assert_eq!(capped(GIB, None), GIB);
        let installed = installed().expect("the system says how much memory it has");
        assert!(installed > 256 << 20 && installed < 1 << 50, "{installed}");
    }
}
