//! Reads a text value of the Windows registry.
use std::io;
use windows_sys::Win32::Foundation::{ERROR_FILE_NOT_FOUND, ERROR_MORE_DATA, ERROR_SUCCESS};
use windows_sys::Win32::System::Registry::{
    RegGetValueW, HKEY_CURRENT_USER, HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ,
};

#[derive(Clone, Copy, Debug)]
pub enum Hive {
    /// `HKEY_LOCAL_MACHINE`
    Computer,
    /// `HKEY_CURRENT_USER`
    User,
}

impl Hive {
    pub fn name(self) -> &'static str {
        match self {
            Self::Computer => "HKLM",
            Self::User => "HKCU",
        }
    }
}

/// The text of `value` in `key`, with its variables filled in, or `None` where there is no such
/// key or value. A value of another kind is an error.
pub fn text(hive: Hive, key: &str, value: &str) -> io::Result<Option<String>> {
    let root = match hive {
        Hive::Computer => HKEY_LOCAL_MACHINE,
        Hive::User => HKEY_CURRENT_USER,
    };
    let wide = |text: &str| text.encode_utf16().chain([0]).collect::<Vec<u16>>();
    let (key, value) = (wide(key), wide(value));
    let mut text = vec![0u16; 1024];
    loop {
        let mut bytes = u32::try_from(text.len() * 2).map_err(io::Error::other)?;
        // SAFETY: both names end with a zero, `bytes` is the size of `text` in bytes, and the
        // kind of the value isn't asked for.
        let status = unsafe {
            RegGetValueW(
                root,
                key.as_ptr(),
                value.as_ptr(),
                RRF_RT_REG_SZ,
                std::ptr::null_mut(),
                text.as_mut_ptr().cast(),
                &mut bytes,
            )
        };
        match status {
            ERROR_SUCCESS => {
                text.truncate(bytes as usize / 2);
                while text.last() == Some(&0) {
                    text.pop();
                }
                return Ok(Some(String::from_utf16_lossy(&text)));
            }
            // The size that comes back can be too small for a text whose variables grow.
            ERROR_MORE_DATA => text.resize((bytes as usize / 2 + 1).max(text.len() * 2), 0),
            ERROR_FILE_NOT_FOUND => return Ok(None),
            status => return Err(io::Error::from_raw_os_error(status as i32)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_of_any_length_is_read_and_a_missing_one_is_none() {
        let key = format!(r"Software\CortexKit-test-{}", std::process::id());
        let named = format!(r"HKCU\{key}");
        let reg = |arguments: &[&str]| {
            let done = std::process::Command::new("reg.exe")
                .args(arguments)
                .output()
                .unwrap();
            assert!(done.status.success(), "{done:?}");
        };
        assert_eq!(text(Hive::User, &key, "Settings").unwrap(), None);
        let long = "x".repeat(5_000);
        reg(&["add", &named, "/v", "Settings", "/d", &long, "/f"]);
        reg(&[
            "add",
            &named,
            "/v",
            "Number",
            "/t",
            "REG_DWORD",
            "/d",
            "1",
            "/f",
        ]);
        let read = text(Hive::User, &key, "Settings");
        let other = text(Hive::User, &key, "Other");
        let number = text(Hive::User, &key, "Number");
        reg(&["delete", &named, "/f"]);
        assert_eq!(read.unwrap().as_deref(), Some(long.as_str()));
        assert_eq!(other.unwrap(), None);
        assert!(number.is_err());
    }
}
