use std::{
    io::{self, Read, Seek, SeekFrom},
    path::Path,
};

use thalamus_harness_support::private_fs;

use super::{ArtifactId, ErrorCode, Harness, InstallError, Result};

/// A platform key in the signed version list. Native staging chooses this from the build
/// target, never from a caller's input or an artifact's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactPlatform {
    LinuxX64,
    LinuxArm64,
    DarwinArm64,
    Win32X64,
    Win32Arm64,
}

impl ArtifactPlatform {
    pub fn native() -> Option<Self> {
        match (std::env::consts::OS, std::env::consts::ARCH) {
            ("linux", "x86_64") => Some(Self::LinuxX64),
            ("linux", "aarch64") => Some(Self::LinuxArm64),
            ("macos", "aarch64") => Some(Self::DarwinArm64),
            ("windows", "x86_64") => Some(Self::Win32X64),
            ("windows", "aarch64") => Some(Self::Win32Arm64),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::LinuxX64 => "linux-x64",
            Self::LinuxArm64 => "linux-arm64",
            Self::DarwinArm64 => "darwin-arm64",
            Self::Win32X64 => "win32-x64",
            Self::Win32Arm64 => "win32-arm64",
        }
    }

    pub(super) fn check_artifact(self, harness: Harness, artifact: &ArtifactId) -> Result<()> {
        let expected = match (harness, self) {
            (Harness::ClaudeCode, Self::Win32X64 | Self::Win32Arm64) => {
                ("tgz", "package/claude.exe")
            }
            (Harness::ClaudeCode, _) => ("tgz", "package/claude"),
            (Harness::Antigravity, Self::Win32X64) => ("file", "cli_windows_x64.exe"),
            (Harness::Antigravity, Self::Win32Arm64) => ("file", "cli_windows_arm64.exe"),
            (Harness::Antigravity, _) => ("tar.gz", "antigravity"),
        };
        if (artifact.kind.as_str(), artifact.entry.as_str()) != expected {
            return Err(InstallError::new(
                ErrorCode::InstallFailed,
                format!(
                    "artifact kind or entry is not supported on {}",
                    self.as_str()
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn check_entry(self, path: &Path) -> Result<()> {
        let check = || -> io::Result<bool> {
            let mut file = private_fs::open_regular(path)?;
            let mut header = [0; 64];
            file.read_exact(&mut header)?;
            Ok(match self {
                Self::LinuxX64 | Self::LinuxArm64 => {
                    // 64-bit little-endian ELF, including position-independent executables.
                    let machine = if self == Self::LinuxX64 { 62 } else { 183 };
                    header[..7] == *b"\x7fELF\x02\x01\x01"
                        && matches!(u16_at(&header, 16), 2 | 3)
                        && u16_at(&header, 18) == machine
                        && u32_at(&header, 20) == 1
                        && u16_at(&header, 52) == 64
                }
                Self::DarwinArm64 => {
                    u32_at(&header, 0) == 0xfeed_facf
                        && u32_at(&header, 4) == 0x0100_000c
                        && u32_at(&header, 12) == 2
                }
                Self::Win32X64 | Self::Win32Arm64 => {
                    let offset = u32_at(&header, 60).into();
                    if &header[..2] != b"MZ" || offset < 64 {
                        return Ok(false);
                    }
                    file.seek(SeekFrom::Start(offset))?;
                    let mut pe = [0; 26];
                    file.read_exact(&mut pe)?;
                    let machine = if self == Self::Win32X64 {
                        0x8664
                    } else {
                        0xaa64
                    };
                    let characteristics = u16_at(&pe, 22);
                    &pe[..4] == b"PE\0\0"
                        && u16_at(&pe, 4) == machine
                        && u16_at(&pe, 20) >= 2
                        && u16_at(&pe, 24) == 0x20b
                        && characteristics & 0x2002 == 2 // Executable image, not a DLL.
                }
            })
        };
        match check() {
            Ok(true) => Ok(()),
            Ok(false) => Err(self.wrong_header(path)),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                Err(self.wrong_header(path))
            }
            Err(error) => Err(InstallError::io(ErrorCode::InstallFailed, path, error)),
        }
    }

    fn wrong_header(self, path: &Path) -> InstallError {
        InstallError::at(
            ErrorCode::InstallFailed,
            path,
            format!("executable header does not match {}", self.as_str()),
        )
    }
}

fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..][..2].try_into().unwrap())
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..][..4].try_into().unwrap())
}
