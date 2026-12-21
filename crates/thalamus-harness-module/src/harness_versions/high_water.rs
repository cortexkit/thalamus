use std::{
    io::{self, Read, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::private_fs;

use super::{document::MAX_SAFE_INTEGER, envelope::decode_hex};

pub(super) const HIGH_WATER_FILE: &str = "harness-versions.high-water.json";
pub(super) const CACHE_FILE: &str = "harness-versions.cache.json";
const MAX_RECORD_BYTES: usize = 512;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Watermark {
    pub seq: u64,
    pub digest: [u8; 32],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    seq: u64,
    sha256: String,
}

impl Watermark {
    pub fn read(data_dir: &Path) -> io::Result<Option<Self>> {
        let Some(bytes) = read_file(data_dir, HIGH_WATER_FILE, MAX_RECORD_BYTES)? else {
            return Ok(None);
        };
        if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
            return Err(io::Error::other("high-water record is not a JSON object"));
        }
        let record: Record = serde_json::from_slice(&bytes)?;
        if !(1..=MAX_SAFE_INTEGER).contains(&record.seq) {
            return Err(io::Error::other(
                "high-water sequence is not a positive safe integer",
            ));
        }
        let digest = decode_hex(&record.sha256)
            .ok_or_else(|| io::Error::other("high-water SHA-256 is not 64 hex digits"))?;
        Ok(Some(Self {
            seq: record.seq,
            digest,
        }))
    }

    pub fn write(self, data_dir: &Path) -> io::Result<()> {
        let record = Record {
            seq: self.seq,
            sha256: self
                .digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        };
        replace_file(data_dir, HIGH_WATER_FILE, &serde_json::to_vec(&record)?)
    }

    pub fn allows(self, candidate: Self) -> Result<(), String> {
        if candidate.seq < self.seq {
            return Err(format!(
                "list seq {} is below high-water {}",
                candidate.seq, self.seq
            ));
        }
        if candidate.seq == self.seq && candidate.digest != self.digest {
            return Err(format!(
                "list seq {} conflicts with the high-water digest",
                self.seq
            ));
        }
        Ok(())
    }
}

pub(super) fn read_file(data_dir: &Path, name: &str, limit: usize) -> io::Result<Option<Vec<u8>>> {
    let path = data_dir.join(name);
    if !private_fs::regular_file_at(&path)? {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    private_fs::open_regular(&path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other(format!("{name} is too large")));
    }
    Ok(Some(bytes))
}

pub(super) fn replace_file(data_dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let path = data_dir.join(name);
    private_fs::regular_file_at(&path)?;
    let mut temp = private_fs::temp_file_in(data_dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(&path).map_err(|why| why.error)?;
    #[cfg(unix)]
    std::fs::File::open(data_dir)?.sync_all()?;
    Ok(())
}
