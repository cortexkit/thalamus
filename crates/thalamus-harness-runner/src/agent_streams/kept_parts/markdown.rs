use super::{hex, DoorError};
use crate::private_fs;
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow, Limits};
use cortexkit_role_llm_runner::read::descriptors::Reference;
use jiff::{tz::TimeZone, Timestamp};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{self, Seek, Write};
use std::path::Path;
use tempfile::NamedTempFile;

/// A transcript stages the body first so the title can use the dates of the first
/// and last displayed messages without collecting them or projecting them twice.
pub struct Transcript {
    body: NamedTempFile,
    zone: TimeZone,
    first_date: Option<String>,
    last_date: Option<String>,
    neutral_heading: bool,
}

impl Transcript {
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn set_zone(&mut self, zone: TimeZone) {
        self.zone = zone;
    }

    pub(super) fn new(dir: &Path) -> io::Result<Self> {
        let zone = TimeZone::try_system().unwrap_or(TimeZone::UTC);
        Ok(Self {
            body: private_fs::temp_file_in(dir)?,
            zone,
            first_date: None,
            last_date: None,
            neutral_heading: false,
        })
    }

    /// Project the stored body with the same serializer profile as a display read.
    /// No tool arguments or results are needed in the transcript.
    pub fn project(profile: &str, body: &Value) -> Result<DisplayRow, DoorError> {
        crate::runner::block_order::project(profile, body, Some(&Limits::new(0, 0, 0)))
            .map_err(|_| DoorError::new("unavailable", "a stored message cannot be displayed"))
    }

    /// Append the visible content of one row. The label lookup refers to a call
    /// in this specific row, not to the tool's definition in the current plan.
    pub fn append<'a>(
        &mut self,
        row: &DisplayRow,
        at_ms: Option<i64>,
        tool_label: impl Fn(&str) -> Option<&'a str>,
    ) -> io::Result<()> {
        self.append_with_image_refs(row, at_ms, tool_label, 0)
    }

    /// External image references are markers only: the file never opens the pictures.
    pub fn append_with_image_refs<'a>(
        &mut self,
        row: &DisplayRow,
        at_ms: Option<i64>,
        tool_label: impl Fn(&str) -> Option<&'a str>,
        image_refs: usize,
    ) -> io::Result<()> {
        if image_refs == 0 && !row.parts.iter().any(prints) {
            return Ok(());
        }
        let sender = row
            .sender
            .as_deref()
            .map(one_line)
            .filter(|s| !s.is_empty());
        let heading = match (sender, row.role.as_str()) {
            (_, "assistant") => "Assistant".to_owned(),
            (Some(sender), _) => sender,
            (None, _) => {
                self.neutral_heading = true;
                "Message".to_owned()
            }
        };
        let time = at_ms
            .and_then(|ms| Timestamp::from_millisecond(ms).ok())
            .map(|stamp| stamp.to_zoned(self.zone.clone()));
        let date = time
            .as_ref()
            .map_or_else(|| "unknown date".to_owned(), |time| time.date().to_string());
        self.first_date.get_or_insert_with(|| date.clone());
        self.last_date = Some(date);

        match time {
            Some(time) => {
                let stamp = if self.zone == TimeZone::UTC {
                    format!("{} UTC", time.strftime("%Y-%m-%d %H:%M:%S"))
                } else {
                    time.strftime("%Y-%m-%d %H:%M:%S %:z").to_string()
                };
                writeln!(self.body, "## {heading} — {stamp}\n")?;
            }
            None => writeln!(self.body, "## {heading} — time unknown\n")?,
        }
        for part in row.parts.iter().filter(|part| prints(part)) {
            match part {
                DisplayPart::Text(item) => writeln!(self.body, "{}\n", item.text)?,
                DisplayPart::ToolCall(call) => {
                    let name = one_line(&call.name);
                    match tool_label(&call.tool_call_id)
                        .map(one_line)
                        .filter(|s| !s.is_empty() && *s != name)
                    {
                        Some(label) => writeln!(self.body, "Tool: {name} — {label}\n")?,
                        None => writeln!(self.body, "Tool: {name}\n")?,
                    }
                }
                DisplayPart::File(_) => writeln!(self.body, "[Picture]\n")?,
                _ => {}
            }
        }
        for _ in 0..image_refs {
            writeln!(self.body, "[Picture]\n")?;
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        dir: &Path,
        harness: &str,
        sealed: bool,
    ) -> io::Result<(NamedTempFile, u64, String)> {
        let mut file = private_fs::temp_file_in(dir)?;
        let mut out = HashWriter {
            file: &mut file,
            bytes: 0,
            sha: Sha256::new(),
        };
        write!(out, "# Earlier messages ({})", one_line(harness))?;
        if let (Some(first), Some(last)) = (self.first_date, self.last_date) {
            write!(out, ": {first} to {last}")?;
        }
        writeln!(out, "\n")?;
        if sealed {
            writeln!(out, "Sealed history before this part is not included.\n")?;
        }
        self.body.rewind()?;
        io::copy(&mut self.body, &mut out)?;
        if self.neutral_heading {
            writeln!(out, "Some headings may be less exact than in the chat.\n")?;
        }
        writeln!(out, "Messages are missing after this point.")?;
        let bytes = out.bytes;
        let digest = hex(&out.sha.finalize());
        file.as_file().sync_all()?;
        Ok((file, bytes, digest))
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn prints(part: &DisplayPart) -> bool {
    match part {
        DisplayPart::Text(item) => !item.text.is_empty(),
        DisplayPart::ToolCall(_) => true,
        DisplayPart::File(item) => {
            item.mime
                .as_deref()
                .is_some_and(|mime| mime.starts_with("image/"))
                || matches!(&item.media, Some(Reference::MediaRef { kind, mime, .. }) if kind == "image" || mime.starts_with("image/"))
        }
        _ => false,
    }
}

struct HashWriter<'a> {
    file: &'a mut NamedTempFile,
    bytes: u64,
    sha: Sha256,
}

impl Write for HashWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.file.write(data)?;
        self.sha.update(&data[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
