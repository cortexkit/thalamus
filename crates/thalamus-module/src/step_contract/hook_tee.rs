//! Record exact MC RPC params and answer bytes for private replay tests.
//! Production builds omit this module entirely.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

static TEE: OnceLock<Option<Mutex<Recorder>>> = OnceLock::new();

struct Recorder {
    file: File,
    sequence: u64,
    hook_sequence: u64,
}

impl Recorder {
    fn open(path: &Path) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        let mut sequence = 0;
        let mut hook_sequence = 0;
        for line in BufReader::new(&file).lines() {
            let row: serde_json::Value = serde_json::from_str(&line?)?;
            sequence = sequence.max(row["sequence"].as_u64().ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "hook tee sequence missing")
            })?);
            hook_sequence += u64::from(row["method"] == "transform.hook");
        }
        Ok(Self {
            file,
            sequence,
            hook_sequence,
        })
    }

    fn append(
        &mut self,
        request: &[u8],
        answer: Option<&[u8]>,
        request_id: Option<&str>,
        error_code: Option<&str>,
        faults: &str,
    ) -> std::io::Result<bool> {
        let envelope: serde_json::Value = serde_json::from_slice(request)?;
        let raw_params: std::collections::HashMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_slice(request)?;
        let params_bytes = raw_params
            .get("params")
            .map(|params| params.get().as_bytes());
        let is_hook = envelope["method"] == "transform.hook";
        self.hook_sequence += u64::from(is_hook);
        let lost = is_hook
            && answer.is_some()
            && faults
                .split(',')
                .any(|value| value.trim().parse::<u64>().ok() == Some(self.hook_sequence));
        // session.status uses a flat envelope; retain all its non-method fields.
        let params = envelope.get("params").cloned().unwrap_or_else(|| {
            let mut fields = envelope.as_object().cloned().unwrap_or_default();
            fields.remove("method");
            serde_json::Value::Object(fields)
        });
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("hook tee sequence exhausted"))?;
        let mut line = serde_json::to_vec(&serde_json::json!({
            "sequence": self.sequence,
            "method": envelope["method"],
            "params": params,
            "params_bytes": params_bytes,
            "answer_bytes": answer,
            "provider_session": params.get("session").or_else(|| params.get("session_id")),
            "lineage_id": params["lineage_id"],
            "request_id": request_id,
            // Retain the answer bytes to check reuse after simulating a crash before
            // answer persistence. The gateway must save only the later call's answer.
            "error_code": if lost { Some("replay_hook_crash") } else { error_code },
            "recorded_at_unix_ms": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
        }))?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        Ok(lost)
    }
}

pub(crate) fn init() {
    TEE.get_or_init(|| {
        std::env::var_os("THALAMUS_HOOK_TEE").and_then(|path| {
            match Recorder::open(Path::new(&path)) {
                Ok(recorder) => Some(Mutex::new(recorder)),
                Err(_) => {
                    eprintln!("replay hook tee: cannot open private recording");
                    None
                }
            }
        })
    });
}

pub(super) fn record(
    request: &[u8],
    answer: Option<&[u8]>,
    request_id: Option<&str>,
    error_code: Option<&str>,
) -> bool {
    if let Some(Some(tee)) = TEE.get() {
        if let Ok(mut recorder) = tee.lock() {
            match recorder.append(
                request,
                answer,
                request_id,
                error_code,
                &std::env::var("THALAMUS_REPLAY_HOOK_FAULT").unwrap_or_default(),
            ) {
                Ok(lost) => return lost,
                Err(_) => {
                    // A recording failure must not alter the provider exchange.
                    eprintln!("replay hook tee: cannot append private recording");
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn tee_preserves_params_and_answer_bytes_in_append_order() {
        let path = std::env::temp_dir().join(format!(
            "thalamus-hook-tee-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let request =
            br#"{ "method":"transform.hook", "params":{"raw_message":"{ \"text\": \"hi\" }"}}"#;
        let answer = b" {\"answer\":\"pass\"}\n";
        {
            let mut recorder = Recorder::open(&path).unwrap();
            recorder
                .append(request, Some(answer), Some("r1"), None, "")
                .unwrap();
            recorder
                .append(request, None, Some("r2"), Some("late"), "")
                .unwrap();
        }
        Recorder::open(&path)
            .unwrap()
            .append(request, Some(&[255, 0]), Some("r3"), None, "")
            .unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["method"], "transform.hook");
        assert_eq!(
            rows[0]["params"],
            serde_json::from_slice::<serde_json::Value>(request).unwrap()["params"]
        );
        assert_eq!(rows[0]["answer_bytes"], serde_json::json!(answer));
        assert_eq!(rows[0]["sequence"], 1);
        assert_eq!(rows[1]["sequence"], 2);
        assert_eq!(rows[1]["request_id"], "r2");
        assert!(rows[1]["answer_bytes"].is_null());
        assert_eq!(rows[2]["sequence"], 3);
        assert_eq!(rows[2]["answer_bytes"], serde_json::json!([255, 0]));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn fault_hook_ordinals_continue_after_recorder_reopen() {
        let path = std::env::temp_dir().join(format!(
            "thalamus-hook-fault-reopen-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let hook = br#"{"method":"transform.hook","params":{"raw_message":"hello"}}"#;
        let answer = br#"{"answer":"pass"}"#;
        {
            let mut recorder = Recorder::open(&path).unwrap();
            assert!(recorder
                .append(hook, Some(answer), Some("r"), None, "1,3")
                .unwrap());
        }
        let mut recorder = Recorder::open(&path).unwrap();
        assert!(!recorder
            .append(hook, Some(answer), Some("r"), None, "1,3")
            .unwrap());
        assert!(!recorder
            .append(
                br#"{"method":"compaction.step","params":{}}"#,
                Some(answer),
                None,
                None,
                "1,3"
            )
            .unwrap());
        assert!(recorder
            .append(hook, Some(answer), Some("s"), None, "1,3")
            .unwrap());
        std::fs::remove_file(path).unwrap();
    }
}
