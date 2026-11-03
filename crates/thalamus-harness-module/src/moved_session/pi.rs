//! The certificate for a Pi head moved in from standalone Magic Context.
//!
//! `export-moved-session pi-certificate` reads a stopped copy of the head's Pi journal
//! and certifies the move's cut the way the OpenCode certificate does: how many
//! messages on the active branch come before the cut, and the last of them, which the
//! move folds. Counting and served bodies come only from the contract crate's Pi
//! projection, so a moved head's first number and its folded message's digest agree
//! with what the Pi runner serves. The certificate also names the journal bytes it
//! read and the branch's leaf, so the move can refuse a journal that changed since.
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use cortexkit_role_llm_runner::serializer_profile::pi_session_projection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::Error;

pub(super) const STEP: &str = "pi-certificate";

#[derive(Debug, PartialEq)]
pub(super) struct Args {
    pub journal: PathBuf,
    pub session: String,
    pub cut: String,
    pub out: PathBuf,
}

/// Parse `pi-certificate --journal <path> --session <id> --cut <entry> --out <dir>`.
/// Every argument is required, each once; anything else is refused before a file is
/// opened.
pub(super) fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Args, Error> {
    let mut args = args.into_iter();
    let (mut journal, mut session, mut cut, mut out) = (None, None, None, None);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--journal") => &mut journal,
            Some("--session") => &mut session,
            Some("--cut") => &mut cut,
            Some("--out") => &mut out,
            _ => return Err(format!("unknown argument {flag:?}").into()),
        };
        let value = args
            .next()
            .ok_or_else(|| format!("{flag:?} needs a value"))?;
        if slot.replace(value).is_some() {
            return Err(format!("{flag:?} given twice").into());
        }
    }
    let text = |value: Option<OsString>, name: &str| -> Result<String, Error> {
        value
            .ok_or_else(|| format!("--{name} is required"))?
            .into_string()
            .map_err(|_| format!("--{name} is not UTF-8").into())
    };
    Ok(Args {
        journal: journal.ok_or("--journal is required")?.into(),
        session: text(session, "session")?,
        cut: text(cut, "cut")?,
        out: out.ok_or("--out is required")?.into(),
    })
}

/// The certificate for moving the Pi session in `journal` with its cut at the entry
/// `cut`: `{session, cut, message_count, head_cut, journal_sha256, leaf_id,
/// serializer_profile}`.
pub fn certificate(journal: &Path, session: &str, cut: &str) -> Result<Value, Error> {
    let bytes = std::fs::read(journal)?;
    let rows = bytes
        .split(|byte| *byte == b'\n')
        .enumerate()
        .filter(|(_, line)| !line.iter().all(u8::is_ascii_whitespace))
        .map(|(number, line)| {
            serde_json::from_slice::<Value>(line)
                .map_err(|_| format!("journal line {} is not JSON", number + 1).into())
        })
        .collect::<Result<Vec<Value>, Error>>()?;
    let header = rows.first().filter(|row| row["type"] == "session");
    if header.and_then(|row| row["id"].as_str()) != Some(session) {
        return Err("the journal is not this session's".into());
    }
    let projection = pi_session_projection(&rows).map_err(|error| format!("{error}"))?;
    let at = projection
        .entries
        .iter()
        .position(|entry| entry.entry_id == cut)
        .ok_or("the cut entry is not a message on the active branch")?;
    // Ordinals are contiguous from 1 along the active branch, so the cut's own ordinal
    // is one more than the number of messages before it.
    let count = projection.entries[at].ordinal - 1;
    let folded = at
        .checked_sub(1)
        .map(|before| &projection.entries[before])
        .ok_or("no counted message precedes the cut")?;
    let row = rows
        .iter()
        .find(|row| row["id"] == folded.entry_id.as_str())
        .ok_or("the folded entry is missing from the journal")?;
    let written_at = row["timestamp"]
        .as_str()
        .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
        .and_then(|stamp| u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok())
        .ok_or("the folded entry has no valid timestamp")?;
    // The digest `session.read` reports for the folded entry: its served body, as the
    // Pi runner stores it, never rendered with tags.
    let (described, _, _) = crate::runner::store::entry_codec::for_profile("pi")?
        .describe(&folded.served_body, false)
        .map_err(|error| format!("the folded entry cannot be described: {error}"))?;
    let head_cut = cortexkit_role_llm_runner::read::HeadCut::new(
        folded.entry_id.clone(),
        described.digest,
        written_at,
    );
    Ok(json!({
        "session": session,
        "cut": cut,
        "message_count": count,
        "head_cut": head_cut,
        "journal_sha256": format!("{:x}", Sha256::digest(&bytes)),
        "leaf_id": projection.leaf_id,
        "serializer_profile": "pi",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/runner/fixtures/pi/pi-1.4.0.jsonl")
    }

    /// The recorded Pi 1.4.0 journal's active branch runs 003, 004, 005, 016, 017,
    /// 018, 019, then 022 and 023 after its compaction; its leaf is the label entry.
    /// A cut at 018 counts the five messages before it and folds 017.
    #[test]
    fn a_pi_cut_counts_the_active_branch_before_it_and_folds_the_last() {
        let certificate = certificate(
            &fixture(),
            "00000000-0000-4000-8000-000000000001",
            "entry-018",
        )
        .unwrap();
        assert_eq!(certificate["message_count"], 5, "{certificate}");
        assert_eq!(certificate["head_cut"]["mid"], "entry-017");
        assert_eq!(certificate["leaf_id"], "entry-024");
        assert_eq!(certificate["serializer_profile"], "pi");
        let bytes = std::fs::read(fixture()).unwrap();
        assert_eq!(
            certificate["journal_sha256"],
            format!("{:x}", Sha256::digest(&bytes))
        );
        // The digest is the one the Pi runner reports for that entry's served body.
        let projection = pi_session_projection(
            &bytes
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect::<Vec<Value>>(),
        )
        .unwrap();
        let folded = projection
            .entries
            .iter()
            .find(|entry| entry.entry_id == "entry-017")
            .unwrap();
        let (described, _, _) = crate::runner::store::entry_codec::for_profile("pi")
            .unwrap()
            .describe(&folded.served_body, false)
            .unwrap();
        assert_eq!(certificate["head_cut"]["digest"], described.digest);
    }

    /// A cut off the active branch, a control row, another session's journal, or a
    /// cut with nothing before it is refused by name.
    #[test]
    fn a_cut_the_move_cannot_certify_is_refused() {
        let session = "00000000-0000-4000-8000-000000000001";
        for cut in ["entry-007", "entry-020", "entry-024", "missing"] {
            assert!(
                certificate(&fixture(), session, cut).is_err(),
                "{cut} was certified"
            );
        }
        assert!(certificate(&fixture(), "another-session", "entry-018").is_err());
        assert!(certificate(&fixture(), session, "entry-003").is_err());
    }

    #[test]
    fn arguments_are_all_required_and_unknown_ones_refused() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        assert_eq!(
            parse(args(&[
                "--journal",
                "j.jsonl",
                "--session",
                "s",
                "--cut",
                "c",
                "--out",
                "o"
            ]))
            .unwrap(),
            Args {
                journal: "j.jsonl".into(),
                session: "s".into(),
                cut: "c".into(),
                out: "o".into()
            }
        );
        assert!(parse(args(&[
            "--journal",
            "j.jsonl",
            "--session",
            "s",
            "--cut",
            "c"
        ]))
        .is_err());
        assert!(parse(args(&["--db", "a.db"])).is_err());
    }
}
