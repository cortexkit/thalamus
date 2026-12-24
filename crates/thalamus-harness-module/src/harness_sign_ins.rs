//! Whether the vault holds a login that Claude Code, Antigravity or OpenCode would run on,
//! kept in a small file for the doctor.
//!
//! The doctor reads files only: it asks neither the vault nor the running module. This file
//! is how it knows that a program which isn't installed is one somebody needs. It says yes
//! or no per program and when that was last seen, and nothing about the logins themselves.

use std::{io, path::Path};

use cortexkit_claustrum_client::ListedCredential;
use serde::{Deserialize, Serialize};

use crate::{
    harness_discovery::DiscoverableHarness,
    harness_versions::Harness,
    vault_relay::share::{Plugin, Row},
};

pub(crate) const FILE: &str = "harness-sign-ins.json";

const DAY_MS: u64 = 24 * 60 * 60 * 1000;
/// An older answer counts as unknown: a module that no longer runs can't correct it.
const KNOWN_FOR_MS: u64 = 7 * DAY_MS;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SignIns {
    #[serde(rename = "claude-code")]
    claude_code: bool,
    antigravity: bool,
    /// Left out by earlier builds.
    #[serde(default)]
    opencode: bool,
}

/// Which programs the settings have on, of those this file would name for nothing
/// otherwise: nobody needs a program that is switched off.
#[derive(Clone, Copy)]
pub(crate) struct Hosted {
    pub antigravity: bool,
    /// OpenCode is on, and `config.json` doesn't name its program.
    pub opencode: bool,
}

#[derive(Serialize, Deserialize)]
struct Seen {
    at_ms: u64,
    #[serde(flatten)]
    sign_ins: SignIns,
}

impl SignIns {
    fn of(rows: &[ListedCredential], hosted: Hosted) -> Self {
        Self {
            claude_code: rows
                .iter()
                .any(crate::claude_code::gateway::is_subscription),
            antigravity: hosted.antigravity && rows.iter().any(is_antigravity_login),
            opencode: hosted.opencode && rows.iter().any(needs_opencode),
        }
    }

    pub(crate) fn need(self, harness: DiscoverableHarness) -> bool {
        match harness {
            DiscoverableHarness::ClaudeCode => self.claude_code,
            DiscoverableHarness::Antigravity => self.antigravity,
            DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => self.opencode,
        }
    }
}

/// An API key that only OpenCode runs on. Its id alone tells it from other keys.
fn needs_opencode(row: &ListedCredential) -> bool {
    row.state == "active"
        && row.operations.iter().any(|op| op == "read")
        && Harness::OpenCode.sign_ins().iter().any(|prefix| {
            row.id
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(':'))
        })
}

/// Antigravity's gateway takes the login that routing chose and has no rule of its own for
/// which rows are one. The vault relay has: it gives these rows to the Antigravity plugin.
fn is_antigravity_login(row: &ListedCredential) -> bool {
    row.state == "active"
        && row.operations.iter().any(|op| op == "read")
        && Plugin::Antigravity.shares(&Row {
            categories: row.categories.clone(),
            credential_type: row.credential_type.clone(),
            refresh_adapter: row.refresh_adapter.clone(),
            auth_method: row.auth_method.clone(),
            provider_ids: row.provider_ids.clone(),
            ..Row::default()
        })
}

/// Record what a vault listing says.
pub(crate) fn listed(root: &Path, rows: &[ListedCredential], hosted: Hosted) {
    let sign_ins = SignIns::of(rows, hosted);
    if let Err(error) = record(root, sign_ins, crate::now().0) {
        tracing::warn!(target: "lifecycle", %error,
            "could not save which agent programs the sign-ins need");
    }
}

/// The vault is listed every few minutes and the answer hardly ever changes, so an unchanged
/// one is written again only once a day, which keeps it from counting as too old.
fn record(root: &Path, sign_ins: SignIns, now_ms: u64) -> io::Result<()> {
    let path = root.join(FILE);
    let current = std::fs::read(&path)
        .ok()
        .and_then(|bytes| known(&bytes, now_ms, DAY_MS));
    if current == Some(sign_ins) {
        return Ok(());
    }
    let seen = Seen {
        at_ms: now_ms,
        sign_ins,
    };
    thalamus_holder::record::write_private_atomically(&path, &serde_json::to_vec(&seen)?)
}

/// For a start with Claude Code switched off: nothing lists the vault then, so an earlier
/// yes would stay.
pub(crate) fn forget(root: &Path) {
    match std::fs::remove_file(root.join(FILE)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            tracing::warn!(target: "lifecycle", %error,
                "could not remove the record of which agent programs the sign-ins need");
        }
        _ => {}
    }
}

/// What the file's bytes say, unless they are damaged or too old to go by.
pub(crate) fn read(bytes: &[u8], now_ms: u64) -> Option<SignIns> {
    known(bytes, now_ms, KNOWN_FOR_MS)
}

/// A time ahead of the clock can't be judged, so it counts as too old.
fn known(bytes: &[u8], now_ms: u64, for_ms: u64) -> Option<SignIns> {
    let seen: Seen = serde_json::from_slice(bytes).ok()?;
    let age = now_ms.checked_sub(seen.at_ms)?;
    (age <= for_ms).then_some(seen.sign_ins)
}

#[cfg(test)]
mod tests;
