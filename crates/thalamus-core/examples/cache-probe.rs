//! cache-probe — read a proxy capture dir and print the per-turn prompt-cache
//! behavior table.
//!
//! The proxy's capture dir holds, per exchange `NNN`: `NNN-resp-meta.json`
//! (status + headers, including `content-encoding`) and `NNN-resp-body` (the raw
//! response bytes, gzipped SSE for Claude Code). This reads them in order,
//! decodes each body, extracts the `message_start` usage, and renders a
//! cache-read table (see [`thalamus_core::cache_probe`]).
//!
//! Usage:
//!   cargo run -p thalamus-core --example cache-probe -- <capture-dir> [--json]
//!
//! This is the MEASUREMENT half of the value-milestone cache-stability gate: run
//! a real Claude Code session through the proxy (with a capture dir configured),
//! then point this at that dir to see whether `cache_read` stays high across
//! turns. Decode-independent — the same probe measures the identity-transform
//! baseline and the post-swap value run.

use std::{collections::BTreeMap, path::Path, process::ExitCode};

use thalamus_core::cache_probe::{usage_from_capture, CacheReport, Usage};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next() else {
        eprintln!("usage: cache-probe <capture-dir> [--json]");
        return ExitCode::from(2);
    };
    let json = args.any(|a| a == "--json");

    match build_report(Path::new(&dir)) {
        Ok(report) => {
            if json {
                match serde_json::to_string_pretty(&report) {
                    Ok(s) => println!("{s}"),
                    Err(e) => {
                        eprintln!("serialize report: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                print!("{}", report.render_table());
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("cache-probe: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Scan a capture dir for `NNN-resp-*` pairs, decode each, and build the report.
fn build_report(dir: &Path) -> Result<CacheReport, String> {
    // Collect exchange ids from the resp-body files (the meta sidecar carries the
    // content-encoding). Sorted numerically by ordinal.
    let mut bodies: BTreeMap<u64, std::path::PathBuf> = BTreeMap::new();
    let entries =
        std::fs::read_dir(dir).map_err(|e| format!("read capture dir {}: {e}", dir.display()))?;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(stem) = name.strip_suffix("-resp-body") {
            if let Ok(id) = stem.parse::<u64>() {
                bodies.insert(id, entry.path());
            }
        }
    }
    if bodies.is_empty() {
        return Err(format!(
            "no *-resp-body captures found in {}",
            dir.display()
        ));
    }

    let mut rows: Vec<(u64, Usage)> = Vec::new();
    for (id, body_path) in bodies {
        let body =
            std::fs::read(&body_path).map_err(|e| format!("read {}: {e}", body_path.display()))?;
        let content_encoding = read_content_encoding(dir, id);
        match usage_from_capture(&body, content_encoding.as_deref()) {
            Ok(Some(usage)) => rows.push((id, usage)),
            // A response with no message_start usage (an error turn, or a
            // non-streaming sub-request) is skipped, not fatal.
            Ok(None) => eprintln!("exchange {id}: no message_start usage (skipped)"),
            Err(e) => eprintln!("exchange {id}: {e} (skipped)"),
        }
    }
    if rows.is_empty() {
        return Err("no exchanges carried message_start usage".to_string());
    }
    Ok(CacheReport::from_turns(rows))
}

/// Read the `content-encoding` header from an exchange's response meta sidecar,
/// if present. Header names are matched case-insensitively.
fn read_content_encoding(dir: &Path, id: u64) -> Option<String> {
    let meta_path = dir.join(format!("{id:03}-resp-meta.json"));
    let bytes = std::fs::read(&meta_path).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let headers = value.get("headers")?.as_array()?;
    for pair in headers {
        let arr = pair.as_array()?;
        let (name, val) = (arr.first()?.as_str()?, arr.get(1)?.as_str()?);
        if name.eq_ignore_ascii_case("content-encoding") {
            return Some(val.to_string());
        }
    }
    None
}
