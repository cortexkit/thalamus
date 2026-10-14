//! Exact byte recipes, not a second provider serializer. Immutable source ranges
//! carry history; content-addressed chunks carry changing views and shared envelope
//! inputs (tools, system text and guidance). Only short unmatched runs stay inline.

use super::{digest_fields, json_error, load_sources, Tx};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Serialize, Deserialize)]
enum Piece {
    Source(u64, usize, usize),
    Asset(String),
    Literal(Vec<u8>),
}

const ANCHOR: usize = 32;

pub(super) fn save(tx: &Tx<'_>, request: &str, bytes: &[u8]) -> rusqlite::Result<()> {
    let sources = load_sources(tx)?;
    // Sample anchors rather than indexing every byte of a long session. Scanning
    // the candidate finds an anchor even when hooks inserted text inside a source.
    let mut anchors = HashMap::new();
    for (index, source) in sources.iter().enumerate() {
        for offset in (0..source.ingest.len().saturating_sub(ANCHOR - 1)).step_by(ANCHOR) {
            anchors
                .entry(&source.ingest[offset..offset + ANCHOR])
                .or_insert((index, offset));
        }
    }
    let mut pieces = Vec::new();
    let mut assets = HashSet::new();
    // Chunk each top-level value independently. In particular, a growing messages
    // array must not move the chunk boundaries of an unchanged tools/system value.
    let mut boundaries = vec![0, bytes.len()];
    let mut messages = None;
    if let Ok(fields) =
        serde_json::from_slice::<HashMap<String, &serde_json::value::RawValue>>(bytes)
    {
        for (name, raw) in &fields {
            let start = raw.get().as_ptr() as usize - bytes.as_ptr() as usize;
            boundaries.extend([start, start + raw.get().len()]);
            if name == "messages" {
                messages = Some((start, start + raw.get().len()));
            }
            if name == "system" {
                if let Ok(blocks) =
                    serde_json::from_str::<Vec<&serde_json::value::RawValue>>(raw.get())
                {
                    for block in blocks {
                        let start = block.get().as_ptr() as usize - bytes.as_ptr() as usize;
                        boundaries.extend([start, start + block.get().len()]);
                    }
                }
            }
        }
    }
    boundaries.sort_unstable();
    boundaries.dedup();
    for window in boundaries.windows(2) {
        let bytes = &bytes[window[0]..window[1]];
        if messages.is_some() && messages != Some((window[0], window[1])) {
            // Stable envelope values, including individual system/guidance blocks,
            // cost one reference per turn rather than a growing list of chunk IDs.
            append_chunk(tx, bytes, &mut pieces, &mut assets)?;
            continue;
        }
        let mut pos = 0;
        let mut literal = 0;
        while pos + ANCHOR <= bytes.len() {
            let Some(&(index, offset)) = anchors.get(&bytes[pos..pos + ANCHOR]) else {
                pos += 1;
                continue;
            };
            append_literals(tx, &bytes[literal..pos], &mut pieces, &mut assets)?;
            let source = &sources[index];
            let length = source.ingest[offset..]
                .iter()
                .zip(&bytes[pos..])
                .take_while(|(a, b)| a == b)
                .count();
            pieces.push(Piece::Source(source.ordinal, offset, length));
            pos += length;
            literal = pos;
        }
        append_literals(tx, &bytes[literal..], &mut pieces, &mut assets)?;
    }
    let json = serde_json::to_string(&pieces).map_err(json_error)?;
    tx.conn.execute(
        "INSERT INTO cc_step_recipe VALUES (?1, ?2, ?3)",
        params![tx.lineage, request, json],
    )?;
    for digest in assets {
        tx.conn.execute(
            "INSERT INTO cc_step_asset_ref VALUES (?1, ?2, ?3)",
            params![tx.lineage, request, digest],
        )?;
    }
    Ok(())
}

fn append_literals(
    tx: &Tx<'_>,
    bytes: &[u8],
    pieces: &mut Vec<Piece>,
    assets: &mut HashSet<String>,
) -> rusqlite::Result<()> {
    // Content-defined boundaries let changed replacement-view or hook-output
    // prefixes reuse the remaining bytes instead of shifting fixed-size chunks.
    let mut start = 0;
    let mut rolling = 0u64;
    for (index, byte) in bytes.iter().enumerate() {
        rolling = rolling
            .wrapping_shl(1)
            .wrapping_add((*byte as u64 + 1).wrapping_mul(0x9e3779b185ebca87));
        let length = index + 1 - start;
        if length >= 8192 || (length >= 512 && rolling & 1023 == 0) {
            append_chunk(tx, &bytes[start..=index], pieces, assets)?;
            start = index + 1;
        }
    }
    append_chunk(tx, &bytes[start..], pieces, assets)
}

fn append_chunk(
    tx: &Tx<'_>,
    bytes: &[u8],
    pieces: &mut Vec<Piece>,
    assets: &mut HashSet<String>,
) -> rusqlite::Result<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    if bytes.len() < 128 {
        pieces.push(Piece::Literal(bytes.to_vec()));
    } else {
        let digest = digest_fields(&[bytes]);
        tx.conn.execute(
            "INSERT OR IGNORE INTO cc_step_asset VALUES (?1, ?2)",
            params![digest, bytes],
        )?;
        assets.insert(digest.clone());
        pieces.push(Piece::Asset(digest));
    }
    Ok(())
}

pub(super) fn rebuild(tx: &Tx<'_>, request: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    let json: Option<String> = tx
        .conn
        .query_row(
            "SELECT recipe_json FROM cc_step_recipe WHERE lineage_id = ?1 AND request_id = ?2",
            params![tx.lineage, request],
            |row| row.get(0),
        )
        .optional()?;
    let Some(json) = json else {
        // Requests written before recipe storage have no recipe row; migration 4
        // preserved their complete provider bytes in the separate envelope table.
        return tx
            .conn
            .query_row(
                "SELECT envelope FROM cc_step_envelope WHERE lineage_id = ?1 AND request_id = ?2",
                params![tx.lineage, request],
                |row| row.get(0),
            )
            .optional();
    };
    let Ok(pieces) = serde_json::from_str::<Vec<Piece>>(&json) else {
        return Ok(None);
    };
    let sources = load_sources(tx)?;
    let sources: HashMap<_, _> = sources
        .iter()
        .map(|source| (source.ordinal, source))
        .collect();
    let mut bytes = Vec::new();
    for piece in pieces {
        match piece {
            Piece::Literal(literal) => bytes.extend(literal),
            Piece::Source(ordinal, start, length) => {
                let Some(source) = sources.get(&ordinal) else {
                    return Ok(None);
                };
                let Some(end) = start.checked_add(length) else {
                    return Ok(None);
                };
                let Some(slice) = source.ingest.get(start..end) else {
                    return Ok(None);
                };
                bytes.extend_from_slice(slice);
            }
            Piece::Asset(digest) => {
                let asset: Option<Vec<u8>> = tx
                    .conn
                    .query_row(
                        "SELECT bytes FROM cc_step_asset WHERE digest = ?1",
                        [digest],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(asset) = asset else {
                    return Ok(None);
                };
                bytes.extend(asset);
            }
        }
    }
    Ok(Some(bytes))
}
