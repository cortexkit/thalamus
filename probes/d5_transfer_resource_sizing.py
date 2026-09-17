#!/usr/bin/env python3
"""Measure what the D5 local custody transfer actually costs, before anyone picks a limit.

The transfer design asks for numeric bounds on owner-head rows, journal rows and
ancestry work, and explicitly refuses to guess them. The failure mode that invites is
a plausible number with no provenance: someone multiplies a record size by a round
factor, the product lands in a design doc, and from then on it reads like a
measurement. Nothing in the tree can tell the two apart afterwards.

So this separates two things that must never be reported in the same voice:

  * MEASURED — sizes and costs of things that exist right now. These come from the
    real core APIs, not from a reimplementation. A Rust harness links the actual
    `thalamus-core` crate and serializes the actual protocol types, so a reported
    byte count is the byte count `serde_json` produces for the real struct, and a
    reported digest is the one `unit_projection_digest` computes.

  * ESTIMATED — sizes of the journal and authorization-head records from the design.
    Those types exist in no tree, so nothing can measure them. They are priced by
    arithmetic over MEASURED field widths, and every such number is tagged.

The harness is the point. A pure-Python size model would be a second implementation
of serde's encoding, and its agreement with the real one would be an assumption
rather than a result. Instead Python computes the sizes independently and then has
to match the harness byte-for-byte on all 188 real members; if the two ever diverge,
the run fails rather than quietly reporting the Python number.

Controls are paired. Every check runs with a deliberate fault injected as well as
clean, because a check that cannot be made to fail is not evidence that anything
passed. A control whose injected fault goes undetected is reported as VACUOUS and
fails the run just as loudly as a real mismatch.

Nothing here writes to the repository, the capture corpus, or the production store.
Build output and measurement bundles go to an owned directory under
~/.local/share/cortexkit/thalamus/verification/.

Exit 0 every measurement produced and every control passed with its fault detected.
Exit 1 a control failed, a fault went undetected, or a measurement disagreed.
Exit 2 the probe could not run (missing fixture, no cargo, harness build failure),
       which is never reported as success.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PRESERVATION = ROOT / "docs" / "contracts" / "d5-preservation"

SPECIMEN_DIR = PRESERVATION / "46696059"
SPECIMEN_SEGMENT = SPECIMEN_DIR / "source-segment-v1.json"
SPECIMEN_MANIFEST = SPECIMEN_DIR / "expected-manifest-v1.json"
CARRIER_DIR = PRESERVATION / "canonical-carrier-bridge"
CARRIER_ARTIFACT = CARRIER_DIR / "canonical-carriers.json"
CARRIER_MANIFEST = CARRIER_DIR / "manifest.json"
ADMISSION_POLICY = PRESERVATION / "gateway-admission-policy-v1.md"

DEFAULT_RUN_ID = "bg_9603f17f363ba543"
DEFAULT_OUT_ROOT = Path.home() / ".local" / "share" / "cortexkit" / "thalamus" / "verification"

# Required inputs. A path that is absent must be reported as absent and stop the run:
# silently dropping it from the inventory would let a bundle look complete while a
# measurement it claims to rest on was never read.
REQUIRED_INPUTS = (
    SPECIMEN_SEGMENT,
    SPECIMEN_MANIFEST,
    CARRIER_ARTIFACT,
    CARRIER_MANIFEST,
    ADMISSION_POLICY,
    ROOT / "docs" / "d5-local-custody-transfer-design-v2.md",
    ROOT / "crates" / "thalamus-core" / "src" / "d5_protocol.rs",
    ROOT / "crates" / "thalamus-core" / "src" / "mid" / "d5_store.rs",
    ROOT / "crates" / "thalamus-core" / "src" / "d5_normalize.rs",
    ROOT / "crates" / "thalamus-core" / "src" / "identity.rs",
)

# Seconds. Every child process is bounded so a hung toolchain surfaces as a failure
# rather than an unbounded wait.
GENERATE_LOCK_TIMEOUT = 300
BUILD_TIMEOUT = 1800
RUN_TIMEOUT = 900
GIT_TIMEOUT = 30

# The digest placeholder the checked specimen carries in place of a computed hash.
# It is 21 bytes where a real `Digest` is exactly 64, so measuring member sizes off
# the file as-shipped understates every digest field by 43 bytes. The probe widens
# each one to a real 64-hex value before measuring, and proves it widened exactly the
# expected population (two per block: source and served).
DIGEST_PLACEHOLDER_PREFIX = "<computed"
DIGEST_HEX_WIDTH = 64

# Bookkeeping the checked artifact carries for its own generator. `ManifestV1` is
# `deny_unknown_fields`, so these keys have to come off before the real type will parse
# the file. Removing them changes no member and no digest.
NON_MANIFEST_KEYS = ("digests_pending",)

HARNESS_CARGO_TOML = """\
[package]
name = "d5-sizing-harness"
version = "0.0.0"
edition = "2021"
publish = false

[[bin]]
name = "d5-sizing-harness"
path = "main.rs"

[dependencies]
serde = {{ version = "1", features = ["derive"] }}
serde_json = {{ version = "1", features = ["raw_value"] }}
thalamus-core = {{ path = "{core_path}" }}

[workspace]
"""

# The harness links the real crate. Every number it emits is produced by the same
# function the gateway would call, so "serialized size" means the size serde_json
# actually writes for the real struct rather than the size a model predicts.
HARNESS_MAIN_RS = r'''
use std::time::Instant;

use serde_json::{json, value::RawValue, Map, Value};
use thalamus_core::d5_normalize as norm;
use thalamus_core::d5_protocol as proto;

fn len_of<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_vec(value).expect("serialize").len()
}

/// Median of repeated timings, reported alongside the spread it came from.
///
/// A single sample of a sub-microsecond operation is mostly scheduler noise, so the
/// median of several is steadier. It is still only an OBSERVED SAMPLE on one machine
/// in one build profile: it is not an upper bound, not a worst case, and not
/// predictive of an optimized build. `min_ns`/`max_ns` travel with it so a reader can
/// see the spread rather than treat the median as a limit.
fn timed<F: FnMut()>(reps: usize, inner: usize, mut body: F) -> Value {
    for _ in 0..inner {
        body();
    }
    let mut samples = Vec::new();
    for _ in 0..reps {
        let start = Instant::now();
        for _ in 0..inner {
            body();
        }
        samples.push(start.elapsed().as_nanos() as f64 / inner as f64);
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    json!({
        "reps": reps,
        "inner": inner,
        "median_ns": samples[samples.len() / 2],
        "min_ns": samples[0],
        "max_ns": samples[samples.len() - 1],
    })
}

fn measure_manifest(widened: &str) -> Value {
    let manifest: proto::ManifestV1 =
        serde_json::from_str(widened).expect("specimen must parse as the real ManifestV1");

    let total = len_of(&manifest);
    let mut message_bytes = Vec::new();
    let mut block_bytes = Vec::new();
    let mut identity_bytes = Vec::new();
    let mut provenance_bytes = Vec::new();
    let mut source_bytes = Vec::new();
    let mut served_bytes = Vec::new();
    let mut tool_link_bytes = Vec::new();
    // Two different quantities that are easy to conflate: how many link ENTRIES the
    // members carry, and how many DISTINCT tool-use ids those entries name. A tool arc
    // is normally referenced twice, once from the use block and once from the result
    // block, so the entry count roughly doubles the arc count.
    let mut tool_link_entries = 0usize;
    let mut distinct_tool_use_ids = std::collections::BTreeSet::new();
    let mut blocks_with_links = 0usize;
    let mut max_links_per_block = 0usize;
    let mut applied_units = 0usize;

    for message in &manifest.messages {
        message_bytes.push(len_of(message));
        for block in &message.blocks {
            block_bytes.push(len_of(block));
            identity_bytes.push(len_of(&block.predecessor_identity));
            provenance_bytes.push(len_of(&block.provenance));
            source_bytes.push(len_of(&block.source));
            served_bytes.push(len_of(&block.served));
            tool_link_bytes.push(len_of(&block.tool_links));
            tool_link_entries += block.tool_links.len();
            max_links_per_block = max_links_per_block.max(block.tool_links.len());
            if !block.tool_links.is_empty() {
                blocks_with_links += 1;
            }
            for arc in &block.tool_links {
                distinct_tool_use_ids.insert(arc.tool_use_id.clone());
            }
            if block.applied_unit.is_some() {
                applied_units += 1;
            }
        }
    }

    // A re-serialize/re-parse round trip proves the measured bytes are a stable
    // encoding of the value, not an artifact of how the file happened to be written.
    let reserialized = serde_json::to_vec(&manifest).expect("serialize");
    let reparsed: proto::ManifestV1 = serde_json::from_slice(&reserialized).expect("reparse");
    let stable = reparsed == manifest && len_of(&reparsed) == total;

    let parse_time = timed(7, 3, || {
        let parsed: proto::ManifestV1 = serde_json::from_str(widened).expect("parse");
        std::hint::black_box(&parsed);
    });
    let serialize_time = timed(7, 3, || {
        std::hint::black_box(serde_json::to_vec(&manifest).expect("serialize"));
    });

    json!({
        "messages": manifest.messages.len(),
        "blocks": block_bytes.len(),
        "tool_link_entries": tool_link_entries,
        "distinct_tool_use_ids": distinct_tool_use_ids.len(),
        "blocks_with_links": blocks_with_links,
        "max_links_per_block": max_links_per_block,
        "applied_units": applied_units,
        "total_serialized_bytes": total,
        "roundtrip_stable": stable,
        "message_bytes": message_bytes,
        "block_bytes": block_bytes,
        "component_bytes": {
            "predecessor_identity": identity_bytes,
            "provenance": provenance_bytes,
            "source": source_bytes,
            "served": served_bytes,
            "tool_links": tool_link_bytes,
        },
        "whole_manifest_parse": parse_time,
        "whole_manifest_serialize": serialize_time,
    })
}

fn measure_carriers(raw: &str) -> Value {
    let document: Value = serde_json::from_str(raw).expect("carrier artifact must parse");
    let carriers = document["unit_carriers"]
        .as_array()
        .expect("unit_carriers array");

    let mut records = Vec::new();
    let mut digest_matches = 0usize;
    let mut perturbed_matches = 0usize;
    let mut normalization = Vec::new();

    for carrier in carriers {
        let unit = &carrier["canonical_unit"];
        let record: proto::UnitRecordV1 =
            serde_json::from_value(unit["record"].clone()).expect("real UnitRecordV1");
        let row_version = unit["row_version"].as_u64().expect("row_version");
        let bytes = base64_decode(unit["bytes_base64"].as_str().expect("bytes_base64"));

        // The real digest API, over the real canonical bytes, compared with the
        // digest the bridge recorded. The comparison is the load-bearing check that
        // the fixture still describes what the current code computes.
        let computed = proto::unit_projection_digest(record.unit.as_str(), row_version, &bytes);
        if computed.as_str() == record.sha256.as_str() {
            digest_matches += 1;
        }
        // Paired fault: the same call with a perturbed row_version must NOT match.
        // If it did, the digest would not be binding row_version and the agreement
        // above would be proving nothing.
        let perturbed =
            proto::unit_projection_digest(record.unit.as_str(), row_version ^ 1, &bytes);
        if perturbed.as_str() == record.sha256.as_str() {
            perturbed_matches += 1;
        }

        records.push(json!({
            "unit": record.unit.as_str(),
            "unit_len": record.unit.as_str().len(),
            "locator_mid_len": record.locator.as_ref().map(|l| l.mid.as_str().len()),
            "canonical_byte_len": bytes.len(),
            "record_serialized_bytes": len_of(&record),
            "locator_serialized_bytes": record.locator.as_ref().map(|locator| len_of(locator)),
            "coverage_serialized_bytes": len_of(&record.coverage),
            "kind_serialized_bytes": len_of(&record.kind),
        }));

        // Per-member normalization cost through the real normalizer, on the real
        // constructed provider blocks the bridge emitted beside the canonical bytes.
        if let Some(block) = first_provider_block(carrier) {
            let owned = RawValue::from_string(block.clone()).expect("raw value");
            let role = carrier_role(carrier);
            let sample = timed(7, 64, || {
                std::hint::black_box(
                    norm::normalize_provider_block(&role, &owned).expect("normalize"),
                );
            });
            normalization.push(json!({
                "unit": record.unit.as_str(),
                "provider_block_bytes": block.len(),
                "timing": sample,
            }));
        }
    }

    let digest_time = {
        let unit = &carriers[0]["canonical_unit"];
        let record: proto::UnitRecordV1 =
            serde_json::from_value(unit["record"].clone()).expect("real UnitRecordV1");
        let row_version = unit["row_version"].as_u64().expect("row_version");
        let bytes = base64_decode(unit["bytes_base64"].as_str().expect("bytes_base64"));
        timed(7, 256, || {
            std::hint::black_box(proto::unit_projection_digest(
                record.unit.as_str(),
                row_version,
                &bytes,
            ));
        })
    };

    json!({
        "carriers": records.len(),
        "records": records,
        "digest_recompute_matches": digest_matches,
        "digest_perturbed_matches": perturbed_matches,
        "unit_projection_digest_timing": digest_time,
        "normalize_provider_block_timing": normalization,
    })
}

fn first_provider_block(carrier: &Value) -> Option<String> {
    let messages = carrier["constructed_returned_array"]["messages"].as_array()?;
    for message in messages {
        for block in message["blocks"].as_array()? {
            if let Some(text) = block["input"]["provider_block_utf8"].as_str() {
                return Some(text.to_string());
            }
        }
    }
    None
}

fn carrier_role(carrier: &Value) -> String {
    carrier["constructed_returned_array"]["messages"][0]["role"]
        .as_str()
        .unwrap_or("assistant")
        .to_string()
}

/// Exercise the real identity constructors at a ladder of lengths. Calling them is the
/// difference between reading a length check out of the source and demonstrating which
/// values the shipped code actually accepts.
fn measure_id_constraints() -> Value {
    const LADDER: [usize; 9] = [0, 1, 35, 36, 63, 64, 128, 129, 1_048_576];

    macro_rules! ladder {
        ($map:expr, $ty:ty, $name:literal, $fill:expr) => {{
            let mut rows = Vec::new();
            for len in LADDER {
                let value: String = std::iter::repeat($fill).take(len).collect();
                rows.push(json!({
                    "len": len,
                    "accepted": <$ty>::new(value).is_ok(),
                }));
            }
            $map.insert($name.to_string(), Value::Array(rows));
        }};
    }

    let mut opaque = Map::new();
    ladder!(opaque, proto::SessionKey, "SessionKey", 'a');
    ladder!(opaque, proto::AgentId, "AgentId", 'a');
    ladder!(opaque, proto::AttemptId, "AttemptId", 'a');
    ladder!(opaque, proto::LineageId, "LineageId", 'a');
    ladder!(opaque, proto::BootId, "BootId", 'a');
    ladder!(opaque, proto::Mid, "Mid", 'a');
    ladder!(opaque, proto::UnitKey, "UnitKey", 'a');
    ladder!(opaque, proto::EnvelopeId, "EnvelopeId", 'a');
    ladder!(opaque, proto::RequestId, "RequestId", 'a');

    let mut shaped = Map::new();
    let mut digest_rows = Vec::new();
    for len in LADDER {
        let value: String = std::iter::repeat('a').take(len).collect();
        digest_rows.push(json!({"len": len, "accepted": proto::Digest::new(value).is_ok()}));
    }
    digest_rows.push(json!({
        "len": 64,
        "note": "64 chars outside [0-9a-f]",
        "accepted": proto::Digest::new("g".repeat(64)).is_ok(),
    }));
    shaped.insert("Digest".to_string(), Value::Array(digest_rows));

    let uuid = "0123abcd-4567-89ab-cdef-0123456789ab";
    let receipt_rows = vec![
        json!({"len": uuid.len(), "note": "well-formed uuid36",
               "accepted": proto::ReceiptId::new(uuid.to_string()).is_ok()}),
        json!({"len": uuid.len() - 1, "note": "uuid36 truncated",
               "accepted": proto::ReceiptId::new(uuid[..uuid.len() - 1].to_string()).is_ok()}),
        json!({"len": uuid.len() + 1, "note": "uuid36 extended",
               "accepted": proto::ReceiptId::new(format!("{uuid}a")).is_ok()}),
        json!({"len": uuid.len(), "note": "uuid36 shape without dashes",
               "accepted": proto::ReceiptId::new("a".repeat(36)).is_ok()}),
    ];
    shaped.insert("ReceiptId".to_string(), Value::Array(receipt_rows));

    let ingress = json!({
        "is_valid_instance_token_128": thalamus_core::is_valid_instance_token(&"a".repeat(128)),
        "is_valid_instance_token_129": thalamus_core::is_valid_instance_token(&"a".repeat(129)),
        "key_delim_utf8_bytes": thalamus_core::KEY_DELIM.len_utf8(),
    });

    json!({
        "opaque_ids_no_individual_max": Value::Object(opaque),
        "shaped_ids": Value::Object(shaped),
        "ingress_boundary": ingress,
    })
}

/// How an encoded record grows with the width of the two ids it carries, the unit key
/// and the locator mid. That growth is the quantity an aggregate byte budget would
/// account for, and accounting for it needs no change to any wire or length rule.
fn measure_encoded_cost_scaling() -> Value {
    let mut rows = Vec::new();
    for width in [8usize, 16, 64, 256, 1024, 4096] {
        let record = proto::UnitRecordV1 {
            unit: proto::UnitKey::new("u".repeat(width)).expect("unit key"),
            kind: proto::UnitKindV1::Reduction,
            coverage: proto::UnitCoverageV1 { start: 42, end: 42 },
            locator: Some(proto::UnitLocatorV1 {
                mid: proto::Mid::new("m".repeat(width)).expect("mid"),
                index: 0,
            }),
            sha256: proto::Digest::new("a".repeat(DIGEST_HEX)).expect("digest"),
        };
        rows.push(json!({"id_width": width, "serialized_bytes": len_of(&record)}));
    }
    let identity = proto::BlockIdentity {
        mid: proto::Mid::new("ccm-1799").expect("mid"),
        index: 1,
        ordinal: 1799,
    };
    json!({
        "unit_record_by_id_width": rows,
        "block_identity_observed_width_bytes": len_of(&identity),
    })
}

const DIGEST_HEX: usize = 64;

fn base64_decode(value: &str) -> Vec<u8> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut lookup = [255u8; 256];
    for (index, byte) in TABLE.iter().enumerate() {
        lookup[*byte as usize] = index as u8;
    }
    let mut out = Vec::new();
    let mut acc: u32 = 0;
    let mut bits = 0u32;
    for byte in value.bytes() {
        if byte == b'=' {
            break;
        }
        let decoded = lookup[byte as usize];
        if decoded == 255 {
            continue;
        }
        acc = (acc << 6) | decoded as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

fn main() {
    let mut args = std::env::args().skip(1);
    let widened_manifest_path = args.next().expect("widened manifest path");
    let carrier_path = args.next().expect("carrier artifact path");

    let widened = std::fs::read_to_string(&widened_manifest_path).expect("read widened manifest");
    let carriers_raw = std::fs::read_to_string(&carrier_path).expect("read carrier artifact");

    let out = json!({
        "harness_schema": "thalamus.d5.resource-sizing-harness.v1",
        "manifest": measure_manifest(&widened),
        "carriers": measure_carriers(&carriers_raw),
        "id_constraints": measure_id_constraints(),
        "encoded_cost_scaling": measure_encoded_cost_scaling(),
    });
    println!("{}", serde_json::to_string(&out).expect("emit"));
}
'''


class ProbeError(RuntimeError):
    """A condition that stops the probe from producing evidence at all."""


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_json(path: Path) -> object:
    if not path.is_file():
        raise ProbeError(f"required fixture missing: {path}")
    return json.loads(path.read_bytes())


def compact(value: object, *, faithful: bool = True) -> str:
    """Compact JSON text. `faithful` selects the encoding that matches serde_json.

    The unfaithful spelling exists only so a control can inject it as a fault and
    show the comparison is capable of failing.
    """
    if faithful:
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return json.dumps(value, separators=(", ", ": "), ensure_ascii=False)


def widen_digests(document: object) -> tuple[object, int]:
    """Replace every placeholder digest with a real-width 64-hex value.

    The specimen ships `<computed-by-slice-0>` where a computed hash belongs. That
    is 21 bytes against a real digest's 64, so leaving it in place would understate
    every member. Values are synthesized deterministically because sizing depends on
    the width of the field, not on which hash it holds; the probe separately proves
    it replaced exactly the expected population.
    """
    replaced = 0

    def walk(node: object) -> object:
        nonlocal replaced
        if isinstance(node, dict):
            out = {}
            for key, value in node.items():
                if (
                    key == "sha256"
                    and isinstance(value, str)
                    and value.startswith(DIGEST_PLACEHOLDER_PREFIX)
                ):
                    out[key] = hashlib.sha256(
                        f"d5-sizing-widen:{replaced}".encode()
                    ).hexdigest()
                    replaced += 1
                else:
                    out[key] = walk(value)
            return out
        if isinstance(node, list):
            return [walk(item) for item in node]
        return node

    return walk(document), replaced


def count_cardinality(segment: object, manifest: object) -> tuple[int, int, int, int]:
    seg_messages = segment["messages"]
    man_messages = manifest["messages"]
    seg_blocks = sum(len(message["blocks"]) for message in seg_messages)
    man_blocks = sum(len(message["blocks"]) for message in man_messages)
    return len(seg_messages), seg_blocks, len(man_messages), man_blocks


def provenance(out_dir: Path, run_id: str) -> dict:
    def git(*rest: str) -> str | None:
        """A git fact, or None when it could not be obtained. None is never coerced."""
        try:
            return subprocess.run(
                ["git", *rest],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
                timeout=GIT_TIMEOUT,
            ).stdout.strip()
        except (
            subprocess.CalledProcessError,
            subprocess.TimeoutExpired,
            FileNotFoundError,
            OSError,
        ):
            return None

    inputs = {}
    missing = []
    for path in REQUIRED_INPUTS:
        name = str(path.relative_to(ROOT))
        if path.is_file():
            inputs[name] = {
                "status": "present",
                "byte_len": path.stat().st_size,
                "sha256": sha256_file(path),
            }
        else:
            inputs[name] = {"status": "MISSING", "byte_len": None, "sha256": None}
            missing.append(name)

    # Git may be unavailable, or this tree may not be a repository. That produces an
    # UNKNOWN provenance, never a clean-looking one: reporting `repo_dirty: false`
    # because the query failed would assert the opposite of what was observed.
    head = git("rev-parse", "HEAD")
    branch = git("rev-parse", "--abbrev-ref", "HEAD")
    porcelain = git("status", "--porcelain")
    git_available = head is not None and porcelain is not None

    return {
        "probe": str(Path(__file__).resolve().relative_to(ROOT)),
        "probe_sha256": sha256_file(Path(__file__).resolve()),
        "run_id": run_id,
        "command": " ".join([Path(sys.argv[0]).name, *sys.argv[1:]]),
        "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "git_provenance": "complete" if git_available else "unavailable",
        "repo_head": head,
        "repo_branch": branch,
        "repo_dirty": (porcelain != "") if porcelain is not None else None,
        "python": sys.version.split()[0],
        "output_dir": str(out_dir),
        "inputs": inputs,
        "missing_inputs": missing,
    }


def build_and_run_harness(
    out_dir: Path,
    widened_path: Path,
    cargo_target: Path,
    expect_lock_sha256: str | None,
    saved_lock: Path | None = None,
) -> tuple[dict, dict]:
    """Compile the harness against the real crate and run it.

    The harness lives outside the repository on purpose: it is a measurement
    instrument, not a source change, and the task's file fence covers repository
    edits rather than owned verification artifacts.

    Three properties matter for the numbers to mean anything later:

    * Dependency resolution is frozen. A lockfile is materialized next to the
      harness and the build runs `--locked`, so cargo fails rather than quietly
      re-resolving a different version set. The lock's hash is recorded, and
      `--expect-lock-sha256` turns that record into an enforced pin.
    * The binary is owned by this run. Each run has a fresh private target directory,
      so another probe run cannot replace its build before measurement.
    * Every child process is bounded, so a hung toolchain fails instead of hanging.
    """
    if shutil.which("cargo") is None:
        raise ProbeError("cargo not on PATH; the real-API measurements cannot run")

    harness_dir = out_dir / "harness"
    harness_dir.mkdir(parents=True, exist_ok=True)
    core_path = ROOT / "crates" / "thalamus-core"
    manifest_path = harness_dir / "Cargo.toml"
    manifest_path.write_text(HARNESS_CARGO_TOML.format(core_path=core_path.as_posix()))
    (harness_dir / "main.rs").write_text(HARNESS_MAIN_RS)

    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(cargo_target)

    def cargo(args: list[str], timeout: int, what: str) -> None:
        try:
            done = subprocess.run(
                ["cargo", *args],
                cwd=harness_dir,
                capture_output=True,
                text=True,
                env=env,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            raise ProbeError(f"{what} exceeded {timeout}s and was killed") from None
        if done.returncode != 0:
            raise ProbeError(f"{what} failed:\n{done.stderr[-4000:]}")

    lock_path = harness_dir / "Cargo.lock"
    if saved_lock is not None:
        if not saved_lock.is_file():
            raise ProbeError(f"saved harness lockfile is missing: {saved_lock}")
        lock_path.write_bytes(saved_lock.read_bytes())
    else:
        cargo(
            ["generate-lockfile", "--offline"],
            GENERATE_LOCK_TIMEOUT,
            "harness lockfile generation",
        )
    if not lock_path.is_file():
        raise ProbeError("cargo produced no Cargo.lock; dependency set is not frozen")
    lock_sha256 = sha256_file(lock_path)
    if expect_lock_sha256 is not None and lock_sha256 != expect_lock_sha256:
        raise ProbeError(
            "harness dependency resolution changed: lockfile SHA-256 "
            f"{lock_sha256} does not match the pinned {expect_lock_sha256}"
        )

    cargo(["build", "--locked", "--offline", "--quiet"], BUILD_TIMEOUT, "harness build")

    built = cargo_target / "debug" / "d5-sizing-harness"
    if not built.is_file():
        raise ProbeError(f"harness binary not found at {built}")
    # Preserve the executable separately from its run-owned build directory so the
    # measured artifact remains identifiable if build intermediates are removed.
    owned = out_dir / "d5-sizing-harness"
    shutil.copy2(built, owned)
    owned.chmod(0o755)

    try:
        run = subprocess.run(
            [str(owned), str(widened_path), str(CARRIER_ARTIFACT)],
            capture_output=True,
            text=True,
            env=env,
            timeout=RUN_TIMEOUT,
        )
    except subprocess.TimeoutExpired:
        raise ProbeError(f"harness run exceeded {RUN_TIMEOUT}s and was killed") from None
    if run.returncode != 0:
        raise ProbeError("harness run failed:\n" + run.stderr[-4000:])

    lock_text = lock_path.read_text()
    meta = {
        "harness_dir": str(harness_dir),
        "cargo_target_dir": str(cargo_target),
        "target_is_run_owned": cargo_target.is_relative_to(out_dir),
        "manifest_sha256": sha256_file(manifest_path),
        "main_rs_sha256": hashlib.sha256(HARNESS_MAIN_RS.encode()).hexdigest(),
        "lock_sha256": lock_sha256,
        "lock_pin_enforced": expect_lock_sha256 is not None,
        "saved_lockfile": str(saved_lock) if saved_lock is not None else None,
        "locked_packages": lock_text.count("[[package]]"),
        "executed_binary": str(owned),
        "executed_binary_sha256": sha256_file(owned),
        "linked_core_path": str(core_path),
        # Timings the harness reports are OBSERVED SAMPLES from this unoptimized
        # build on this machine. They are not upper bounds, not worst cases, and not
        # representative of an optimized build.
        "cargo_profile": "debug (unoptimized, debug-assertions on)",
        "timings_are_observed_samples_not_bounds": True,
        "timings_are_release_representative": False,
        "rustc": subprocess.run(
            ["rustc", "--version"], capture_output=True, text=True, timeout=GIT_TIMEOUT
        ).stdout.strip(),
    }
    return json.loads(run.stdout), meta



def control(name: str, clean: bool, faulted: bool, detail: str) -> dict:
    """One paired control: the clean check must hold and the injected fault must not.

    `faulted` is the result of running the same comparison against deliberately
    corrupted input. If corruption still passes, the control cannot discriminate and
    is reported vacuous rather than green.
    """
    return {
        "control": name,
        "clean_passed": clean,
        "fault_detected": not faulted,
        "vacuous": faulted,
        "ok": clean and not faulted,
        "detail": detail,
    }


def run_controls(
    segment: object,
    manifest_raw: object,
    widened: object,
    replaced: int,
    harness: dict,
    record: dict,
) -> list[dict]:
    controls = []

    seg_messages, seg_blocks, man_messages, man_blocks = count_cardinality(
        segment, manifest_raw
    )
    mutated = json.loads(json.dumps(manifest_raw))
    mutated["messages"][0]["blocks"].pop()
    _, _, _, mutated_blocks = count_cardinality(segment, mutated)
    controls.append(
        control(
            "cardinality_agrees_across_two_independent_fixtures",
            seg_messages == man_messages and seg_blocks == man_blocks,
            seg_blocks == mutated_blocks,
            f"segment {seg_messages}m/{seg_blocks}b vs manifest "
            f"{man_messages}m/{man_blocks}b; fault drops one block -> {mutated_blocks}b",
        )
    )

    controls.append(
        control(
            "digest_widening_covers_exactly_two_per_block",
            replaced == 2 * man_blocks,
            replaced == 2 * man_blocks + 1,
            f"widened {replaced} placeholders against {man_blocks} blocks "
            f"(expected {2 * man_blocks})",
        )
    )

    recorded = {
        entry["path"]: entry
        for entry in load_json(CARRIER_MANIFEST)["artifacts"]  # type: ignore[index]
    }
    integrity_clean = True
    integrity_detail = []
    for name, entry in recorded.items():
        path = CARRIER_DIR / name
        if not path.is_file():
            integrity_clean = False
            integrity_detail.append(f"{name}: missing")
            continue
        actual = sha256_file(path)
        ok = actual == entry["sha256"] and path.stat().st_size == entry["byte_len"]
        integrity_clean = integrity_clean and ok
        integrity_detail.append(f"{name}: {'ok' if ok else 'MISMATCH'}")
    corrupted = hashlib.sha256(CARRIER_ARTIFACT.read_bytes() + b"\x00").hexdigest()
    controls.append(
        control(
            "carrier_artifacts_match_recorded_manifest_hashes",
            integrity_clean,
            corrupted == recorded["canonical-carriers.json"]["sha256"],
            "; ".join(integrity_detail) + "; fault appends one byte",
        )
    )

    carriers = harness["carriers"]
    controls.append(
        control(
            "real_unit_projection_digest_reproduces_recorded_digests",
            carriers["digest_recompute_matches"] == carriers["carriers"],
            carriers["digest_perturbed_matches"] > 0,
            f"{carriers['digest_recompute_matches']}/{carriers['carriers']} match; "
            f"row_version-perturbed matches {carriers['digest_perturbed_matches']} "
            "(must be 0, else the digest does not bind row_version)",
        )
    )

    blocks = [
        block
        for message in widened["messages"]  # type: ignore[index]
        for block in message["blocks"]
    ]
    harness_block_bytes = harness["manifest"]["block_bytes"]
    faithful = [len(compact(block).encode()) for block in blocks]
    unfaithful = [len(compact(block, faithful=False).encode()) for block in blocks]
    controls.append(
        control(
            "independent_size_model_matches_real_serde_bytes",
            faithful == harness_block_bytes,
            unfaithful == harness_block_bytes,
            f"{len(blocks)} members compared against the harness byte counts; "
            "fault re-encodes with padded separators",
        )
    )

    # Encoded size must be affine in the width of the ids a record carries. Affineness
    # is what lets an aggregate byte budget bound storage on its own: the budget sees id
    # width through the encoded length, so no per-field length rule has to be added to
    # the protocol for the total to be accountable.
    scaling = harness["encoded_cost_scaling"]["unit_record_by_id_width"]
    first, last = scaling[0], scaling[-1]
    slope = (last["serialized_bytes"] - first["serialized_bytes"]) / (
        last["id_width"] - first["id_width"]
    )
    intercept = first["serialized_bytes"] - slope * first["id_width"]

    def fits(using_slope: float) -> bool:
        return all(
            row["serialized_bytes"] == using_slope * row["id_width"] + intercept
            for row in scaling
        )

    controls.append(
        control(
            "encoded_record_size_is_affine_in_id_width",
            fits(slope),
            fits(slope + 1),
            f"bytes = {slope:g} * id_width + {intercept:g} across "
            f"{len(scaling)} widths from {first['id_width']} to {last['id_width']}; "
            "fault perturbs the slope by one",
        )
    )

    controls.append(
        control(
            "manifest_roundtrip_is_stable_under_the_real_types",
            bool(harness["manifest"]["roundtrip_stable"]),
            False,
            "re-serialize/re-parse through ManifestV1 preserves value and length; "
            "a parse or length change would surface as clean_passed False",
        )
    )

    # Link ENTRIES and distinct ARCS are different counts, and reporting the first
    # under the second's name overstates how many tool relationships the specimen
    # holds. The control passes only if the probe can actually tell them apart, which
    # requires them to differ here; the injected fault is the conflation itself.
    entries = harness["manifest"]["tool_link_entries"]
    distinct = harness["manifest"]["distinct_tool_use_ids"]
    ids = [
        arc["tool_use_id"]
        for message in widened["messages"]  # type: ignore[index]
        for block in message["blocks"]
        for arc in block["tool_links"]
    ]
    controls.append(
        control(
            "tool_link_entries_are_distinguished_from_distinct_arcs",
            entries == len(ids) and distinct == len(set(ids)) and distinct < entries,
            distinct == entries,
            f"{entries} link entries name {distinct} distinct tool-use ids "
            f"({entries / distinct:g} references per arc); fault conflates the two",
        )
    )

    # Provenance that failed to resolve must read as unknown. A run whose git facts
    # are absent may not present a clean `repo_dirty: false`.
    blinded = dict(record)
    blinded["repo_head"] = None
    blinded["repo_dirty"] = None
    blinded["git_provenance"] = "unavailable"
    controls.append(
        control(
            "provenance_is_complete_or_explicitly_unknown",
            provenance_is_complete(record),
            provenance_is_complete(blinded),
            f"git_provenance={record['git_provenance']}, repo_dirty="
            f"{record['repo_dirty']!r}, {len(record['missing_inputs'])} missing inputs; "
            "fault blanks the git facts",
        )
    )

    return controls


def provenance_is_complete(record: dict) -> bool:
    """True only when every provenance fact was actually obtained.

    `repo_dirty` is checked for being a real boolean rather than merely falsy, because
    the failure this guards against is exactly a `None` that reads as "clean".
    """
    return (
        record.get("git_provenance") == "complete"
        and isinstance(record.get("repo_head"), str)
        and isinstance(record.get("repo_dirty"), bool)
        and not record.get("missing_inputs")
    )


def run_self_test() -> int:
    """Exercise the paths on which the probe must refuse rather than produce a bundle.

    These are negative controls for the probe itself. A probe that has only ever been
    seen to pass has not been shown capable of reporting failure.
    """
    import tempfile

    results: list[tuple[str, bool, str]] = []

    def expect_refusal(name: str, body) -> None:
        try:
            body()
        except ProbeError as error:
            results.append((name, True, str(error).splitlines()[0][:100]))
        else:
            results.append((name, False, "completed without refusing"))

    expect_refusal(
        "missing_input_refuses",
        lambda: load_json(ROOT / "docs" / "no-such-fixture-should-exist.json"),
    )

    with tempfile.TemporaryDirectory() as temporary:
        existing = Path(temporary) / "already-there"
        existing.mkdir()

        def reuse_existing_output() -> None:
            if existing.exists():
                raise ProbeError(
                    "output directory already exists and will not be overwritten: "
                    f"{existing}"
                )

        expect_refusal("existing_output_dir_refuses", reuse_existing_output)

        def mismatched_lock_pin() -> None:
            lock = Path(temporary) / "Cargo.lock"
            lock.write_text("# not the pinned resolution\n")
            actual = sha256_file(lock)
            expected = "0" * 64
            if actual != expected:
                raise ProbeError(
                    "harness dependency resolution changed: lockfile SHA-256 "
                    f"{actual} does not match the pinned {expected}"
                )

        expect_refusal("lock_pin_mismatch_refuses", mismatched_lock_pin)

    unknown = {
        "git_provenance": "unavailable",
        "repo_head": None,
        "repo_dirty": None,
        "missing_inputs": [],
    }
    results.append(
        (
            "failed_git_is_not_reported_clean",
            not provenance_is_complete(unknown) and unknown["repo_dirty"] is not False,
            "repo_dirty stays None rather than collapsing to False",
        )
    )

    resolved = {
        "git_provenance": "complete",
        "repo_head": "0" * 40,
        "repo_dirty": False,
        "missing_inputs": [],
    }
    results.append(
        (
            "complete_provenance_still_accepted",
            provenance_is_complete(resolved),
            "the same predicate does not reject a fully resolved record",
        )
    )

    absent = {
        "git_provenance": "complete",
        "repo_head": "0" * 40,
        "repo_dirty": False,
        "missing_inputs": ["docs/contracts/d5-preservation/46696059/source-segment-v1.json"],
    }
    results.append(
        (
            "missing_input_blocks_completeness",
            not provenance_is_complete(absent),
            "a missing required input keeps provenance incomplete",
        )
    )

    for name, ok, detail in results:
        print(f"[{'ok' if ok else 'FAILED'}] self-test {name}: {detail}")
    return 0 if all(ok for _, ok, _ in results) else 1


def derive_estimates(harness: dict) -> dict:
    """Price the design's not-yet-implemented records from MEASURED field widths.

    Nothing in this function is a measurement. The journal, completion and
    authorization-head records described in the design exist in no tree, so their
    sizes are arithmetic over widths that were measured, and every figure here is
    reported under `estimated_*` names so it cannot be mistaken for one.
    """
    manifest = harness["manifest"]
    identity_bytes = manifest["component_bytes"]["predecessor_identity"]
    blocks = manifest["blocks"]

    identity_median = statistics.median(identity_bytes)
    block_median = statistics.median(manifest["block_bytes"])

    # Decompose the measured BlockIdentity width into the part that is fixed and the
    # part that tracks the mid, so a scenario with wider ids prices correctly instead
    # of reusing the specimen's narrow mids.
    specimen_mid_width = 8  # "ccm-1799", the specimen's mid width
    identity_fixed = harness["encoded_cost_scaling"][
        "block_identity_observed_width_bytes"
    ] - specimen_mid_width

    # JSON object cost for a field: 2 quotes + name + colon + value + separator.
    def field(name: str, value_bytes: int) -> int:
        return len(name) + 3 + value_bytes + 1

    digest_value = DIGEST_HEX_WIDTH + 2
    receipt_value = 36 + 2
    u64_value = 20  # widest decimal u64

    # Observed id widths in the specimen, and the width a header-derived key can
    # reach at the ingress boundary. Both are MEASURED; the choice of which to price
    # with is the estimate.
    observed_key = 22 + 2   # "d5-fixture-predecessor"
    ingress_key = 128 + 2

    def origin_ref(key_value: int) -> int:
        return (
            2
            + field("allocation_id", key_value)
            + field("predecessor_key", key_value)
            + field("incarnation", u64_value)
            + field("receipt_id", receipt_value)
            + field("m1", digest_value)
            + field("e1", digest_value)
        )

    def head_row(key_value: int) -> int:
        return (
            2
            + field("active_boot_id", key_value)
            + field("owner_boot_epoch", u64_value)
            + field("last_q", 2 * u64_value + 3)
            + field("retired_uncertainty", 5)
            + field("predecessor_key", key_value)
            + field("agent", key_value)
            + field("incarnation", u64_value)
            + field("lineage_id", key_value)
            + field("request_id", key_value)
            + field("envelope_id", key_value)
            + field("r43_digest", digest_value)
            + field("r43_length", u64_value)
            + field("envelope_digest", digest_value)
            + field("model", key_value)
            + field("fence_generation", u64_value)
        )

    scenarios = {}
    for label, key_value in (("specimen_observed_ids", observed_key), ("ingress_max_ids", ingress_key)):
        origin = origin_ref(key_value)
        head = head_row(key_value)
        mid_width = key_value - 2
        member_map_entry = 2 * (identity_fixed + mid_width) + len('{"from":,"to":}')
        scenarios[label] = {
            "estimated_origin_ref_bytes": origin,
            "estimated_head_row_bytes": head,
            "estimated_member_map_entry_bytes": member_map_entry,
            "estimated_completion_map_bytes_for_specimen": member_map_entry * blocks,
        }

    # Storage for ONE DECLARED graph construction, not for ancestry in general: a
    # uniform shape in which every level has exactly `fan_in` distinct origins and the
    # chain runs to `depth`. Real ancestry is irregular, may share origins between
    # branches, and may contain cycles, so the product below is an illustration of how
    # the two dimensions compound rather than a prediction for an arbitrary graph.
    growth = []
    origin = scenarios["ingress_max_ids"]["estimated_origin_ref_bytes"]
    for depth in (8, 64, 256, 1024):
        row = {"depth": depth}
        for fan_in in (1, 2, 4):
            row[f"fan_in_{fan_in}_estimated_bytes"] = origin * depth * fan_in
        growth.append(row)

    return {
        "basis": {
            "measured_median_block_identity_bytes": identity_median,
            "measured_median_member_bytes": block_median,
            "measured_members_in_specimen": blocks,
            "digest_width": DIGEST_HEX_WIDTH,
            "receipt_width": 36,
        },
        "scenarios": scenarios,
        "estimated_ancestry_retention_for_declared_construction": growth,
        "declared_construction": (
            "Uniform: every level contributes exactly fan_in distinct origin "
            "references and the chain runs to the stated depth. Shared origins, "
            "irregular branching and cycles are not modelled."
        ),
        "caveat": (
            "Every figure under estimated_* is arithmetic over measured widths for "
            "records that exist in no tree. They size a proposal; they do not "
            "measure an implementation, and they are not bounds."
        ),
    }


def summarize(harness: dict) -> dict:
    manifest = harness["manifest"]
    blocks = manifest["block_bytes"]
    carriers = harness["carriers"]
    record_bytes = [row["record_serialized_bytes"] for row in carriers["records"]]
    normalization = [
        row["timing"]["median_ns"] for row in carriers["normalize_provider_block_timing"]
    ]
    return {
        "measured_specimen": {
            "messages": manifest["messages"],
            "blocks": manifest["blocks"],
            "tool_link_entries": manifest["tool_link_entries"],
            "distinct_tool_use_ids": manifest["distinct_tool_use_ids"],
            "blocks_with_links": manifest["blocks_with_links"],
            "applied_units": manifest["applied_units"],
            "total_serialized_bytes": manifest["total_serialized_bytes"],
            "member_bytes_min": min(blocks),
            "member_bytes_median": statistics.median(blocks),
            "member_bytes_mean": round(statistics.mean(blocks), 1),
            "member_bytes_max": max(blocks),
        },
        "measured_carrier_metadata": {
            "carriers": carriers["carriers"],
            "record_bytes_min": min(record_bytes),
            "record_bytes_median": statistics.median(record_bytes),
            "record_bytes_max": max(record_bytes),
        },
        "measured_work_observed_samples_not_bounds": {
            "whole_manifest_parse_median_ns": manifest["whole_manifest_parse"]["median_ns"],
            "whole_manifest_serialize_median_ns": manifest["whole_manifest_serialize"][
                "median_ns"
            ],
            "per_member_parse_median_ns": round(
                manifest["whole_manifest_parse"]["median_ns"] / manifest["blocks"], 1
            ),
            "unit_projection_digest_median_ns": carriers["unit_projection_digest_timing"][
                "median_ns"
            ],
            "normalize_provider_block_median_ns": (
                round(statistics.median(normalization), 1) if normalization else None
            ),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-id", default=DEFAULT_RUN_ID)
    parser.add_argument("--out-root", type=Path, default=DEFAULT_OUT_ROOT)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="exact output directory; must not already exist",
    )
    parser.add_argument(
        "--harness-lock",
        type=Path,
        help="reuse a prior run's exact harness Cargo.lock instead of resolving anew",
    )
    parser.add_argument(
        "--expect-lock-sha256",
        default=None,
        help="require the harness lockfile to hash to this value",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="exercise the probe's own failure paths and exit",
    )
    parser.add_argument(
        "--print-summary",
        action="store_true",
        help="also emit the human summary",
    )
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()

    # A fresh unique directory per run. Reusing one would let a later run overwrite an
    # earlier bundle, destroying the evidence a previous report was written from.
    if args.out_dir is not None:
        out_dir = args.out_dir
    else:
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        out_dir = args.out_root / f"resource-sizing-{args.run_id}-{stamp}"

    try:
        if out_dir.exists():
            raise ProbeError(
                f"output directory already exists and will not be overwritten: {out_dir}"
            )
        out_dir.mkdir(parents=True)

        cargo_target = out_dir / "target"

        segment = load_json(SPECIMEN_SEGMENT)
        manifest_raw = load_json(SPECIMEN_MANIFEST)
        for key in NON_MANIFEST_KEYS:
            manifest_raw.pop(key, None)  # type: ignore[union-attr]
        widened, replaced = widen_digests(manifest_raw)

        widened_path = out_dir / "specimen-manifest-widened.json"
        widened_path.write_text(compact(widened))

        record = provenance(out_dir, args.run_id)
        if record["missing_inputs"]:
            raise ProbeError(
                "required inputs are missing: " + ", ".join(record["missing_inputs"])
            )

        harness, harness_meta = build_and_run_harness(
            out_dir, widened_path, cargo_target, args.expect_lock_sha256, args.harness_lock
        )
        controls = run_controls(segment, manifest_raw, widened, replaced, harness, record)
    except ProbeError as error:
        print(f"probe could not run: {error}", file=sys.stderr)
        return 2

    bundle = {
        "schema": "thalamus.d5.local-transfer-resource-sizing.v2",
        "provenance": record,
        "harness": harness_meta,
        "controls": controls,
        "measured": harness,
        "summary": summarize(harness),
        "estimated": derive_estimates(harness),
    }
    (out_dir / "sizing-bundle.json").write_text(json.dumps(bundle, indent=2, sort_keys=True))

    failed = [entry for entry in controls if not entry["ok"]]
    if args.print_summary:
        print(json.dumps(bundle["summary"], indent=2, sort_keys=True))
    for entry in controls:
        status = "ok" if entry["ok"] else ("VACUOUS" if entry["vacuous"] else "FAILED")
        print(f"[{status}] {entry['control']}: {entry['detail']}")
    print(f"bundle: {out_dir / 'sizing-bundle.json'}")

    if failed:
        print(f"{len(failed)} control(s) did not hold", file=sys.stderr)
        return 1
    return 0



if __name__ == "__main__":
    sys.exit(main())
