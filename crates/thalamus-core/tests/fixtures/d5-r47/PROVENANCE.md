# R47a DTO Amendment Fixture Provenance

## Source Reference
- **Upstream Source Fixture (Redeem Vectors):** `~/.local/share/cortexkit/thalamus/verification/r47-owner-04be8f2e/oracle/tests/fixtures/d5-specimen/redeem-vectors-v1.json`
  - SHA-256: `fbfe54ac08b3464165f4e65d025843b838929366ca6c7ee6a1a9f25172f5a116`
  - Size: 193,549 bytes (193.5 KB)
- **Upstream Source Fixture (Capacity Estimate Vectors):** `~/.local/share/cortexkit/thalamus/verification/r47-owner-04be8f2e/oracle/tests/fixtures/d5-specimen/capacity-estimate-vectors-v1.json`
  - SHA-256: `69b94a9ff67100131f42309628ec5f8ffd1c3b0fbc7352cdf021c0159d8a96b2`
  - Size: 1,958,425 bytes (~2 MB)
- **Owner Commit:** `04be8f2e2504989db6406bf3829822db39de5f10`
- **Owner Acceptance:** `docs/reviews/d5-r47-owner-input-acceptance.md`
- **Core Baseline Commit:** `10b8dcf6a1f64f207c7bf5add11629e9008c542a`

## Overview
This compact specimen (~98 KB) contains sanitized, committed golden wire vectors extracted from the verified owner R47/R48 fixture specimens. Instead of vendoring the full 2MB capacity fixture or copying unneeded state-machine metadata, it extracts wire bytes only with distinct source pointers, content hashes, and deduplicated payload storage.

## Vendored Contents
1. **Golden Wire Cases (`vectors`):**
   - `V35`: New lineage adoption vector. Wire response carries `"lineage_adopted_from": "33333333-4444-4555-8666-777777777777"` with `existing: false`.
   - `V39`: Existing redeemed vector. Wire response has `existing: true` and omits `lineage_adopted_from` (absent on wire). Contains pre-amendment core serialization baseline hash for exact byte parity verification.
   - `V42`: Capacity upload adoption vector. Wire response carries `"lineage_adopted_from": "33333333-4444-4555-8666-777777777777"` with `existing: false`.

2. **Legacy Pinned Responses (`legacy_expected_bytes`):**
   - Vectors `V01` through `V20`: Base64-encoded golden `LineageResponse` wire envelopes pinning absent-field byte parity and backwards-compatible decoding across historical variants. Includes exact pre-amendment core serialization baseline hashes.

3. **Negative Vectors (`negative_vectors`):**
   - `N01_lineage_adopted_from_null`: Pinned response wire bytes carrying `"lineage_adopted_from": null`. Proves that present null is rejected by the DTO decoder.

4. **Previously Rejected 14 Responses (`rejected_14_responses`):**
   - The 14 response envelopes and bare `RedeemResult` results across sequence steps `S01`–`S06` and vectors `V35`/`V42` that previously failed decoding due to the absent `lineage_adopted_from` field, now decoding cleanly.

5. **Self-Contained 108 Typed Matrix (`matrix_108` & `payloads`):**
   - All 108 sequence steps, vector envelopes, legacy responses, and upload-authorization requests from the R47/R48 test matrix. Payloads are deduplicated into a 60-entry SHA-256-keyed map.
   - Includes `C11_invalid_model` control proving empty `ModelId` fails typed client request decoding while its refusal response envelope decodes as `LineageResponse`.

## Pre-Amendment Core Serialization Baselines
To verify absent-byte parity without relying on field-absence checks alone or falsely assuming owner wire key ordering equals core encoder ordering:
- Baselines were generated from the pre-amendment core types at `10b8dcf`.
- `serde_json::to_vec(&response)` on deserialized V39 and legacy V01–V20 produces byte sequences whose SHA-256 hashes match the pre-amendment core baseline byte-for-byte.
- Omitting `skip_serializing_if` causes serialization of `None` as `null`, immediately failing this exact byte parity check.

## Semantics Enforced
- `lineage_adopted_from` exists ONLY on `RedeemResult::Redeemed`.
- Absent field is permitted on wire and omitted on serialization (`skip_serializing_if = "Option::is_none"`).
- Present null is rejected by serde (`deserialize_present_option`).
- Non-empty validated `LineageId` is enforced.
- Unknown fields are rejected (`deny_unknown_fields` retained).
- `ScopeResult` is unchanged (carrying `lineage_adopted_from` on `ScopeResult` is refused).
