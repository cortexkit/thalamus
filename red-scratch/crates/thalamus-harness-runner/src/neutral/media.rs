//! Media facts from stored payloads, without decoding image pixels.

use cortexkit_role_compaction::part::FileMedia;
use serde_json::Value;

use crate::runner::descriptor::{base64_bytes, data_url, image_dimensions};

/// A Messages API message's media blocks in their stored order, with their
/// original content indices. Enumerate these results to obtain `media:N`
/// locators. URL and inline carriers both occupy a position.
pub(crate) fn anthropic_media_blocks(message: &Value) -> impl Iterator<Item = (usize, &Value)> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, block)| anthropic_media_block(block))
}

pub(crate) fn anthropic_media_block(block: &Value) -> bool {
    matches!(block["type"].as_str(), Some("image" | "document"))
}

/// Backfill only data the host stores. Remote URLs and provider file IDs don't
/// give the runner either a byte count or a header to inspect.
pub(super) fn describe(media: &mut FileMedia, data: Option<&str>) {
    let Some(bytes) = data.and_then(decode) else {
        return;
    };
    media.size = Some(bytes.len() as u64);
    if media.is_image() {
        if let Some((width, height)) = dimensions(&bytes) {
            media.width = Some(width);
            media.height = Some(height);
        }
    }
}

pub fn decode(data: &str) -> Option<Vec<u8>> {
    if data.starts_with("data:") {
        data_url(data).map(|(_, bytes)| bytes)
    } else {
        base64_bytes(data)
    }
}

pub fn dimensions(bytes: &[u8]) -> Option<(u64, u64)> {
    image_dimensions(bytes)
        .or_else(|| jpeg_dimensions(bytes))
        .or_else(|| webp_dimensions(bytes))
        .filter(|&(w, h)| w > 0 && h > 0)
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(u64, u64)> {
    let mut rest = bytes.strip_prefix(&[0xff, 0xd8])?;
    loop {
        rest = rest.strip_prefix(&[0xff])?;
        while let Some(next) = rest.strip_prefix(&[0xff]) {
            rest = next;
        }
        let (&marker, payload) = rest.split_first()?;
        match marker {
            // End of image or start of compressed scan data: no frame header found.
            0xd9 | 0xda | 0 => return None,
            0x01 | 0xd0..=0xd7 => {
                rest = payload;
                continue;
            }
            _ => {}
        }
        let len = u16::from_be_bytes(payload.get(..2)?.try_into().ok()?) as usize;
        if len < 2 {
            return None;
        }
        let segment = payload.get(..len)?;
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
            let height = u16::from_be_bytes(segment.get(3..5)?.try_into().ok()?);
            let width = u16::from_be_bytes(segment.get(5..7)?.try_into().ok()?);
            return Some((width.into(), height.into()));
        }
        rest = &payload[len..];
    }
}

fn webp_dimensions(bytes: &[u8]) -> Option<(u64, u64)> {
    if !bytes.starts_with(b"RIFF") || bytes.get(8..12)? != b"WEBP" {
        return None;
    }
    let length = u32::from_le_bytes(bytes.get(16..20)?.try_into().ok()?);
    let data = bytes.get(20..)?;
    match bytes.get(12..16)? {
        b"VP8X" if length >= 10 => {
            let px = |at| {
                Some(
                    1 + u64::from(u32::from_le_bytes([
                        *data.get(at)?,
                        *data.get(at + 1)?,
                        *data.get(at + 2)?,
                        0,
                    ])),
                )
            };
            Some((px(4)?, px(7)?))
        }
        b"VP8L" if length >= 5 && data.first() == Some(&0x2f) => {
            let bits = u32::from_le_bytes(data.get(1..5)?.try_into().ok()?);
            Some((
                1 + u64::from(bits & 0x3fff),
                1 + u64::from((bits >> 14) & 0x3fff),
            ))
        }
        b"VP8 " if length >= 10 && data.get(3..6)? == [0x9d, 0x01, 0x2a] => {
            let width = u16::from_le_bytes(data.get(6..8)?.try_into().ok()?) & 0x3fff;
            let height = u16::from_le_bytes(data.get(8..10)?.try_into().ok()?) & 0x3fff;
            Some((width.into(), height.into()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_media_limit_samples_use_the_contract_digests_and_notes() {
        use cortexkit_role_compaction::media::{render_media_note, MediaNoteReason};
        use cortexkit_role_compaction::{
            part::body_digest,
            read::{entry_digest, Entry},
            ride::{RideAnswer, RideRequest},
            setup::SetupRequest,
        };
        use serde_json::Value;

        macro_rules! sample {
            ($file:literal) => {
                include_str!(concat!(
                    "../../../thalamus-harness-module/test-vectors/compaction-media-limits-0.5.3/",
                    $file
                ))
            };
        }
        let decode = |body: &str| serde_json::from_str::<Value>(body).unwrap();
        for sample in [
            sample!("setup-media-limits-request.json"),
            sample!("setup-media-count-request.json"),
        ] {
            let setup: SetupRequest =
                serde_json::from_value(decode(sample)["params"].clone()).unwrap();
            assert!(setup.rules.media.unwrap().count.is_some());
        }
        for sample in [
            sample!("ride-media-model-change-request.json"),
            sample!("ride-media-over-limit-request.json"),
        ] {
            let ride: RideRequest =
                serde_json::from_value(decode(sample)["params"].clone()).unwrap();
            assert_eq!(
                ride.has(cortexkit_role_compaction::ride::RideCause::MediaOverLimit),
                ride.media_over.is_some()
            );
        }
        let answer: RideAnswer =
            serde_json::from_str(sample!("ride-media-over-limit-answer.json")).unwrap();
        assert!(matches!(answer, RideAnswer::Nothing));

        for sample in [
            sample!("validation-media.json"),
            sample!("validation-media-over.json"),
        ] {
            for case in decode(sample).as_array().unwrap() {
                let request = &case["request"];
                let params = request["params"].clone();
                let error = if request["method"] == "compaction.setup" {
                    serde_json::from_value::<SetupRequest>(params).unwrap_err()
                } else {
                    serde_json::from_value::<RideRequest>(params).unwrap_err()
                };
                assert!(
                    error
                        .to_string()
                        .contains(case["refusal"]["message"].as_str().unwrap()),
                    "{error}"
                );
            }
        }

        let checksum = decode(sample!("checksum-media-backfill.json"));
        let before: Entry = serde_json::from_value(checksum["before"].clone()).unwrap();
        let after: Entry = serde_json::from_value(checksum["after"].clone()).unwrap();
        assert_eq!(before.parts[0], after.parts[0]);
        assert_ne!(before.parts[1].digest, after.parts[1].digest);
        assert_ne!(before.digest, after.digest);
        for entry in [&before, &after] {
            assert_eq!(
                entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts),
                entry.digest
            );
            for part in &entry.parts {
                assert_eq!(body_digest(part.seal.clone(), &part.body), part.digest);
            }
        }
        for note in decode(sample!("media-notes.json")).as_array().unwrap() {
            let hash = note["sha256"].as_str().unwrap();
            let sha =
                std::array::from_fn(|i| u8::from_str_radix(&hash[2 * i..2 * i + 2], 16).unwrap());
            let reason: MediaNoteReason = serde_json::from_value(note["reason"].clone()).unwrap();
            let rendered = render_media_note(
                note["mime"].as_str().unwrap(),
                note["size"].as_u64().unwrap(),
                &sha,
                reason,
            );
            assert_eq!(rendered, note["note"].as_str().unwrap());
        }
    }

    #[test]
    fn media_dimensions_come_from_headers_only() {
        let png = b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR\0\0\0\x02\0\0\0\x03";
        let gif = b"GIF89a\x02\0\x03\0";
        let jpeg = b"\xff\xd8\xff\xe0\0\x04\xff\xc2\xff\xff\xc2\0\x08\x08\0\x03\0\x02\x01";
        let webp_lossy = b"RIFF\x16\0\0\0WEBPVP8 \x0a\0\0\0\0\0\0\x9d\x01\x2a\x02\0\x03\0";
        let webp_lossless = b"RIFF\x12\0\0\0WEBPVP8L\x05\0\0\0\x2f\x01\x80\0\0";
        let webp_extended = b"RIFF\x16\0\0\0WEBPVP8X\x0a\0\0\0\0\0\0\0\x01\0\0\x02\0\0";
        for header in [
            png.as_slice(),
            gif,
            jpeg,
            webp_lossy,
            webp_lossless,
            webp_extended,
        ] {
            assert_eq!(dimensions(header), Some((2, 3)), "{header:?}");
            assert_eq!(dimensions(&header[..header.len() - 1]), None, "{header:?}");
        }
        assert_eq!(dimensions(b"\xff\xd8\xff\xe0\0\x01"), None);
    }
}
