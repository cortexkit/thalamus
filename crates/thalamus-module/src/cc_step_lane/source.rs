//! Compare source identity without conflating it with the current wire layout.

use serde::Deserialize;
use serde_json::value::RawValue;

/// Claude Code wraps scalar text in one block to attach cache_control, then
/// unwraps it when a later message carries that directive. After the codec strips
/// cache_control, this wrapper alone is identity-neutral. Unknown block members,
/// multiple blocks and every other message byte still distinguish sources.
pub(super) fn same_source(left: &[u8], right: &[u8]) -> bool {
    left == right
        || scalar_identity(left)
            .zip(scalar_identity(right))
            .is_some_and(|(left, right)| left == right)
}

fn scalar_identity(bytes: &[u8]) -> Option<Vec<u8>> {
    #[derive(Deserialize)]
    struct Message<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    let message: Message<'_> = serde_json::from_slice(bytes).ok()?;
    let content = message.content.get();
    if content.starts_with('"') {
        return Some(bytes.to_vec());
    }
    let blocks: Vec<&RawValue> = serde_json::from_str(content).ok()?;
    let [block] = blocks.as_slice() else {
        return None;
    };
    let fields: std::collections::BTreeMap<&str, &RawValue> =
        serde_json::from_str(block.get()).ok()?;
    if fields.len() != 2 || fields.get("type")?.get() != "\"text\"" {
        return None;
    }
    let text = fields.get("text")?.get();
    if !text.starts_with('"') {
        return None;
    }
    let start = content.as_ptr() as usize - bytes.as_ptr() as usize;
    let mut identity = bytes[..start].to_vec();
    identity.extend_from_slice(text.as_bytes());
    identity.extend_from_slice(&bytes[start + content.len()..]);
    Some(identity)
}

#[cfg(test)]
mod tests {
    use super::same_source;

    #[test]
    fn only_the_single_text_wrapper_is_identity_neutral() {
        let scalar = br#"{"role":"system","content":"same","extra":1e+2}"#;
        let block = br#"{"role":"system","content":[{"type":"text","text":"same"}],"extra":1e+2}"#;
        assert!(same_source(scalar, block));
        for changed in [
            br#"{"role":"system","content":[{"type":"text","text":"edited"}],"extra":1e+2}"#.as_slice(),
            br#"{"role":"system","content":[{"type":"text","text":"same","unknown":1}],"extra":1e+2}"#,
            br#"{"role":"system","content":[{"type":"text","text":"same"},{"type":"text","text":""}],"extra":1e+2}"#,
            br#"{"role":"user","content":[{"type":"text","text":"same"}],"extra":1e+2}"#,
            br#"{"role":"system","content":[{"type":"text","text":"same"}],"extra":100}"#,
        ] {
            assert!(!same_source(scalar, changed));
        }
    }
}
