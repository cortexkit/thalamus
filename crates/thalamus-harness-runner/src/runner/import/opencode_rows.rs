use serde::Deserialize;
use serde_json::value::RawValue;

/// Fill a split message's empty content array with `session_part.data` in ordinal order.
/// Keep the original byte offsets and spelling of every field outside the array.
pub fn hydrate(message: &str, part_rows: &[String]) -> Result<String, crate::Error> {
    hydrate_parts(message, part_rows, false)
}

/// A live row can have stored parts followed by an inline tail, for example during
/// conversion from inline storage. The import continues to require an empty inline
/// array before adding the parts, just as it did before reading live rows.
pub(in crate::runner) fn hydrate_with_inline(
    message: &str,
    part_rows: &[String],
) -> Result<String, crate::Error> {
    hydrate_parts(message, part_rows, true)
}

fn hydrate_parts(
    message: &str,
    part_rows: &[String],
    allow_inline: bool,
) -> Result<String, crate::Error> {
    if part_rows.is_empty() {
        return Ok(message.to_owned());
    }

    #[derive(Deserialize)]
    struct Split<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }

    let split: Split<'_> = serde_json::from_str(message)?;
    let content = split.content.get();
    if !allow_inline && content != "[]" {
        return Err("a split OpenCode message must have an empty inline content array".into());
    }
    let tail = if allow_inline {
        content
            .strip_prefix('[')
            .and_then(|array| array.strip_suffix(']'))
            .ok_or("OpenCode inline content is not an array")?
            .trim()
    } else {
        ""
    };

    let start = content.as_ptr() as usize - message.as_ptr() as usize;
    let (before, after) = message.split_at(start + 1);
    let mut envelope = String::with_capacity(message.len());
    envelope.push_str(before);
    for (ordinal, part) in part_rows.iter().enumerate() {
        if !serde_json::from_str::<&RawValue>(part)?
            .get()
            .starts_with('{')
        {
            return Err("an OpenCode part must be a JSON object".into());
        }
        if ordinal > 0 {
            envelope.push(',');
        }
        envelope.push_str(part);
    }
    if !tail.is_empty() {
        envelope.push(',');
        envelope.push_str(tail);
    }
    envelope.push_str(&after[content.len() - 2..]);
    Ok(envelope)
}
