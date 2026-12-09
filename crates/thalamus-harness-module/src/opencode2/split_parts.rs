use serde::Deserialize;
use serde_json::value::RawValue;

/// Build an import envelope from the message object (including its `id` and `type`)
/// and the `session_part.data` values in ordinal order.
// Used by the import install path once it is wired to read the source database.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn hydrate(message: &str, part_rows: &[String]) -> Result<String, crate::Error> {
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
    if content != "[]" {
        return Err("a split OpenCode message must have an empty inline content array".into());
    }

    // OpenCode leaves the content key in place when splitting. Fill its empty array
    // at the original byte offset to keep the order and spelling of the stored fields.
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
    envelope.push_str(after);
    Ok(envelope)
}

#[cfg(test)]
mod tests {
    use super::hydrate;
    use crate::agent_streams::records::record;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Capture {
        info: String,
        session_message: Vec<Message>,
        session_part: Vec<Part>,
    }

    #[derive(Deserialize)]
    struct Message {
        id: String,
        #[serde(rename = "type")]
        kind: String,
        data: String,
    }

    #[derive(Deserialize)]
    struct Part {
        message_id: String,
        ordinal: usize,
        call_id: Option<String>,
        data: String,
    }

    #[test]
    fn stock_split_parts_match_the_inline_agent_move_envelope_byte_for_byte() {
        let inline: Capture =
            serde_json::from_str(include_str!("testdata/split_parts/inline.json")).unwrap();
        let split: Capture =
            serde_json::from_str(include_str!("testdata/split_parts/split.json")).unwrap();
        assert!(inline.session_part.is_empty());
        assert_eq!(split.session_part.len(), 4);
        assert_eq!(
            split
                .session_part
                .iter()
                .filter_map(|row| row.call_id.as_deref())
                .collect::<Vec<_>>(),
            ["call_fixture_read"]
        );

        let inline_messages: Vec<_> = inline
            .session_message
            .iter()
            .map(|row| String::from_utf8(record(&row.id, &row.kind, &row.data)).unwrap())
            .collect();
        let split_messages: Vec<_> = split
            .session_message
            .iter()
            .map(|row| {
                let message = String::from_utf8(record(&row.id, &row.kind, &row.data)).unwrap();
                let parts: Vec<_> = split
                    .session_part
                    .iter()
                    .filter(|part| part.message_id == row.id)
                    .enumerate()
                    .map(|(ordinal, part)| {
                        assert_eq!(ordinal, part.ordinal);
                        part.data.clone()
                    })
                    .collect();
                hydrate(&message, &parts).unwrap()
            })
            .collect();

        assert_eq!(split_messages, inline_messages, "hydrated message bytes");
        assert_eq!(split.info, inline.info);
    }
}
