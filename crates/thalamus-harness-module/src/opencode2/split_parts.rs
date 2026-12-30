pub(crate) use thalamus_harness_runner::runner::import::opencode_rows::hydrate;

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
