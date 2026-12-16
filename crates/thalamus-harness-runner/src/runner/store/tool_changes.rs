//! Durable `tool_changed` controls, separate from the event log older builds read.

use super::*;

impl Tx<'_> {
    /// Append the control only from the transaction that settled the call. The stored
    /// provider is the one selected by the plan for that dispatch, even if the plan
    /// was replaced while the call was out.
    pub(crate) fn record_tool_change(
        &mut self,
        key: &str,
        outcome: &Value,
        enabled: impl FnOnce(&str) -> bool,
    ) -> rusqlite::Result<()> {
        // A schema change under the same major is reported too, so the owner can refresh
        // the definition at once (llm-runner 0.10.37 §10.2): one control per refused call,
        // with the refusal's pins. The session's owner coalesces repeats when it refreshes.
        if outcome["outcome"] != "provider_error"
            || !matches!(
                outcome["code"].as_str(),
                Some("tool_major_changed" | "tool_schema_changed")
            )
        {
            return Ok(());
        }
        let detail = &outcome["detail"];
        let (Some(tool), Some(expected), Some(current)) = (
            detail["tool"].as_str(),
            detail["expected"].as_str(),
            detail["current"].as_str(),
        ) else {
            return Ok(());
        };
        if !self.entry_harness()?.as_deref().is_some_and(enabled) {
            return Ok(());
        }
        let (provider, routed, called, pin): (String, bool, String, Option<String>) = self
            .tx
            .query_row(
            "SELECT provider, COALESCE(json_extract(tool_route,'$.remote'),0), tool, schema_pin \
             FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        if outcome["code"] == "tool_schema_changed"
            && !(tool == called && pin.as_deref().is_some_and(|pin| pins_match(expected, pin)))
        {
            // A schema refusal that names another tool, or a pin this call didn't carry,
            // is recorded as the call's error and raises nothing.
            return Ok(());
        }
        if routed {
            // The target refused the pin, but the default provider's catalog did not change.
            return Ok(());
        }
        let event = serde_json::json!({"event": {
            "type": "tool_changed", "provider": provider, "tool": tool,
            "expected": expected, "current": current,
        }});
        // Extend the current event batch rather than reserving its successor. An older
        // writer sees only the legacy log, so it can still allocate the next wal_seq
        // without reusing our position or overtaking a control that already committed.
        let (wal_seq, sub_index) = self
            .tx
            .query_row(
                "SELECT wal_seq,sub_index FROM harness_runner_subscribe_event \
                 WHERE session_ref=?1 ORDER BY wal_seq DESC,sub_index DESC LIMIT 1",
                [self.session_ref],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?
            .unwrap_or((0, -1));
        self.extra_control_appended |= self.tx.execute(
            "INSERT INTO harness_runner_tool_change(session_ref,call_key,wal_seq,sub_index,event) \
             VALUES (?1,?2,?3,?4,?5) ON CONFLICT(session_ref,call_key) DO NOTHING",
            params![
                self.session_ref,
                key,
                wal_seq,
                sub_index + 1,
                encode(&event)?
            ],
        )? == 1;
        Ok(())
    }
}

/// Whether a schema refusal's `expected` names the pin the call carried: the full pin,
/// or the bare schema digest inside it (`tp1:<tool>:<schema_digest>:<semantics>` and
/// `tp2:<tool>:<schema_digest>:<major>`; the tool is percent-encoded, so `:` only
/// separates fields). Providers may spell either.
fn pins_match(expected: &str, pin: &str) -> bool {
    expected == pin || pin.split(':').nth(2) == Some(expected)
}

#[cfg(test)]
mod tests {
    use super::pins_match;

    #[test]
    fn a_schema_refusal_matches_the_full_pin_or_its_digest() {
        let pin = "tp1:bash:3082b5b766:1";
        assert!(pins_match(pin, pin));
        assert!(pins_match("3082b5b766", pin));
        assert!(!pins_match("bash", pin));
        assert!(!pins_match("tp1", pin));
        assert!(!pins_match("1", pin));
        assert!(!pins_match("0000", pin));
    }
}
