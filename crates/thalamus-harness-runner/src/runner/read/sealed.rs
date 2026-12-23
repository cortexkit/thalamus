//! Bind original tool identities from the verified archive page for this read.
//! Only messages after the archive boundary may use the current host's keys.
use super::{Entry, Refusal};
use cortexkit_role_llm_runner::display::DisplayRow;
use std::collections::BTreeMap;

pub(crate) struct Call {
    pub id: String,
    pub name: String,
    pub original: Option<Original>,
}

pub(crate) struct Original {
    pub key: String,
    pub carrier: String,
    pub provider: Option<String>,
    pub pin: Option<String>,
}

pub(crate) struct Page {
    pub reference: String,
    /// The last archived ordinal, taken from the receipt, not the last key on this page.
    pub sealed_through: u64,
    pub rows: BTreeMap<u64, (String, Vec<Call>)>,
}

tokio::task_local! {pub(crate) static PAGE: Page;}

fn mismatch() -> Refusal {
    Refusal::transient("archived tool identities do not match the stored message")
}

fn with_row(
    reference: &str,
    ordinal: u64,
    mid: &str,
    f: impl FnOnce(&[Call]) -> Result<(), Refusal>,
) -> Result<(), Refusal> {
    PAGE.try_with(|page| {
        if page.reference != reference {
            return Err(mismatch());
        }
        if ordinal > page.sealed_through {
            return if page.rows.contains_key(&ordinal) {
                Err(mismatch())
            } else {
                Ok(())
            };
        }
        // An empty call list is evidence that the row had no calls. A missing
        // row says nothing, and falling back could use another call's identity.
        let (expected, calls) = page.rows.get(&ordinal).ok_or_else(mismatch)?;
        if mid != expected {
            return Err(mismatch());
        }
        f(calls)
    })
    .unwrap_or(Ok(()))
}

// A model may repeat the same id in a later reply. The slot is constrained by
// the authenticated ordinal, logical message id and the whole ordered call list.
pub(super) fn bind_read(reference: &str, entry: &mut Entry<'_>) -> Result<(), Refusal> {
    with_row(reference, entry.ordinal, entry.mid, |calls| {
        if calls.len() != entry.tool_calls.len()
            || (!entry.tool_times.is_empty() && calls.len() != entry.tool_times.len())
        {
            return Err(mismatch());
        }
        for (i, (known, attr)) in calls.iter().zip(&mut entry.tool_calls).enumerate() {
            if attr.tool_call_id != known.id || attr.indeterminate {
                return Err(mismatch());
            }
            let saved = known.original.as_ref();
            attr.call_key = saved.map(|s| s.key.clone());
            attr.call_carrier = saved
                .filter(|s| s.carrier != crate::MODULE_ID)
                .map(|s| s.carrier.clone());
            attr.dispatched_to = saved.and_then(|s| s.provider.clone());
            attr.tool_route = None;
            if let Some(slot) = entry.tool_times.get_mut(i) {
                let time = &mut slot.time;
                if time.tool_call_id != known.id
                    || time.name.as_ref().is_some_and(|n| n != &known.name)
                {
                    return Err(mismatch());
                }
                time.call_key.clone_from(&attr.call_key);
                time.call_carrier.clone_from(&attr.call_carrier);
                time.schema_pin = saved.and_then(|s| s.pin.clone());
                time.started_at = None;
                time.finished_at = None;
            }
        }
        Ok(())
    })
}

pub(in crate::runner) fn bind_display(
    reference: &str,
    entry: &Entry<'_>,
    row: &mut DisplayRow,
) -> Result<(), Refusal> {
    with_row(reference, entry.ordinal, entry.mid, |calls| {
        let mut shown = row.tool_calls_mut();
        for (known, attr) in calls.iter().zip(&entry.tool_calls) {
            let part = shown.next().ok_or_else(mismatch)?;
            if part.tool_call_id != known.id || part.name != known.name {
                return Err(mismatch());
            }
            part.call_key.clone_from(&attr.call_key);
            part.call_carrier.clone_from(&attr.call_carrier);
            part.schema_pin = known.original.as_ref().and_then(|s| s.pin.clone());
            part.started_at = None;
            part.finished_at = None;
        }
        if shown.next().is_some() {
            return Err(mismatch());
        }
        Ok(())
    })
}
