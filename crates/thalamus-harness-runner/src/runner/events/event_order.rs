//! The order in which one write's events of ending and starting runs go out.
use super::*;

pub(super) fn ends_before_starts(events: &mut Vec<Value>, superseded: &[(String, String, String)]) {
    // Two sends can land in one pass. Each needs its own start before its end,
    // and a turn that ended before the next start must not finish after it.
    for (earlier, successor, _) in superseded {
        let Some(end) = events
            .iter()
            .position(|event| event["event"] == "run_ended" && event["run_id"] == earlier.as_str())
        else {
            continue;
        };
        let Some(start) = events[..end].iter().position(|event| {
            event["run_id"] == successor.as_str() || event["ref"] == successor.as_str()
        }) else {
            continue;
        };
        if events[start..end]
            .iter()
            .any(|event| event["event"] == "run_started" && event["run_id"] == earlier.as_str())
        {
            continue;
        }
        let ending = events.remove(end);
        events.insert(start, ending);
    }
    let started: BTreeSet<String> = events
        .iter()
        .filter(|event| event["event"] == "run_started")
        .filter_map(|event| event["run_id"].as_str().map(str::to_owned))
        .collect();
    let about_started = |event: &Value| {
        [&event["run_id"], &event["ref"]]
            .into_iter()
            .any(|id| id.as_str().is_some_and(|id| started.contains(id)))
    };
    let Some(first) = events.iter().position(about_started) else {
        return;
    };
    let earlier_end = |event: &Value| event["event"] == "run_ended" && !about_started(event);
    if !events[first..].iter().any(earlier_end) {
        return;
    }
    let tail = events.split_off(first);
    let (ends, rest): (Vec<Value>, Vec<Value>) = tail.into_iter().partition(earlier_end);
    events.extend(ends);
    events.extend(rest);
}
