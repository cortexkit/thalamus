//! What changes on a send that goes to its host once more, or that starts a run of its own
//! after all: its delivery id, its run and what is kept of its text. The caller writes it.
use super::{short, SendRecord};

/// Return an ordered steer that was chosen for a run, but whose row never reached the
/// host, to the queue: the next boundary chooses its mode again. It gets back the run
/// id it was accepted with, and a fresh delivery id, so the host reserves new native
/// ids for it then: ids reserved now would sort its row before that later run's input.
/// The caller retires the old delivery's receipt and copies its uploads.
pub(in crate::runner) fn requeue_ordered_steer(send: &mut SendRecord, session_ref: &str) {
    let order = send.ordered.as_mut().expect("an ordered send");
    order.landed_as = None;
    order.promoted = false;
    order.staged = false;
    order.offered = false;
    order.requeued += 1;
    send.delivery.clear();
    send.run_id = format!(
        "run_{}",
        short(&format!("{session_ref}:{}:{}", send.lineage, send.send_id))
    );
    let stem = send
        .delivery_id
        .strip_suffix(":join")
        .or_else(|| send.delivery_id.strip_suffix(":start"))
        .unwrap_or(&send.delivery_id);
    let stem = stem
        .rsplit_once(":r")
        .filter(|(_, count)| count.parse::<u32>().is_ok())
        .map_or(stem, |(stem, _)| stem);
    send.delivery_id = format!("{stem}:r{}:start", order.requeued);
}

const ABORTED_START_SUFFIX: &str = ":again:start";

pub(in crate::runner) fn replays_aborted_start(send: &SendRecord) -> bool {
    send.redelivered && send.delivery_id.ends_with(ABORTED_START_SUFFIX)
}

/// Make `send`, whose run its host stopped at the start before any model request reached
/// the provider (`Host::redelivers_aborted_start`), the start of a new run: it gets a new
/// run id and a fresh delivery id, so the host takes it as a prompt of its own, and its
/// delivery status starts over, following the new delivery's landing. Answers the delivery
/// id it had, whose uploads go with it. `prompt` is its text, which the earlier delivery's
/// receipt holds.
pub fn redeliver_aborted(send: &mut SendRecord, session_ref: &str, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    let stem = earlier
        .strip_suffix(":join")
        .or_else(|| earlier.strip_suffix(":start"))
        .unwrap_or(&earlier);
    // A send goes again only once, so these name the one new delivery and run.
    send.delivery_id = format!("{stem}{ABORTED_START_SUFFIX}");
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:again",
            send.lineage, send.send_id
        ))
    );
    send.delivered = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    // It starts the new run, whatever joined the old one.
    if send.delivery == "steer" {
        send.delivery = "queue".into();
    }
    earlier
}

/// Give `send`, a send starting its own run whose last delivery provably never reached its
/// host, a new delivery id for its next hand-over, with `prompt`, its text, kept on the
/// send until the ledger holds it again. Its run stays as it is, still pending. Answers
/// the delivery id it had, whose uploads go with it. Each hand-over gets an id of its own,
/// so the ledger's record of every earlier one stays as it was.
pub(in crate::runner) fn hand_over_again(send: &mut SendRecord, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    let stem = earlier.strip_suffix(":start").unwrap_or(&earlier);
    let stem = match stem.rsplit_once(":again") {
        Some((base, "")) => format!("{base}:again2"),
        Some((base, number)) => match number.parse::<u64>() {
            Ok(number) => format!("{base}:again{}", number + 1),
            Err(_) => format!("{stem}:again"),
        },
        None => format!("{stem}:again"),
    };
    send.delivery_id = format!("{stem}:start");
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    earlier
}

/// Make `send`, a steer its host was handed for a run that was stopped before the host
/// took it in, and which the host now runs as a turn of its own, the start of a new run:
/// it gets a new run id and starts that run as an ordinary prompt does. Its delivery stays
/// the one already handed over, which lands on the new run, so nothing is sent again.
pub(in crate::runner) fn start_untaken_steer(send: &mut SendRecord, session_ref: &str) {
    // A send is handed over once, so this names the one run it can start this way.
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:untaken",
            send.lineage, send.send_id
        ))
    );
    send.delivery = "queue".into();
    // Its delivery status follows the hand-over's landing, now on the new run.
    send.delivered = None;
    if let Some(order) = send.ordered.as_mut() {
        order.landed_as = Some(cortexkit_role_llm_runner::delivery_order::Mode::IdleStart);
    }
}

/// The stem `delivery_id` was made from: without its `:join` or `:start` ending.
fn delivery_stem(delivery_id: &str) -> &str {
    delivery_id
        .strip_suffix(":join")
        .or_else(|| delivery_id.strip_suffix(":start"))
        .unwrap_or(delivery_id)
}

/// Make `send`, a steer handed over for a run that has since ended, whose host provably
/// never took it in (a host that ended with the steer still waiting in its inbox, which
/// the next host withdrew: `held_ends`), the start of a run of its own, as a message that
/// arrives after its turn has ended starts a turn of its own. It gets a new run id and a
/// fresh delivery id, goes as a prompt (`queue`), never into a tool result or another
/// run, and keeps `prompt`, its text, until the ledger holds it again. Answers the delivery
/// id it had, whose uploads go with it. The caller writes its run.
pub(in crate::runner) fn start_withdrawn_steer(
    send: &mut SendRecord,
    session_ref: &str,
    prompt: String,
) -> String {
    let earlier = send.delivery_id.clone();
    send.delivery_id = format!("{}:withdrawn:start", delivery_stem(&earlier));
    // A steer is withdrawn this way once: as a prompt of its own run, a second proven
    // failure reads `not_delivered`, as for any prompt handed over again.
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:withdrawn",
            send.lineage, send.send_id
        ))
    );
    send.delivery = "queue".into();
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    if let Some(order) = send.ordered.as_mut() {
        order.landed_as = Some(cortexkit_role_llm_runner::delivery_order::Mode::IdleStart);
        order.staged = false;
    }
    earlier
}

/// Give `send`, a steer handed over for a run that is still waiting to start, whose host
/// provably never took it in (as for [`start_withdrawn_steer`]), a fresh delivery id under
/// which it is handed over again, still joining that run, with `prompt`, its text. Answers
/// the delivery id it had, whose uploads go with it.
pub(in crate::runner) fn rejoin_withdrawn_steer(send: &mut SendRecord, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    send.delivery_id = format!("{}:withdrawn:join", delivery_stem(&earlier));
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    if let Some(order) = send.ordered.as_mut() {
        order.staged = false;
    }
    earlier
}
