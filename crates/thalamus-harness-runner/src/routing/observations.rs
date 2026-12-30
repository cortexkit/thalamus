//! Sending what the runner reports to routing, in the order it was stored.
use super::*;

/// How routing took one observation.
enum Sent {
    /// Routing has it: it answered, possibly that it already had it.
    Delivered { duplicate: bool },
    /// Routing itself refused it: its code and the field it named (`detail.field`).
    Refused { code: String, field: Option<String> },
    /// Routing, or the daemon in front of it, is away: the daemon's code (see
    /// [`daemon_refusal`]), or the call got no answer (`unreachable`) or none in time
    /// (`timeout`). Also when routing itself says that it can't take the observation yet, as
    /// it does in its first seconds.
    Away(String),
    /// There is no usable acknowledgement; try again without holding up other rows.
    NoAcknowledgement,
    /// Sending it again would meet the same answer: why, as its row is parked under.
    Park(String),
}

impl Sent {
    fn of(result: Result<Result<Value, CallFailure>, tokio::time::error::Elapsed>) -> Self {
        match result {
            Ok(Ok(answer)) if answer["observation"].is_object() => Self::Delivered {
                duplicate: answer["observation"]["duplicate"] == true,
            },
            Ok(Ok(_)) | Ok(Err(CallFailure::Unreadable)) => Self::NoAcknowledgement,
            Ok(Err(CallFailure::Refused(refusal))) => match refusal["code"].as_str() {
                Some(code)
                    if code == NOT_READY
                        || retry_class(code, &refusal["detail"]) != RetryClass::Permanent =>
                {
                    Self::Away(code.to_owned())
                }
                Some(code) => Self::Refused {
                    code: code.to_owned(),
                    field: refusal["detail"]["field"].as_str().map(str::to_owned),
                },
                // A refusal that names no code isn't routing's: nothing answered.
                None => Self::Away("unreachable".to_owned()),
            },
            Ok(Err(CallFailure::Daemon(refusal))) => match refusal["code"].as_str() {
                Some(code) => match daemon_refusal(code) {
                    DaemonRefusal::Away => Self::Away(code.to_owned()),
                    DaemonRefusal::Park => {
                        Self::Park(format!("{}:{code}", parked_for::DAEMON_REFUSED))
                    }
                },
                None => Self::Away("unreachable".to_owned()),
            },
            Ok(Err(CallFailure::Unreachable | CallFailure::ScopeEnded)) => {
                Self::Away("unreachable".to_owned())
            }
            Ok(Err(CallFailure::ScopeUnavailable)) => Self::Away("scope_unavailable".to_owned()),
            Err(_) => Self::Away("timeout".to_owned()),
        }
    }
}

/// Sends the outbox's observations to routing one at a time, in the order they were
/// stored, each bounded by [`TIMEOUT`], and deletes each once routing has it or itself
/// refused it. While routing is away the same observation is sent again after a pause
/// ([`pause`]), to routing's module as discovered again, and none behind it is tried.
/// An observation that would meet the same answer again, or that can't be read back,
/// is parked and sending moves on. Once a stop has set a drain deadline, nothing is
/// sent past it, and the task ends when the outbox has nothing left to send or the
/// deadline passes: what is unsent stays in the outbox.
pub(super) async fn send_observations(
    transport: Arc<dyn Provider>,
    counters: Arc<Counters>,
    outbox: Arc<outbox::Outbox>,
    mut stopping: tokio::sync::watch::Receiver<DrainDeadline>,
) {
    let counters = &counters.observations;
    // The last pause taken, while sends keep failing to reach anyone.
    let mut backoff = None;
    // Whether the last send found routing away.
    let mut away = false;
    // Whether routing's module is to be discovered again before the next send: routing
    // was away, and may be back reinstalled or under another id.
    let mut rediscover = false;
    // The routing module found by the last such discovery, which every row goes to from
    // then on; until one, each row goes to the module that admitted it.
    let mut target: Option<String> = None;
    // While a backlog of more than [`PACE_ABOVE`] waits, at most one observation every
    // 10 ms: routing applies each through its account writer, and a backlog sent at once
    // would queue every account question behind it.
    let mut pace = tokio::time::interval(Duration::from_millis(10));
    pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Run scopes a scoped send reached nothing under while the same observation reached
    // routing without it: later observations under those scopes go out unscoped at once,
    // so a backlog of a freed session's observations costs one failed send, not one each.
    let mut gone_scopes: Vec<Arc<thalamus_harness_support::management::SessionScope>> = Vec::new();
    loop {
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let row = match outbox.storage(|outbox| outbox.next()).await {
            Ok(Next::Send(row)) => row,
            Ok(Next::Done) => return,
            Ok(Next::Wait(retry)) => {
                tokio::select! {
                    () = outbox.stored() => continue,
                    () = async {
                        match retry {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    } => continue,
                    () = drain_deadline(&mut stopping) => return,
                }
            }
            Err(error) => {
                tracing::warn!(target: "routing", %error, "could not read the routing observation outbox; trying again");
                if !pause(&mut backoff, &mut stopping).await {
                    return;
                }
                continue;
            }
        };
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let observation = &row.observation;
        if row.reply_retry_expired(outbox.now_ms()) {
            let expired = row.clone();
            match outbox.storage(move |outbox| outbox.remove(&expired)).await {
                Ok(()) => {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, kind = %observation.kind,
                        "account observation lost after a day without a usable acknowledgement");
                }
                Err(error) => {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, %error,
                        "could not remove an expired account observation; trying again");
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                }
            }
            continue;
        }
        if row.unreadable {
            // Sent as it reads back it would be some other observation, or none: it is
            // kept as stored instead.
            counters.parked.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "routing", seq = row.seq, event_id = %observation.event_id, reason = parked_for::UNREADABLE_ROW, "an account observation in the outbox could not be read back; parked until the next start, not sent");
            let seq = row.seq;
            if let Err(error) = outbox
                .storage(move |outbox| outbox.park(&row, parked_for::UNREADABLE_ROW))
                .await
            {
                tracing::warn!(target: "routing", seq, %error, "could not park an unreadable account observation; the next start reads it again");
            }
            continue;
        }
        if observation.kind == account_release::KIND {
            if !account_release::deliver(
                transport.as_ref(),
                &outbox,
                row,
                &mut backoff,
                &mut stopping,
            )
            .await
            {
                return;
            }
            continue;
        }
        let stream_row = row.clone();
        let stream = outbox
            .storage(move |outbox| {
                Ok(outbox.stream_deadline(&stream_row).map(|until| {
                    (
                        until,
                        outbox.delivery_changes(),
                        outbox.delivery(&stream_row),
                    )
                }))
            })
            .await
            .unwrap_or_default();
        if let Some((until, mut changed, delivery)) = stream {
            // Routing reads the stream itself, too. The same observation sent directly is a
            // duplicate for it.
            // Keep the durable row until the bus acknowledges it; an unavailable bus
            // or a bounded wait must still fall back to the existing direct sender.
            // Subscribe before reading the persisted result so an acknowledgement
            // between the read and the wait cannot be missed.
            match delivery {
                Ok(crate::fact_events::Delivery::Acknowledged) => {
                    let acked = row.clone();
                    if let Err(error) = outbox.storage(move |outbox| outbox.remove(&acked)).await {
                        tracing::warn!(target: "routing", event_id = %observation.event_id, %error, "could not remove a bus-acknowledged observation; the next start sends it directly");
                    }
                    continue;
                }
                Ok(crate::fact_events::Delivery::Pending)
                    if tokio::time::Instant::now() < until =>
                {
                    tokio::select! {
                        () = async {
                            if let Some(changed) = changed.as_mut() {
                                let _ = changed.changed().await;
                            }
                        } => continue,
                        () = tokio::time::sleep_until(until) => continue,
                        () = drain_deadline(&mut stopping) => return,
                    }
                }
                _ => {
                    tracing::info!(target: "routing", event_id = %observation.event_id, reason = "bus publish unacknowledged or unavailable", "routing observation falls back to direct delivery");
                }
            }
        }
        if rediscover {
            let found = tokio::select! {
                biased;
                found = tokio::time::timeout(TIMEOUT, transport.discover()) => found,
                () = drain_deadline(&mut stopping) => return,
            };
            match found {
                Ok(Ok(module)) => {
                    target = Some(module);
                    rediscover = false;
                }
                // No routing module can be named yet: routing is still away.
                Ok(Err(_)) | Err(_) => {
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                    continue;
                }
            }
        }
        let module = target.as_deref().unwrap_or(&observation.module);
        if outbox.held() > PACE_ABOVE && stopping.borrow().is_none() {
            pace.tick().await;
        }
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let scope = row
            .scope
            .as_ref()
            .filter(|scope| !gone_scopes.iter().any(|gone| gone == *scope));
        let result = tokio::select! {
            // A send that finished is taken as answered even when the deadline has just
            // passed. One the deadline cut short stays in the outbox: routing may have it,
            // and sending it again at the next start is answered as a duplicate.
            biased;
            result = tokio::time::timeout(
                TIMEOUT,
                call(transport.as_ref(), scope.map(|scope| &**scope), module, "route.account_observe", observation.params.clone()),
            ) => result,
            () = drain_deadline(&mut stopping) => return,
        };
        // The scope is what failed when no connection opens under it, or the daemon refuses
        // the call for a reason that names the scope. It isn't when routing itself answered.
        let answered = matches!(&result, Ok(Err(CallFailure::Refused(_))));
        let mut sent = Sent::of(result);
        // An observation needs no run scope: routing matches it to its admission by id.
        // The run's scope can be gone by the time it is sent (a provider's child session
        // freed after its run), and a scoped send that can't be carried would then hold
        // every observation behind it. So a scoped send that reaches nothing is tried once
        // more without the scope; if routing is away for that send too, the row waits as
        // any other.
        if let Some(scope) = scope.filter(|_| !answered && matches!(sent, Sent::Away(_))) {
            let unscoped = tokio::select! {
                biased;
                result = tokio::time::timeout(
                    TIMEOUT,
                    call(transport.as_ref(), None, module, "route.account_observe", observation.params.clone()),
                ) => result,
                () = drain_deadline(&mut stopping) => return,
            };
            let retried = Sent::of(unscoped);
            if !matches!(retried, Sent::Away(_)) {
                tracing::warn!(target: "routing", event_id = %observation.event_id, kind = %observation.kind,
                    "an account observation couldn't be sent under its run's scope; sent without it");
                gone_scopes.push(scope.clone());
                if gone_scopes.len() > 256 {
                    gone_scopes.remove(0);
                }
            }
            sent = retried;
        }
        if !matches!(sent, Sent::Away(_)) {
            backoff = None;
        }
        if away && matches!(sent, Sent::Delivered { .. } | Sent::Refused { .. }) {
            away = false;
            tracing::info!(target: "routing", %module, held = outbox.held(), "routing answers again; sending the account observations that waited");
        }
        let settle_row = row.clone();
        let admission_id = observation.params["admission_id"].as_str();
        let settled = match sent {
            Sent::Away(reason) => {
                counters.away.fetch_add(1, Ordering::Relaxed);
                if observation.params["terminal_reason"] == "not_sent" {
                    tracing::warn!(target: "routing", %module, admission_id, %reason, "could not return an unused account admission; the outbox will retry");
                }
                if !away {
                    away = true;
                    tracing::info!(target: "routing", %module, event_id = %observation.event_id, %reason, held = outbox.held(), "routing is away; account observations wait in the outbox");
                }
                rediscover = true;
                if !pause(&mut backoff, &mut stopping).await {
                    return;
                }
                continue;
            }
            Sent::Delivered { duplicate } => {
                counters.sent.fetch_add(1, Ordering::Relaxed);
                if duplicate {
                    counters.duplicate.fetch_add(1, Ordering::Relaxed);
                }
                // One line per observation routing took, so what routing was told about
                // a request, and when, can be read here without asking routing's owner.
                tracing::info!(target: "routing", event_id = %observation.event_id, kind = %observation.kind, duplicate, "account observation delivered");
                outbox
                    .storage(move |outbox| outbox.remove(&settle_row))
                    .await
            }
            Sent::Refused { code, field } => {
                counters.refused.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", %module, event_id = %observation.event_id, admission_id, kind = %observation.kind, reason = %code, field = field.as_deref().unwrap_or(""), "account observation failed; not retried");
                outbox
                    .storage(move |outbox| outbox.remove(&settle_row))
                    .await
            }
            Sent::NoAcknowledgement => {
                if let Err(error) = outbox
                    .storage(move |outbox| outbox.defer_reply(&settle_row))
                    .await
                {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, %error,
                        "could not schedule an account observation's next try; trying again");
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                } else {
                    counters.parked.fetch_add(1, Ordering::Relaxed);
                }
                continue;
            }
            Sent::Park(reason) => {
                counters.parked.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", %module, event_id = %observation.event_id, admission_id, kind = %observation.kind, %reason, "account observation would meet the same answer again; parked until the next start");
                outbox
                    .storage(move |outbox| outbox.park(&settle_row, &reason))
                    .await
            }
        };
        if let Err(error) = settled {
            tracing::warn!(target: "routing", event_id = %observation.event_id, %error, "could not record an account observation's answer in the outbox; the next start sends it again");
        }
    }
}
