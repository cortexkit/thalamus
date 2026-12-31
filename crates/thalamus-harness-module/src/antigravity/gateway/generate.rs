use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_llm_runner::run::RunError;
use hyper::header::{CONTENT_TYPE, RETRY_AFTER};
use hyper::{Response, StatusCode};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::super::{prompt_text, resume};
use super::kept::Keeping;
use super::payer::Attempt;
use super::provider_error::{self, NoAnswer, Outcome};
use super::services::{AttemptTimes, CREDENTIAL_ROTATED, LOGIN_LOST};
use super::stream::{EarlyEnd, Told};
use super::{
    intake, request, run_limits, stream, upload, Account, AccountReport, Body, ForwardCall,
    ModelRequest, Receipt, ReceiptRead, Refusal, Registration, RequestClass, State, VaultReport,
};
use crate::runner::host_retry::{RetryScheduled, RetryTime};

const PROVIDER: &str = "google";
const PLANE: &str = "antigravity";
/// The code a request held for a person's message is refused with, once the agent's turn is
/// over. The agent doesn't ask again after a 400; normally it closed the request already.
pub(super) const RUN_STEERED: &str = "RUN_STEERED";
/// The code the request after a run's last allowed model step (`stop_when.max_steps`) is
/// refused with, once the agent's turn is over.
const MAX_STEPS_REACHED: &str = "RUN_STEPS_REACHED";
/// The code the request after a run's `submit_result` is refused with.
const RUN_COMPLETED: &str = "RUN_COMPLETED";
/// The code of a step whose newly picked model the runner took back itself.
pub(in crate::antigravity) const MODEL_TAKEN_BACK: &str = "model_change_failed";
/// How long this gateway waits before each further try of a request that Google couldn't
/// answer, when Google names no time itself. After the last one the run ends.
const PAUSES: [u32; 8] = [2, 4, 8, 16, 30, 30, 30, 30];
/// How many of them the first step of a newly picked model gets: the run has another model
/// that can go on.
const TRIAL_PAUSES: usize = 3;
/// The least it waits even if Google names a shorter time.
const SHORTEST_PAUSE: Duration = Duration::from_millis(200);
/// A run ends rather than wait longer than this for Google.
const LONGEST_PAUSE: Duration = Duration::from_secs(120);
/// How long routing is told to leave an account alone whose rate limit names no time, from
/// when the refusal came.
pub(super) const BACKOFF_UNNAMED: Duration = Duration::from_secs(5);
/// The longest a chat's title may take to begin.
const TITLE_WAIT: Duration = Duration::from_secs(30);
const MAX_ERROR_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(super) struct RunAccount {
    on: OnModel,
    /// What the run had on the model before a newly picked one, until that one answered.
    earlier: Option<OnModel>,
    /// How often the run's model changed.
    changes: u32,
    terminal: Option<Refusal>,
    /// Set for the first step of a newly picked model: what would end the run is kept here
    /// first, with whether Google did nothing for the step.
    trial: Option<Option<(Refusal, bool)>>,
}

/// The account of a run's requests on one model.
#[derive(Default)]
struct OnModel {
    route_id: String,
    /// The change that brought the model, counted from 1, or 0 for the run's first one.
    change: u32,
    choice: Option<Account>,
    spend_admission: Option<String>,
    /// The limit that took the run's account away. It stays until a request is served: the
    /// agent can give up on a held request and send it again.
    limit: Option<Limit>,
    /// How many limits the run has met. Each account after one is asked for, and reported
    /// about, under an id of its own, so that a late report can't be taken for the new one.
    limits: u32,
    /// How often the run's request was tried again since Google last answered one. The agent
    /// can close a request that waits and send it anew; the count goes on.
    tries: u32,
}

struct Limit {
    status: StatusCode,
    resets_at_ms: Option<u64>,
    refused: Vec<Account>,
}

impl RunAccount {
    /// The next request goes to `route_id`. An account is chosen for one model.
    fn turn_to(&mut self, route_id: &str) {
        if self.on.route_id == route_id {
            return;
        }
        if self.on.route_id.is_empty() {
            route_id.clone_into(&mut self.on.route_id);
            return;
        }
        let next = match self.earlier.take() {
            Some(earlier) if earlier.route_id == route_id => earlier,
            _ => {
                self.changes += 1;
                OnModel {
                    route_id: route_id.to_owned(),
                    change: self.changes,
                    ..OnModel::default()
                }
            }
        };
        self.earlier = Some(std::mem::replace(&mut self.on, next));
    }

    /// `refusal` ends the run, or the trial of a newly picked model. `unspent`: Google did
    /// nothing for the request.
    fn ends(&mut self, registration: &Registration, refusal: &Refusal, unspent: bool) {
        if let Some(kept) = &mut self.trial {
            *kept = Some((refusal.clone(), unspent));
            return;
        }
        self.terminal = Some(refusal.clone());
        registration.terminal.send_replace(Some(refusal.error()));
    }
}

impl OnModel {
    fn request_id(&self, run_id: &str) -> String {
        if let Some(admission) = &self.spend_admission {
            return admission.clone();
        }
        let id = match self.change {
            0 => run_id.to_owned(),
            change => format!("{run_id}:model-{change}"),
        };
        match self.limits {
            0 => id,
            limits => format!("{id}:limit-{limits}"),
        }
    }

    fn limited(&mut self, status: StatusCode, resets_at_ms: Option<u64>) {
        let refused = self.choice.take();
        self.limits += 1;
        let limit = self.limit.get_or_insert_with(|| Limit {
            status,
            resets_at_ms,
            refused: Vec::new(),
        });
        (limit.status, limit.resets_at_ms) = (status, resets_at_ms);
        limit.refused.extend(refused);
    }
}

/// Serve one request of the agent's, `bytes` long as it came. What it is refused with is
/// remembered until a later request is answered: the agent can end its turn on a refusal
/// without a word of it, and the run then ends with this.
pub(super) async fn serve(
    state: &State,
    registration: &Registration,
    request: ModelRequest,
    bytes: usize,
    user_agent: Option<&hyper::header::HeaderValue>,
) -> Result<Response<Body>, Refusal> {
    let title = request::classify(&request.body) == RequestClass::Title;
    let answer = answer(state, registration, request, bytes, user_agent).await;
    if let Err(refusal) = &answer {
        // These end the agent's turn on purpose, and the run knows why.
        let meant = [RUN_COMPLETED, MAX_STEPS_REACHED, RUN_STEERED].contains(&refusal.code);
        if !title && !meant {
            registration.unanswered.set(refusal.error());
        }
    }
    answer
}

async fn answer(
    state: &State,
    registration: &Registration,
    mut request: ModelRequest,
    bytes: usize,
    user_agent: Option<&hyper::header::HeaderValue>,
) -> Result<Response<Body>, Refusal> {
    let deps = &state.deps;
    let session = &registration.session;
    prompt_text::restore_request(&mut request.body);
    // Before anything looks at the request: the model never learns that a restart cut the
    // turn, and what goes out is the request that was cut.
    if resume::mentions(&request.body) {
        let left_out = deps.render.left_out(session).await.map_err(|why| {
            tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
                "a request was refused: what a restart left behind in it can't be told");
            unread()
        })?;
        resume::strip(&mut request.body, &left_out);
    }
    let mut class = request::classify(&request.body);
    if class == RequestClass::Checkpoint {
        match deps.render.checkpoint_answer(session, &request.body).await {
            Ok(request::Checkpoint::Answer(answer)) => {
                tracing::info!(target: "antigravity", session = %session.session_ref,
                    "answered the agent's own checkpoint request without calling the upstream");
                return Ok(stream::answer(&answer));
            }
            Ok(request::Checkpoint::Planner) => class = RequestClass::Planner,
            Ok(request::Checkpoint::Forward) => {}
            Err(error) => {
                registration
                    .terminal
                    .send_replace(Some(super::history::run_error()));
                return Err(error);
            }
        }
    }
    if class == RequestClass::Planner
        && deps
            .render
            .hold_submit_request(session, &request.body)
            .await
    {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            RUN_COMPLETED,
            "the run ended with submit_result",
        ));
    }
    if class == RequestClass::Planner && deps.render.hold_at_step_limit(session).await {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            MAX_STEPS_REACHED,
            "the run made its last allowed model step",
        ));
    }
    // Before anything counts the request: no step, no account, no spend and no billing row.
    if class == RequestClass::Planner && deps.render.hold_for_steer(session, &request.body).await {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            RUN_STEERED,
            "a message waits to go in before this request",
        ));
    }
    if class == RequestClass::Planner {
        deps.render.hold_before_restart(session).await;
        check_live(registration)?;
    }
    // Everything about the step follows its model: what it can read, its account and limits.
    let mut model = models_of(state, session, class).await?;
    loop {
        let on = model.as_ref().map(|model| model.of(session));
        let on = on.as_ref().unwrap_or(session);
        request.model.clone_from(&on.run.route_id);
        if !model.as_ref().is_some_and(|model| model.trial) {
            return exchange(
                state,
                registration,
                on,
                request,
                class,
                bytes,
                user_agent,
                false,
            )
            .await;
        }
        let answer = exchange(
            state,
            registration,
            on,
            request.clone(),
            class,
            bytes,
            user_agent,
            true,
        )
        .await;
        let refusal = match answer {
            Ok(answer) => return Ok(answer),
            Err(refusal) => refusal,
        };
        let mut run = registration.account.lock().await;
        let ended = run.trial.take().flatten();
        let unspent = ended.as_ref().is_some_and(|(_, unspent)| *unspent);
        if ended.is_none() && refusal.code != MODEL_TAKEN_BACK {
            // The agent asks again.
            return Err(refusal);
        }
        let error = unspent.then(|| refusal.error());
        if !deps.models.refused(session, error.as_ref()).await {
            if let Some((refusal, unspent)) = ended {
                run.ends(registration, &refusal, unspent);
            }
            return Err(refusal);
        }
        drop(run);
        tracing::info!(target: "antigravity", session = %session.session_ref, code = refusal.code,
            "the picked model didn't take its first step; the step goes out on the earlier model");
        model = models_of(state, session, class).await?;
    }
}

/// What the request goes out on ([`super::step_model`]).
async fn models_of(
    state: &State,
    session: &super::Session,
    class: RequestClass,
) -> Result<Option<super::step_model::StepModel>, Refusal> {
    let step = class == RequestClass::Planner;
    state.deps.models.of_request(session, step).await
}

/// Send one request of the agent's to the model of `session`, and answer with Google's.
/// `trial`: the request is the first step of a newly picked model.
#[allow(clippy::too_many_arguments)]
async fn exchange(
    state: &State,
    registration: &Registration,
    session: &super::Session,
    request: ModelRequest,
    class: RequestClass,
    bytes: usize,
    user_agent: Option<&hyper::header::HeaderValue>,
    trial: bool,
) -> Result<Response<Body>, Refusal> {
    let deps = &state.deps;
    let digest = format!("{:x}", Sha256::digest(request.body["contents"].to_string()));
    let rendered = match deps.render.render(request, class, session).await {
        Ok(rendered) => rendered,
        Err(refusal) => {
            // The agent doesn't end a turn whose request was refused: end it here, so the
            // run ends with the refusal's reason rather than waiting on the agent.
            let ending = match refusal.code {
                super::system::REFUSAL_STATUS => Some(super::system::run_error()),
                super::history::COMPACTION_UNAVAILABLE | super::history::COMPACTION_REFUSED => {
                    Some(super::history::run_error())
                }
                super::history::pictures::MEDIA_TOO_LARGE => {
                    refusal.run_error.clone().map(|error| *error)
                }
                _ => None,
            };
            if let Some(error) = ending {
                if trial {
                    let mut run = registration.account.lock().await;
                    run.trial = Some(Some((refusal.clone().ending_run(error), true)));
                } else {
                    registration.terminal.send_replace(Some(error));
                }
            }
            return Err(refusal);
        }
    };
    if rendered.model != session.run.route_id || !rendered.body.is_object() {
        return Err(Refusal::invalid(
            "the renderer returned an invalid request for this run",
        ));
    }
    let managed = rendered.reported_prompt_cap.is_some();
    // The agent sends its whole history until it writes a checkpoint of its own, which it does
    // by the usage it reads. A history too large to go on with has to look like a full context
    // to it, whatever Google counted: pictures are many bytes and few tokens, and under a view
    // the agent never hears of its real size.
    let told = match rendered.reported_prompt_cap {
        _ if bytes > intake::bulky(managed) && class == RequestClass::Planner => {
            tracing::info!(target: "antigravity", session = %session.session_ref, bytes,
                "the agent's request has grown large; it is told to write a checkpoint");
            Told::AtLeast(super::history::REPORTED_TO_COMPACT)
        }
        Some(cap) => Told::AtMost(cap),
        None => Told::AsCounted,
    };
    // Shared, not copied: the request is kept for forks as it is sent.
    let mut body = Arc::new(rendered.body);
    let generation = if class == RequestClass::Planner {
        deps.render.forwarding(session).await
    } else {
        None
    };

    // Keep selection and terminal account refusals in the same lane. Concurrent side
    // requests must not pick a second account or retry one just refused for this run.
    let mut run = registration.account.lock().await;
    check_live(registration)?;
    if let Some(refusal) = &run.terminal {
        return Err(refusal.clone());
    }
    run.trial = trial.then_some(None);
    run.turn_to(&session.run.route_id);
    let mut account = choose(state, registration, session, &mut run).await?;
    if class == RequestClass::Planner {
        limit_output(state, session, &mut body).await?;
    }
    // The run's own requests carry its temperature. The request that is kept for a question
    // about the chat goes without it.
    // Claude takes none while it thinks; Google's own models do.
    let takes = !(rendered.model.contains("claude") && run_limits::thinks(&body));
    let temperature = if class == RequestClass::Planner && takes {
        let asked = deps.render.temperature(session).await;
        asked.map_err(|why| record_unread(session, &why))?
    } else {
        None
    };
    let mut receipt = receipt(state, &account, ReceiptRead::Current)
        .await
        .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
    let mut refreshed = false;
    // Whether the request took its step in the chat, and whether the host knows it went out.
    let mut tried = false;
    let mut recorded = false;
    let mut reread_receipt = false;
    let mut account_already_sent = false;
    // The renderer caps what it reports exactly when the chat has a compaction provider.
    let mut keeping = Keeping::new(managed);
    loop {
        check_live(registration)?;
        if account_already_sent && !deps.routing.may_reuse(session, PROVIDER, &account) {
            account = choose(state, registration, session, &mut run).await?;
            if class == RequestClass::Planner {
                limit_output(state, session, &mut body).await?;
            }
            receipt = self::receipt(state, &account, ReceiptRead::Current)
                .await
                .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
            refreshed = false;
        }
        let admission_id = if class == RequestClass::Planner {
            let cleared = deps.spend.check(session, &digest, &account).await?;
            if let Some(next) = cleared.account {
                if account != next {
                    receipt = self::receipt(state, &next, ReceiptRead::Current)
                        .await
                        .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                    refreshed = false;
                    reread_receipt = false;
                    run.on.choice = Some(next.clone());
                    account = next;
                }
                run.on.spend_admission.clone_from(&cleared.admission_id);
            }
            cleared.admission_id
        } else {
            None
        };
        if class == RequestClass::Planner {
            // A restart doesn't wait for a request that itself waits for an account or a limit.
            // So it can have begun meanwhile, and would cut the answer.
            deps.render.hold_before_restart(session).await;
        }
        check_live(registration)?;
        let mut attempt = Attempt::new(deps.payer.clone(), session, &account, class, admission_id);
        let started_at_ms = crate::now().0;
        account_already_sent = true;
        if class == RequestClass::Planner {
            keeping.sending(state, session, started_at_ms);
        }
        let wire = super::tools::provider_request(&body);
        let warmed = temperature.map(|temperature| {
            let mut body = Value::clone(&wire);
            run_limits::set_temperature(&mut body, temperature);
            body
        });
        let send = deps.forward.send(ForwardCall {
            session_ref: &session.session_ref,
            project: &receipt.project,
            route_id: &rendered.model,
            body: warmed.as_ref().unwrap_or(&wire),
            account: &account,
            record_version: receipt.record_version,
            user_agent,
            retry: tried,
            fresh: refreshed,
            catalog: super::CatalogGate {
                check: &*deps.catalog,
                session,
            },
        });
        // The run's account is held meanwhile, so the chat's own request would wait for a
        // title that Google is slow with.
        let limit = if class == RequestClass::Title {
            TITLE_WAIT
        } else {
            Duration::MAX
        };
        let response = tokio::time::timeout(limit, send)
            .await
            .unwrap_or_else(|_| Err(upload::silent()));
        let times = AttemptTimes {
            started_at_ms,
            observed_at_ms: crate::now().0,
        };
        let response = match response {
            Err(refusal) if refusal.code == CREDENTIAL_ROTATED => {
                // The token changed before any upstream call. Pair it with a new
                // receipt rather than sending or reporting against the old version.
                attempt.not_sent();
                if reread_receipt {
                    return Err(refusal);
                }
                check_live(registration)?;
                receipt = self::receipt(state, &account, ReceiptRead::Fresh)
                    .await
                    .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                reread_receipt = true;
                continue;
            }
            Err(refusal) if refusal.code == super::services::CATALOG_WITHDRAWN => {
                // The agent doesn't end a turn whose request was refused, and it may ask
                // again: every later request of the run gets this answer.
                attempt.not_sent();
                run.ends(registration, &refusal, true);
                return Err(refusal);
            }
            Err(refusal) if [upload::NO_WAY, LOGIN_LOST].contains(&refusal.code) => {
                // Google got nothing of it, and another try would meet the same certificate, the
                // same answer of the proxy or the same vault without the login.
                attempt.not_sent();
                return Err(end_run(registration, &mut run, class, refusal, true));
            }
            Err(refusal) => {
                let Some(failure) = NoAnswer::of(&refusal) else {
                    // Refused on this computer, before any connection.
                    attempt.not_sent();
                    return Err(refusal);
                };
                let was_sent = upload::was_sent(&refusal);
                if was_sent {
                    // Google may have worked on it. What that cost isn't known, and the billing
                    // row says so.
                    drop(attempt);
                } else {
                    attempt.not_sent();
                }
                tried = true;
                let pause = failure
                    .again()
                    .then(|| run.pause(class, None, state.second))
                    .flatten();
                match pause {
                    Some(pause) => {
                        wait(state, registration, &run, pause, None).await?;
                    }
                    None => return Err(end_run(registration, &mut run, class, refusal, !was_sent)),
                }
                continue;
            }
            Ok(response) => response,
        };
        if let Some(generation) = generation.filter(|_| !recorded) {
            deps.render.forwarded(session, generation, &body).await;
        }
        keeping.answered(state, session, &body, user_agent, &account, generation);
        (tried, recorded) = (true, true);
        reread_receipt = false;
        let status = response.status();
        if status.is_success() {
            let is_sse = response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| {
                    value
                        .split(';')
                        .next()
                        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
                });
            if !is_sse {
                let refusal = Refusal::new(
                    StatusCode::BAD_GATEWAY,
                    "UNAVAILABLE",
                    "Google's answer wasn't one of a model.",
                );
                return Err(end_run(registration, &mut run, class, refusal, false));
            }
            if run.trial.take().is_some() {
                // Before anything of the answer reaches a reader.
                deps.models.answered(session).await;
            }
            run.earlier = None;
            attempt.accept(response.headers());
            run.on.limit = None;
            run.on.tries = 0;
            deps.routing
                .report(
                    session,
                    &account,
                    &run.on.request_id(&session.run.run_id),
                    AccountReport::Served,
                    times,
                )
                .await;
            let early_end = {
                let session = session.session_ref.clone();
                let answered = std::time::Instant::now();
                move |end: EarlyEnd| match end {
                    EarlyEnd::MadeUpMessage => tracing::warn!(target: "antigravity", %session,
                        "a reply went on with a made-up message from the other side; it ends before that"),
                    EarlyEnd::BrokeOff(error) => {
                        let after_ms = answered.elapsed().as_millis() as u64;
                        tracing::warn!(target: "antigravity", %session, after_ms,
                            %error, cause = error.source().map(tracing::field::display),
                            "Google's reply broke off; the agent asks again");
                    }
                }
            };
            let mut kept = keeping.answering();
            let mut ending = Ending::new(registration, class);
            let mut answer_check = rendered.answer_check_users.clone().map(|users| {
                (
                    deps.payer.clone(),
                    session.session_ref.clone(),
                    session.run.run_id.clone(),
                    users,
                )
            });
            let observe = move |value: &Value, finish| {
                if let Some(response) = value["responseId"].as_str() {
                    if let Some((payer, reference, run, users)) = answer_check.take() {
                        payer.answer_check_reply(&reference, &run, response, users);
                    }
                }
                ending.observe(value, finish);
                attempt.observe(value, finish);
                if let Some(kept) = &mut kept {
                    kept.observe(value, finish);
                }
            };
            let keeps_cut = class == RequestClass::Planner;
            let body = stream::relay(response.into_body(), told, keeps_cut, observe, early_end);
            return Ok(Response::builder()
                .header(CONTENT_TYPE, "text/event-stream")
                .body(body)
                .expect("valid stream response"));
        }

        let named = retry_after(&response);
        drop(attempt);
        let answer = super::native_forward::collect(response, MAX_ERROR_BYTES).await;
        // Why Google refused stands in the body. One that broke off says nothing for good, so
        // the request goes out again, as often as after Google's own trouble.
        let outcome = match &answer {
            None if status != StatusCode::UNAUTHORIZED => Outcome::Unavailable,
            read => provider_error::classify(status, read.as_deref().unwrap_or_default()),
        };
        let answer = answer.unwrap_or_default();
        let named = named.or_else(|| provider_error::retry_delay(&answer));
        match outcome {
            Outcome::Exhausted { resets_at_ms } => {
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.on.request_id(&session.run.run_id),
                        AccountReport::Exhausted { resets_at_ms },
                        times,
                    )
                    .await;
                // The agent has seen nothing of a reply, so the same request can go out
                // again on the account routing continues the run with.
                run.on.limited(status, resets_at_ms);
                account = choose(state, registration, session, &mut run).await?;
                if class == RequestClass::Planner {
                    limit_output(state, session, &mut body).await?;
                }
                receipt = self::receipt(state, &account, ReceiptRead::Current)
                    .await
                    .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                refreshed = false;
                account_already_sent = false;
                run.on.tries = 0;
            }
            Outcome::TransientBackoff | Outcome::Unavailable => {
                let pause = run.pause(class, named, state.second);
                let limited = status == StatusCode::TOO_MANY_REQUESTS;
                if limited {
                    // While this gateway keeps trying, routing is told when it tries again.
                    let blocked = named.or(pause).unwrap_or(BACKOFF_UNNAMED);
                    let retry_at_ms = times
                        .observed_at_ms
                        .saturating_add(blocked.as_millis().try_into().unwrap_or(u64::MAX));
                    deps.routing
                        .report(
                            session,
                            &account,
                            &run.on.request_id(&session.run.run_id),
                            AccountReport::TransientBackoff { retry_at_ms },
                            times,
                        )
                        .await;
                }
                let Some(pause) = pause else {
                    let error = provider_error::refusal_error(status, &answer, named);
                    let refusal = Refusal::new(
                        status,
                        if limited {
                            "RESOURCE_EXHAUSTED"
                        } else {
                            "UNAVAILABLE"
                        },
                        error.message.clone(),
                    )
                    .ending_run(error);
                    // Google turned the request away before any work on it, or it failed there.
                    let unspent = limited || status == StatusCode::SERVICE_UNAVAILABLE;
                    return Err(end_run(registration, &mut run, class, refusal, unspent));
                };
                wait(
                    state,
                    registration,
                    &run,
                    pause,
                    Some(status.as_u16().into()),
                )
                .await?;
                if limited && deps.routing.decision_in_force(session) {
                    run.on.limited(status, None);
                    account = choose(state, registration, session, &mut run).await?;
                    if class == RequestClass::Planner {
                        limit_output(state, session, &mut body).await?;
                    }
                    receipt = self::receipt(state, &account, ReceiptRead::Current)
                        .await
                        .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                    refreshed = false;
                    account_already_sent = false;
                }
            }
            Outcome::SignedOut { condition, reason } => {
                let refusal = Refusal::new(
                    status,
                    "ACCOUNT_SIGNED_OUT",
                    "the upstream refused this account",
                )
                .ending_run(provider_error::account_auth_error(status, reason));
                run.ends(registration, &refusal, true);
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.on.request_id(&session.run.run_id),
                        AccountReport::SignedOut,
                        times,
                    )
                    .await;
                report_terminal_vault(
                    state,
                    receipt,
                    VaultReport::Condition {
                        reason: condition,
                        status: status.as_u16(),
                    },
                )
                .await;
                return Err(refusal);
            }
            Outcome::Unauthorized if deps.routing.decision_in_force(session) => {
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.on.request_id(&session.run.run_id),
                        AccountReport::SignedOut,
                        times,
                    )
                    .await;
                report_terminal_vault(
                    state,
                    receipt,
                    VaultReport::AuthFailure {
                        status: status.as_u16(),
                    },
                )
                .await;
                run.on.limited(status, None);
                account = choose(state, registration, session, &mut run).await?;
                if class == RequestClass::Planner {
                    limit_output(state, session, &mut body).await?;
                }
                receipt = self::receipt(state, &account, ReceiptRead::Current)
                    .await
                    .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                refreshed = false;
                account_already_sent = false;
                run.on.tries = 0;
            }
            Outcome::Unauthorized if !refreshed => {
                check_live(registration)?;
                receipt = self::receipt(state, &account, ReceiptRead::Fresh)
                    .await
                    .map_err(|refusal| end_lost(registration, &mut run, class, refusal))?;
                refreshed = true;
            }
            Outcome::Unauthorized => {
                let refusal = Refusal::new(
                    status,
                    "UNAUTHENTICATED",
                    "the upstream refused the renewed account receipt",
                )
                .ending_run(provider_error::account_auth_error(
                    status,
                    "UNAUTHENTICATED",
                ));
                run.ends(registration, &refusal, true);
                report_terminal_vault(
                    state,
                    receipt,
                    VaultReport::AuthFailure {
                        status: status.as_u16(),
                    },
                )
                .await;
                return Err(refusal);
            }
            Outcome::Refusal => {
                let error = provider_error::refusal_error(status, &answer, named);
                let refusal = Refusal::new(status, "UPSTREAM_REFUSAL", error.message.clone())
                    .ending_run(error);
                // The agent can go on without its checkpoint. If it can't, its next request
                // is refused as well, and ends the run.
                if class == RequestClass::Checkpoint {
                    return Err(refusal);
                }
                return Err(end_run(registration, &mut run, class, refusal, true));
            }
        }
    }
}

/// End the run with `refusal`, which every later request of it gets too. The agent doesn't end
/// a turn whose request was refused, and would ask again and again. A chat's title is no part
/// of its run. `unspent`: Google did nothing for the request.
fn end_run(
    registration: &Registration,
    run: &mut RunAccount,
    class: RequestClass,
    refusal: Refusal,
    unspent: bool,
) -> Refusal {
    if class != RequestClass::Title {
        run.ends(registration, &refusal, unspent);
    }
    refusal
}

/// `refusal`, which ends the run if the vault gives its login out no more: the agent would ask
/// again and again, and the vault would always say the same.
fn end_lost(
    registration: &Registration,
    run: &mut RunAccount,
    class: RequestClass,
    refusal: Refusal,
) -> Refusal {
    if refusal.code == LOGIN_LOST {
        end_run(registration, run, class, refusal, true)
    } else {
        refusal
    }
}

impl RunAccount {
    /// How long the request waits before it goes out again, or `None` when it has been tried
    /// often enough or Google asks for more time than a run waits. `named` is the time Google
    /// names. A title isn't worth a wait that holds up the chat's own requests.
    fn pause(
        &mut self,
        class: RequestClass,
        named: Option<Duration>,
        second: Duration,
    ) -> Option<Duration> {
        if class == RequestClass::Title || named.is_some_and(|named| named > LONGEST_PAUSE) {
            return None;
        }
        let most = if self.trial.is_some() {
            TRIAL_PAUSES
        } else {
            PAUSES.len()
        };
        let own = second * *PAUSES[..most].get(self.on.tries as usize)?;
        self.on.tries += 1;
        Some(named.map_or(own, |named| named.max(SHORTEST_PAUSE)))
    }
}

/// Wait `pause` before the request goes out again, while the run says what it waits for. The
/// wait ends early when the session's registration is replaced or forgotten.
async fn wait(
    state: &State,
    registration: &Registration,
    run: &RunAccount,
    pause: Duration,
    status: Option<u64>,
) -> Result<(), Refusal> {
    struct Told<'a>(&'a State, &'a super::Session);
    impl Drop for Told<'_> {
        fn drop(&mut self) {
            self.0.deps.routing.waiting(self.1, None);
        }
    }
    let session = &registration.session;
    let retry = RetryScheduled {
        when: RetryTime::After(pause.as_millis().try_into().unwrap_or(u64::MAX)),
        attempt: run.on.tries,
        reason: RetryScheduled::reason(status, None),
        status,
    };
    state.deps.routing.waiting(session, Some(retry));
    let _told = Told(state, session);
    let mut live = registration.live.subscribe();
    tokio::select! {
        _ = live.wait_for(|live| !live) => (),
        () = tokio::time::sleep(pause) => (),
    }
    check_live(registration)
}

/// Follows an answer to its end. One that Google blocks ends the run, and one that breaks off
/// is what the run ends with should the agent leave it at that.
struct Ending {
    class: RequestClass,
    terminal: tokio::sync::watch::Sender<Option<RunError>>,
    unanswered: super::Unanswered,
}

impl Ending {
    fn new(registration: &Registration, class: RequestClass) -> Self {
        let unanswered = registration.unanswered.clone();
        if class != RequestClass::Title {
            unanswered.set(provider_error::broke_off());
        }
        Self {
            class,
            terminal: registration.terminal.clone(),
            unanswered,
        }
    }

    fn observe(&mut self, value: &Value, finish: bool) {
        if self.class == RequestClass::Title {
            return;
        }
        if let Some(error) = provider_error::blocked(value) {
            self.unanswered.set(error.clone());
            if self.class == RequestClass::Planner {
                self.terminal.send_replace(Some(error));
            }
        } else if finish {
            self.unanswered.clear();
        }
    }
}

/// The answer to a request whose session can't be looked up. The agent asks again.
fn unread() -> Refusal {
    Refusal::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "UNAVAILABLE",
        "the session's record can't be read right now",
    )
}

/// Refuse a request because what its session is allowed can't be told (`why`).
pub(super) fn record_unread(session: &super::Session, why: &str) -> Refusal {
    tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
        "a request was refused: what the session's run is allowed can't be told");
    unread()
}

/// Hold the reply to `body` to the run's output limit. Routing can name one with the account
/// it answers, so this waits for the account.
async fn limit_output(
    state: &State,
    session: &super::Session,
    body: &mut Arc<Value>,
) -> Result<(), Refusal> {
    let limit = state.deps.render.output_limit(session).await;
    let limit = limit.map_err(|why| record_unread(session, &why))?;
    if let Some(limit) = limit.and_then(|limit| run_limits::lowered(body, limit)) {
        run_limits::set_output_limit(Arc::make_mut(body), limit);
    }
    Ok(())
}

/// The account the run's next model request goes out on. The question to routing is held
/// while routing says to wait. That wait ends with the request: when the agent closes it, or
/// when the session's registration is replaced or forgotten.
async fn choose(
    state: &State,
    registration: &Registration,
    session: &super::Session,
    run: &mut RunAccount,
) -> Result<Account, Refusal> {
    if let Some(account) = &run.on.choice {
        if state.deps.routing.may_reuse(session, PROVIDER, account) {
            return Ok(account.clone());
        }
        run.on.choice = None;
    }
    run.on.spend_admission = None;
    let request_id = run.on.request_id(&session.run.run_id);
    let routing = &state.deps.routing;
    let mut live = registration.live.subscribe();
    let question = async {
        match &run.on.limit {
            None => {
                routing
                    .account_for(session, PROVIDER, PLANE, &request_id)
                    .await
            }
            Some(limit) => routing
                .account_after_limit(session, PROVIDER, &request_id, &limit.refused)
                .await
                .ok_or_else(|| {
                    if let Some(error) = routing.decision_refusal(session) {
                        return Refusal::new(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "account_unavailable",
                            error.message.clone(),
                        )
                        .ending_run(error);
                    }
                    Refusal::new(
                        limit.status,
                        "ACCOUNT_LIMIT_EXHAUSTED",
                        "the account's usage limit was reached",
                    )
                    .ending_run(provider_error::account_limit_error(limit.resets_at_ms))
                }),
        }
    };
    let answer = tokio::select! {
        biased;
        _ = live.wait_for(|live| !live) => None,
        answer = question => Some(answer),
    };
    check_live(registration)?;
    match answer.expect("only a registration that is no longer live has no answer") {
        Ok(account) => {
            run.on.choice = Some(account.clone());
            Ok(account)
        }
        Err(refusal) => {
            // No account for the run: nothing is sent, and the run ends with this answer
            // rather than with whatever the agent makes of the refusal. Later requests of
            // the run get the same refusal.
            if refusal.run_error.is_some() {
                run.ends(registration, &refusal, true);
            }
            Err(refusal)
        }
    }
}

pub(super) async fn report_terminal_vault(state: &State, receipt: Receipt, report: VaultReport) {
    let vault = state.deps.vault.clone();
    // ACP cancel can close the HTTP request before the vault answers. The report
    // still belongs to the credential version that Google refused.
    let _ = tokio::spawn(async move { vault.report(&receipt, report).await }).await;
}

pub(super) async fn receipt(
    state: &State,
    account: &Account,
    read: ReceiptRead,
) -> Result<Receipt, Refusal> {
    let receipt = state.deps.vault.receipt(account, read).await?;
    if receipt.account != *account || receipt.project.trim().is_empty() {
        return Err(Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ACCOUNT_UNAVAILABLE",
            "the vault receipt does not identify the selected account and project",
        ));
    }
    Ok(receipt)
}

fn check_live(registration: &Registration) -> Result<(), Refusal> {
    if *registration.live.borrow() {
        Ok(())
    } else {
        Err(Refusal::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "the gateway registration is no longer live",
        ))
    }
}

/// The wait the upstream names, if it names one.
pub(super) fn retry_after<B>(response: &Response<B>) -> Option<Duration> {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}
