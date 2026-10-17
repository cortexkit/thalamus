//! Admission and per-session credentials for enrolled sessions of an OpenCode server the
//! user runs himself. The plugin proves it read the module's endpoint file by presenting
//! the endpoint secret; the reply's session token then works only for that one session and
//! only on the endpoints in `ENDPOINTS`.
use super::*;
use crate::user_bridge::Enrollments;
use std::path::Path;

pub(crate) const ADMIT: &str = "/bridge/v2/user/admit";

/// The bridge endpoints a user-bridge session token may call. Anything else, including
/// `/bridge/v2/hook` and `/bridge/v2/observe`, is refused by name: a user-run session has
/// no core deliveries, native tools, screens or dreamer here.
pub(super) const ENDPOINTS: &[&str] = &[
    "/bridge/v2/mc/request",
    "/bridge/v2/mc/cancel",
    "/bridge/v2/magic-context/ready",
    "/bridge/v2/historian/check-in",
];

pub struct UserAdmission {
    secret: String,
    enrollments: Arc<Enrollments>,
    /// The configured Magic Context lane; each binding replaces its project root with the
    /// enrolled session's root.
    magic_context: MagicContextLaunch,
    relay: Arc<crate::mc_relay::Relay>,
    /// Enrolled session id to its issued token. Admission and revocation both hold this
    /// lock, so an unenroll cannot race an admission into leaving a live token behind.
    tokens: Mutex<BTreeMap<String, String>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmitBody {
    session: String,
    project_root: String,
    opencode_version: String,
}

/// Compares every byte so the time taken does not reveal how much of a guess matched.
fn same_secret(expected: &str, presented: &str) -> bool {
    expected.len() == presented.len()
        && expected
            .bytes()
            .zip(presented.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

/// Compares project roots as resolved paths: macOS spells one temp folder as both
/// `/var/...` and `/private/var/...`, while a genuinely different folder must not match.
pub(crate) fn same_root(enrolled: &Path, requested: &Path) -> bool {
    requested.is_absolute()
        && (enrolled == requested
            || enrolled
                .canonicalize()
                .ok()
                .zip(requested.canonicalize().ok())
                .is_some_and(|(enrolled, requested)| enrolled == requested))
}

impl Bridge {
    /// Turns on `/bridge/v2/user/admit` and returns the endpoint secret. `relay` replaces
    /// the configured relay only in tests.
    pub fn enable_user(
        &self,
        enrollments: Arc<Enrollments>,
        magic_context: MagicContextLaunch,
        relay: Option<Arc<crate::mc_relay::Relay>>,
    ) -> Result<String, Error> {
        let secret = secret_hex();
        let admission = Arc::new(UserAdmission {
            secret: secret.clone(),
            enrollments,
            magic_context,
            relay: relay.unwrap_or_else(|| self.state.mc_relay.clone()),
            tokens: Mutex::new(BTreeMap::new()),
        });
        self.state
            .user
            .set(admission)
            .map_err(|_| "user_bridge_already_enabled")?;
        Ok(secret)
    }

    /// Ends the session token issued to an unenrolled session and closes its route.
    pub fn revoke_user(&self, session: &str) {
        let Some(user) = self.state.user.get() else {
            return;
        };
        let Ok(mut tokens) = user.tokens.lock() else {
            return;
        };
        let Some(token) = tokens.remove(session) else {
            return;
        };
        let launch = self
            .state
            .launches
            .lock()
            .ok()
            .and_then(|mut launches| launches.remove(&token));
        if let Some(launch) = launch {
            if let Ok(mut launch) = launch.lock() {
                if let Some(relay) = &launch.mc_relay {
                    relay.close();
                }
                launch.active = false;
                launch.recorded = false;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn user_relay_diagnostics(&self, session: &str) -> Option<Value> {
        let user = self.state.user.get()?;
        let token = user.tokens.lock().ok()?.get(session)?.clone();
        let launch = self.state.launches.lock().ok()?.get(&token)?.clone();
        let relay = launch.lock().ok()?.mc_relay.clone()?;
        Some(relay.diagnostics().snapshot())
    }
}

/// `POST /bridge/v2/user/admit`. The reply carries no protocol envelope: it is exactly
/// `{"decision":"bridged","session_token","binding"}` or `{"decision":"not_enrolled"}`.
pub(super) async fn admit(
    state: &State,
    request: Request<&mut upload::Upload>,
) -> Response<Full<Bytes>> {
    let presented = request
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(str::to_owned);
    let json_post = request.method() == "POST"
        && request
            .headers()
            .get("Content-Type")
            .and_then(|h| h.to_str().ok())
            == Some("application/json");
    // Read the whole body, within its limit, before any refusal: closing a socket with
    // unread request bytes can reset it on macOS and hide the refusal from the plugin.
    let body = tokio::time::timeout(
        Duration::from_secs(1),
        Limited::new(request.into_body().take(), LIMIT).collect(),
    )
    .await;
    let Ok(Ok(body)) = body else {
        return response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error":"body_limit"}));
    };
    let Some(user) = state.user.get() else {
        return response(
            StatusCode::NOT_FOUND,
            json!({"error":"user_bridge_disabled"}),
        );
    };
    if !presented.is_some_and(|secret| same_secret(&user.secret, &secret)) {
        return response(
            StatusCode::UNAUTHORIZED,
            json!({"error":"user_bridge_unauthorized"}),
        );
    }
    let invalid = || response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    if !json_post {
        return invalid();
    }
    let Ok(admit) = serde_json::from_slice::<AdmitBody>(&body.to_bytes()) else {
        return invalid();
    };
    if !valid_id(&json!(admit.session)) || !Path::new(&admit.project_root).is_absolute() {
        return invalid();
    }
    // The binding's serializer profile describes how Magic Context reads OpenCode 1.18.35's
    // message format, so only that release is bridged, exactly as for a module-launched
    // OpenCode 1 session.
    if admit.opencode_version != Lane::V1.version() {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"opencode_version_unsupported"}),
        );
    }
    let Ok(mut tokens) = user.tokens.lock() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"unavailable"}),
        );
    };
    let enrollment = match user.enrollments.get(&admit.session) {
        Ok(Some(enrollment)) => enrollment,
        Ok(None) => return response(StatusCode::OK, json!({"decision":"not_enrolled"})),
        Err(_) => {
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"unavailable"}),
            )
        }
    };
    let root = std::path::PathBuf::from(&enrollment.project_root);
    if !same_root(&root, Path::new(&admit.project_root)) {
        return response(
            StatusCode::FORBIDDEN,
            json!({"error":"project_root_mismatch"}),
        );
    }
    let magic_context = MagicContextLaunch {
        project_root: root.clone(),
        ..user.magic_context.clone()
    };
    let binding = magic_context_binding(Lane::V1, &admit.session, &magic_context);
    let Ok(mut launches) = state.launches.lock() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"unavailable"}),
        );
    };
    if let Some(launch) = tokens
        .get(&admit.session)
        .and_then(|token| launches.get(token).map(|launch| (token, launch)))
    {
        // A restarted plugin admits again. It keeps the session's token, and Magic Context
        // must report ready again before the session counts as recorded.
        let (token, launch) = launch;
        if let Ok(mut launch) = launch.lock() {
            launch.recorded = false;
        }
        return response(
            StatusCode::OK,
            json!({"decision":"bridged","session_token":token,"binding":binding}),
        );
    }
    // Routes for this session open lazily, and only under its enrolled scope.
    let harness = String::from("opencode");
    let relay = user.relay.session(
        Some(enrollment.scope.clone()),
        root.clone(),
        harness.clone(),
    );
    state
        .health
        .mc_relay_for(&format!("user:{}", admit.session), &relay.diagnostics());
    let token = secret_hex();
    launches.insert(
        token.clone(),
        Arc::new(Mutex::new(LaunchState {
            active: true,
            lane: Lane::V1,
            user: true,
            session: Some(admit.session.clone()),
            magic_context: Some(magic_context),
            mc_relay: Some(relay),
            ui_binding: Some((enrollment.scope, root, harness)),
            historian_journal: state.historian_journal.clone(),
            historian_host: state.historian_journal.is_some(),
            ..LaunchState::default()
        })),
    );
    tokens.insert(admit.session, token.clone());
    response(
        StatusCode::OK,
        json!({"decision":"bridged","session_token":token,"binding":binding}),
    )
}
