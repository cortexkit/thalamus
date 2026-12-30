//! The two hosts whose sessions send their model requests through a gateway of the module,
//! Antigravity and Claude Code: each is started together with that gateway and the server that
//! gives its sessions their tools.

use super::*;

/// An Antigravity host and the loopback servers its sessions use.
pub(crate) struct Antigravity {
    pub(super) host: Arc<crate::antigravity::host::AntigravityHost>,
    _tools: crate::claude_code::mcp::Listener,
    _gateway: Arc<crate::antigravity::gateway::GatewayHandle>,
    _models: Option<[crate::harness_programs::Following; 2]>,
}

pub(super) async fn start_antigravity(
    runner: &Arc<crate::runner::Runner>,
    ledger: &SharedLedger,
    host: Arc<crate::antigravity::host::AntigravityHost>,
    resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver>,
) -> Result<Antigravity, Error> {
    use crate::antigravity::ports::{deps, Upstream};
    #[cfg(feature = "test-support")]
    if let Some(upstream) = std::env::var_os("THALAMUS_TEST_ANTIGRAVITY_UPSTREAM") {
        let addr: std::net::SocketAddr = upstream
            .to_str()
            .ok_or("invalid Antigravity test address")?
            .parse()?;
        if !addr.ip().is_loopback() {
            return Err("the Antigravity test address isn't on this computer".into());
        }
        // For a rig that has neither a vault with a Google sign-in nor AI Model Routing.
        let synthetic_account =
            std::env::var_os("THALAMUS_TEST_ANTIGRAVITY_SYNTHETIC_ACCOUNT").is_some();
        let upstream = Upstream::Loopback {
            addr,
            synthetic_account,
        };
        let deps = deps(
            runner,
            &host,
            upstream,
            (!synthetic_account).then_some(resolver),
        )?;
        return start_antigravity_with_deps(runner, ledger, host, deps).await;
    }
    host.set_logins(crate::listed_logins::ListedLogins::new(resolver.clone()).following(runner));
    let deps = deps(runner, &host, Upstream::Google, Some(resolver))?;
    start_antigravity_with_deps(runner, ledger, host, deps).await
}

pub(crate) async fn start_antigravity_with_deps(
    runner: &Arc<crate::runner::Runner>,
    ledger: &SharedLedger,
    host: Arc<crate::antigravity::host::AntigravityHost>,
    deps: crate::antigravity::gateway::GatewayDeps,
) -> Result<Antigravity, Error> {
    use crate::antigravity::{gateway, host::Tools, HARNESS};
    use crate::claude_code::mcp;
    let gateway = Arc::new(gateway::start(deps).await?);
    let server = mcp::Server::new();
    let listener = mcp::listen(server.clone()).await?;
    host.set_services(
        gateway.clone(),
        Tools {
            server,
            url: listener.url.clone(),
            lane: mcp::ModuleLane::with_host(
                runner.clone(),
                ledger.clone(),
                runner.host_of_harness(HARNESS),
            ),
        },
    );
    Ok(Antigravity {
        // Routing places work on a harness only for the models its serves list names, so
        // the host's are listed now that it can take a session.
        _models: host.publish_models(runner),
        host,
        _tools: listener,
        _gateway: gateway,
    })
}

/// A configured Claude Code host and the servers its sessions use, kept alive together:
/// dropping the listener or the gateway stops them taking connections.
pub(super) struct ClaudeCode {
    pub(super) host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    pub(super) _tools: crate::claude_code::mcp::Listener,
    pub(super) _gateway: crate::claude_code::gateway::Gateway,
    _serves: crate::runner::serves::RefreshTask,
    _program: crate::harness_programs::Following,
}

/// Start the MCP server and the gateway for `host`, and hand both to it before any of
/// its sessions launches.
pub(super) async fn start_claude_code(
    runner: &Arc<crate::runner::Runner>,
    ledger: &SharedLedger,
    host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver>,
    programs: &Arc<crate::harness_programs::Programs>,
    antigravity_on: bool,
) -> Result<ClaudeCode, Error> {
    use crate::claude_code::{gateway, mcp};
    let server = mcp::Server::new();
    let tools = mcp::listen(server.clone()).await?;
    host.set_tools(crate::claude_code::host::Tools {
        server,
        url: tools.url.clone(),
        lane: mcp::ModuleLane::new(runner.clone(), ledger.clone()),
    });
    host.set_logins(crate::listed_logins::ListedLogins::new(resolver.clone()).following(runner));
    let (upstream, vault) = claude_code_gateway_ends(resolver.clone())?;
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream,
        sessions: host.clone(),
        vault,
    })
    .await?;
    host.set_gateway(gateway.base_url());
    host.set_fork_lane(gateway.forks());
    tracing::info!(target: "lifecycle", gateway = %gateway.base_url(), tools = %tools.url,
        "Claude Code host ready");
    let old_plugins = host.clone();
    tokio::task::spawn_blocking(move || old_plugins.remove_other_plugins());
    let catalog_host = host.clone();
    let root = programs.root().to_owned();
    let harness = crate::harness_discovery::DiscoverableHarness::ClaudeCode;
    Ok(ClaudeCode {
        host,
        _tools: tools,
        _gateway: gateway,
        _serves: runner.serves.watch_vault(
            resolver,
            programs.changes(harness),
            move || {
                let host = catalog_host.clone();
                async move { host.unserved_models().await }
            },
            move |rows| crate::harness_sign_ins::listed(&root, rows, antigravity_on),
        ),
        _program: programs.follow(harness),
    })
}

/// Where Claude Code's gateway sends model requests, and the vault their accounts are read
/// from: Anthropic, with the module's own vault. A build with the `test-support` feature
/// can instead use a loopback stand-in model with a fixed test account or synthetic vault
/// credentials (`claude_code::gateway::stand_in`). A shipped build has neither.
pub(super) fn claude_code_gateway_ends(
    resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver>,
) -> Result<
    (
        crate::claude_code::gateway::Upstream,
        crate::claude_code::gateway::Vault,
    ),
    Error,
> {
    use crate::claude_code::gateway;
    #[cfg(feature = "test-support")]
    if let Some(ends) = gateway::stand_in::with_fixture_vault(resolver.clone())? {
        return Ok(ends);
    }
    #[cfg(feature = "test-support")]
    if let Some(stand_in) = gateway::stand_in::from_environment()? {
        tracing::warn!(target: "lifecycle",
            "Claude Code's gateway sends to a test stand-in model with a test account");
        return Ok(stand_in);
    }
    Ok((
        gateway::Upstream::anthropic(),
        gateway::Vault::new(resolver),
    ))
}
