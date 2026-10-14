# Security

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's private vulnerability
reporting for this repository. Open the repository's **Security** tab, choose
**Report a vulnerability**, and submit a private report:

https://github.com/cortexkit/thalamus/security/advisories/new

Include the affected commit, reproduction steps, expected impact and the
platform. Remove credentials and conversation content from logs, captures and
examples. Do not open a public issue for an unpatched vulnerability.

## Threat model

thalamus runs on one machine, as the user who runs the subconscious daemon. It
handles that user's conversations and, for sessions it launches, Anthropic
credentials. Its boundaries are the loopback interface, the daemon's attested
identities and the file permissions of the user's account. It is not a sandbox
against a compromised account.

### The gateway listener

`ck-thalamus` listens only on loopback. A non-loopback `AIPROXY_LISTEN` address is
refused at startup (`proxy::tests::parse_listen_rejects_non_loopback`). Loopback is
not caller authentication: every local process of every user on the machine can
connect. Any of them can send Anthropic requests through the gateway; for ordinary
traffic it must supply its own credentials, because the gateway adds none.

Every request under `/thalamus/v1/` must contain exactly one
`x-thalamus-plugin-secret` header matching the gateway's startup credential. The
gateway generates 256 random bits at each startup and publishes their lowercase hex
encoding to `plugin-auth.secret` under its data directory (`AIPROXY_STATE_DIR`, by
default `$XDG_DATA_HOME/cortexkit/thalamus/aiproxy-state`, or
`$HOME/.local/share/cortexkit/thalamus/aiproxy-state`). The directory is 0700 and the
file is atomically replaced with a fresh 0600 inode. Failure to publish privately
prevents startup. Equal-length credentials are compared without data-dependent early
exit. Missing, wrong or duplicate credentials return HTTP 401 with the fixed JSON
body `{"error":"unauthorized"}`, before body processing or ledger access.

The authenticated POST routes are:

- `/thalamus/v1/compaction-cut`;
- `/thalamus/v1/steers/take`;
- `/thalamus/v1/steers/report`;
- `/thalamus/v1/steers/unreported`.

The three steer routes additionally require exactly one valid `x-ck-instance` header
matching the launch most recently observed on that session's **parent** native
`POST /v1/messages` traffic. The launcher mints the token and gives it to Claude Code
through `CK_INSTANCE_TOKEN` and `ANTHROPIC_CUSTOM_HEADERS`. Plugin requests cannot
create a session/launch binding. An absent, duplicate, unknown or mismatched launch
credential returns the same 401 body and has no ledger effect. Session IDs alone are
not sufficient. Subagent steers use their parent session's launch binding. Bindings
are memory-only, bounded to 10,000 sessions, and refreshed by parent traffic; after a
restart or resume, steering waits for a provider request to establish the binding.
The compaction route requires the owner credential but does not require a launch
binding; its existing exact-transcript and recorded-conversation checks still apply.
Malformed authenticated request bodies remain 400s. Unknown authenticated paths or
methods under `/thalamus/v1/` are 404s and never forwarded.

The plugin reads the file through Claude Code's `$.fs.read`, not through settings or
a provider request. `scripts/ck-claude.sh` passes only its path as
`CK_THALAMUS_PLUGIN_SECRET_FILE`; redirected gateways must set `AIPROXY_STATE_DIR` or
that exact path. The plugin re-reads it for each request to survive rotation. If the
file/path is unavailable or invalid, compaction returns `{skip}` and retains history,
and steering makes no request or delivery. Gateway refusals likewise fail closed.
Startup reconciliation retries after a resumed launch is bound.

Local plugin requests and responses are not captured. The plugin credential and
launch-token headers are stripped before provider forwarding and redacted from
provider capture metadata if accidentally attached there. Credential files must not
be included in diagnostic bundles or directory captures. Neither authentication state
nor secret values are logged.

This boundary excludes other OS users, not other processes running as the gateway's
OS user. Same-user processes can read the owner-only file and are trusted. These
credentials do not attest plugin code identity or defend against a compromised user
account. A fake provider probe on Claude Code 2.1.291 confirmed that sandboxed mods can
read an owner-only file outside the project and obtain the launch token through
`$.env.get`; `probes/claude-code/local_hook_auth_probe.mjs` repeats that check.

### The user's own Claude Code

The gateway is **not** a credential boundary for the user's own Claude Code.
Requests carry the user's own OAuth token or API key, and the gateway forwards
`authorization` and `x-api-key` to Anthropic unchanged. It does not store them:
capture files write those headers, and `cookie`, `set-cookie`,
`proxy-authorization` and `x-ck-instance`, as `<redacted>`
(`proxy::tests::capture_redacts_authorization_while_upstream_receives_real_value`).
Request and response bodies are not redacted.

### Sessions the harness module launches

For Claude Code sessions launched by `ck-thalamus-harness`, the gateway supplies
the Anthropic credential, but only when started with
`AIPROXY_UPSTREAM_CREDENTIALS=1` and only for launches registered with it.

- The launched Claude Code holds a fixed dummy API key and a random per-launch
  instance token in `x-ck-instance`, never a provider credential
  (`claude::tests::open_describe_identity_private_launch_and_close` in
  `thalamus-harness-module`). Launch credentials stay out of its argv
  (`host::tests::credentials_are_only_in_private_config_not_argv_or_records` in
  `thalamus-harness-claude`).
- Only the daemon-attested `reserved:thalamus-harness` principal may register,
  renew, report on or unregister a launch. A caller name in a request body grants
  nothing (`gateway_tests::instance_management_requires_exact_daemon_harness_principal`).
- A registered request's incoming credential headers, the dummy included, are
  removed before the gateway's credential is attached
  (`upstream_credential::tests::registered_oauth_header_rules`). A request with the
  dummy and no live registration is refused, never forwarded.
- The gateway keeps only digests of instance tokens. Credential secrets are kept
  out of `Debug` output, errors and reports
  (`upstream_credential::tests::sentinel_secret_never_appears_in_debug_errors_or_reports`),
  and registered exchanges are never captured
  (`gateway_tests::registered_turn_secret_scan_covers_echo_capture_logs_decisions_and_status`).

**The instance token is a bearer secret** while its registration is live. A local
process that learns a live token can send requests on the gateway's credential for
that session. The token lives in the launched Claude Code's private configuration
and environment under the module's data folder.

### Daemon identity and the launch nonce

Each module proves its identity to the daemon with a launch nonce. The daemon
passes it on an inherited pipe rather than in the environment, and the module
reads it once at startup through `subc_os::launch_nonce`. Management operations
that need a specific caller check the principal the daemon stamped on the route,
never a field in the request: `instance.*` on the gateway accepts only
`reserved:thalamus-harness`, and the harness module's `agent-data/v1` service
accepts only `reserved:entorhinal`.

On macOS a same-user debugger can attach to a process without hardened runtime
and read the nonce from memory. Placed binaries must be signed with hardened
runtime and without `get-task-allow`; `probes/hardened_signing_check.py` checks the
placed file (see [deploy and roll back](docs/deploy-and-rollback.md)).

### Hosted programs

The harness module launches OpenCode, Pi and Claude Code with private home,
configuration and temporary folders. The bridge credential reaches OpenCode and
Pi on an inherited pipe, never in an environment the model's shell tool could read
(`host::tests::bridge_token_reaches_bridge_only_through_inherited_fd` in
`thalamus-harness-opencode`, `host::tests::bridge_token_is_not_in_child_environment`
in `thalamus-harness-pi`). Pi's environment is built from scratch, and the Claude
Code environment is an allow-list that scrubs module variables from tool
environments (`host::tests::environment_is_built_from_scratch` in
`thalamus-harness-pi`, `host::tests::private_environment_is_an_allowlist_and_scrubs_tools`
in `thalamus-harness-claude`). The Claude Code tool server checks its per-session
bearer on every request (`mcp::tests::bearer_checked_on_every_request` in
`thalamus-harness-claude`). These measures keep module
secrets away from tools the model runs; they do not confine what those tools can
do as the user.

### Files

Gateway folders are created `0700` and files `0600`, whatever the umask, and an
existing gateway folder that is group- or world-accessible is narrowed to `0700`
at startup (`private_fs::tests::creates_private_directory_and_file`). The stores are
owner-only through `cortexkit-store`. This protects against other users; it does
not protect against processes running as the same user.

**Capture folders hold whole conversations.** `AIPROXY_CAPTURE_DIR` keeps every
request and response body, including tool output and any secret that appeared in
the conversation. `AIPROXY_RESPONSE_DUMP_DIR` keeps the arrays exchanged with Magic
Context. Both are off by default and never pruned by the gateway. See
[captures and diagnostics](docs/captures-and-diagnostics.md).

### What a same-user process can and cannot do

A process running as the same user **can** read every owner-only file: the stores,
captures, the daemon's connection file and the hosted programs' session files. It
can alter owner-writable configuration and binaries, inspect process memory where
the OS permits it, and use the loopback endpoints above, including the plugin
endpoints, because it can read their owner-only secret.

It **cannot** act as `reserved:thalamus-harness` or `reserved:entorhinal` merely by
claiming the name: those principals come from the daemon's check of each module's
launch nonce. It cannot obtain a credential from the gateway without a live
instance token.

Protect the daemon, the module binaries, their data folders and the user account
as one trust boundary.
