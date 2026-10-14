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
refused at startup (`proxy::tests::parse_listen_rejects_non_loopback`). The listener
has no authentication of its own, and loopback TCP is open to every local process
of every user on the machine. A local process can therefore:

- send Anthropic requests through the gateway. For ordinary traffic it must
  supply its own credentials, because the gateway adds none;
- call `POST /thalamus/v1/compaction-cut`, and the steer endpoints
  `POST /thalamus/v1/steers/{take,report,unreported}`. The steer endpoints identify
  a conversation by its Claude Code session id; a process that knows one can take
  messages waiting for that conversation or report their outcome.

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
the OS permits it, and use the loopback endpoints above.

It **cannot** act as `reserved:thalamus-harness` or `reserved:entorhinal` merely by
claiming the name: those principals come from the daemon's check of each module's
launch nonce. It cannot obtain a credential from the gateway without a live
instance token.

Protect the daemon, the module binaries, their data folders and the user account
as one trust boundary.
