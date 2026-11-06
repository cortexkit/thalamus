# Security

## Reporting a vulnerability

This repository is private, so GitHub's private vulnerability reporting is not
available for it. Report a vulnerability privately to the maintainer, never in
an issue, pull request or other shared channel.

Include the affected commit, reproduction steps, expected impact and the
platform. Remove credentials and conversation content from logs and examples. Do
not open a public issue for an unpatched vulnerability.

## Threat model

Thalamus runs on one machine, as the user who runs the subconscious daemon. One
binary, `ck-thalamus-harness`, runs as two modules: `thalamus-harness`, which hosts
OpenCode 2 sessions on one shared OpenCode 2 server, and `thalamus-pi`, which runs Pi
heads headless. They handle that user's conversations. Their boundaries are the
loopback interface with a token on every endpoint, the identities the daemon attests,
and the file permissions of the user's account. Thalamus is not a sandbox against a
compromised account.

### Provider credentials

The modules keep no provider credential in their stores and attach none to a model
request. Model requests are made by the hosts themselves:

- The OpenCode 2 server loads the auth plugins that `opencode2.hosts.plugins` names,
  and those plugins authenticate its requests. When routing chooses an account, the
  module relays only the account and credential ids, never a secret. The exception is
  operator configuration: `opencode2.hosts.auth` is copied into the server's private
  `auth.json` when that file does not exist yet, so anything secret the operator puts
  there is held by the server's private folder.
- A Pi head's agent folder must hold only anthropic-auth's vault placeholder in its
  `auth.json`; `pi-head add` refuses a head whose `auth.json` holds anything else.

A Claude Code host is in progress. Its loopback gateway would send each model request
with a subscription credential read from the vault, and its launched `claude` would
hold only a launch secret. The module does not start it yet.

### Loopback endpoints

Every endpoint binds `127.0.0.1` on a port the system picks. Loopback is not caller
authentication, since any local process can connect, so each endpoint requires a token
of its own:

| Endpoint | Token |
|---|---|
| The `thalamus-harness` endpoint the OpenCode 2 plugin calls (`/oc2/*`) | 32 random bytes, new at each module start, handed to the server's plugin on an inherited pipe (`THALAMUS_BRIDGE_TOKEN_FD`), never in the environment or a file. A wrong token gets `401 {"error":"not_admitted"}`; a session the module does not host gets `{"managed": false}`. |
| The OpenCode 2 server's own API | A password set at each server start and sent as Basic auth. It is also written, owner-only, to `opencode2-attach.json` in the module's data folder so a person can attach to a session. |
| The `thalamus-pi` endpoint the Pi extension calls (`/pi/*`) | A boot token, 32 random bytes new at each module start, published with the address in an owner-only discovery file. The boot token can only open a session (`/pi/open`); the reply carries a token for that session alone, which every other route requires. A module restart invalidates them all. |

The module refuses a token of the wrong length at once, and compares one of the right
length without stopping at the first differing byte. The Pi endpoint's rules are
proven by `listener_publishes_private_discovery_and_serves_pi_only`,
`boot_token_cannot_call_non_open_route`,
`two_sessions_have_distinct_session_scoped_credentials` and
`restart_invalidates_credentials_and_reopens_without_refetch` in
`thalamus-harness-module`.

### Daemon identity and the launch nonce

Each module proves its identity to the daemon with a launch nonce. The daemon passes it
on an inherited pipe rather than in the environment, and the module reads it once at
startup through `subc_os::launch_nonce`. The command line, never the environment, picks
which module the process is, and each module's outgoing routes (to core, routing, tool
providers and the compaction provider) are attested with its own identity.

Operations that need a specific caller check the principal and scope stamp the daemon
put on the route, never a field in the request: a session's owner, the senders and
readers its plan names, its compaction provider, and who may read an event through
`events_get`.

On macOS a same-user debugger can attach to a process without hardened runtime and
read the nonce from memory, so placed binaries should be signed with hardened runtime
and without `get-task-allow`.

### Hosted programs

The OpenCode 2 server runs with a private home, configuration, data and temporary
folder. Inherited `OPENCODE_*` and `SUBC_*` variables, bridge settings and common
provider keys are cleared, project configuration and external skills are off, and every
built-in tool is removed, so the model's tools are the plan's, which the module runs
through their providers under the session's scope. The plugin token stays out of the
shell the model's tools run in (`bridge_token_reaches_bridge_only_through_inherited_fd`
and `real_opencode2_bridge_token_stays_out_of_tool_shell` in
`thalamus-harness-opencode`), and the server's startup log redacts credentials
(`startup_log_is_capped_and_redacts_credentials`).

A hosted Pi head's environment is built from nothing
(`a_hosted_head_resumes_its_session_file_with_a_private_environment` in
`thalamus-harness-pi`), and its configured `env` may not set the variables the launch
sets or any module launch variable. Pi's own built-in tools are switched off by the
extension, and plan tools run in the module.

The module signals only processes whose recorded identity still matches, so a reused
pid is never signalled (`process_identity::tests::signal_refuses_reused_pid`). These
measures keep module secrets away from the tools the model runs; they do not confine
what those tools can do as the user.

### Files

The stores are owner-only through `cortexkit-store`. The discovery file, the attach file
and the hosted-head records are written owner-only
(`pi_hosted::tests::add_list_and_remove_manage_owner_only_records`). This protects
against other users, not against processes running as the same user.

Conversation content lives in the hosts' stores: the OpenCode 2 server's database under
`opencode2-server/` in the module's data folder, and each Pi head's session journal. The
module's own store holds message indexes and digests, uploads, compaction views (which
include summaries of the conversation) and published event bodies. Keep all of them out
of diagnostic bundles.

### What a same-user process can and cannot do

A process running as the same user **can** read every owner-only file: the stores, the
OpenCode 2 database, Pi's session journals, the daemon's connection file, the discovery
file and the attach file. With those it can open a Pi head session on the `thalamus-pi`
endpoint and drive the OpenCode 2 server's API. It can alter owner-writable
configuration and binaries, and inspect process memory where the operating system
permits it.

It **cannot** act as `thalamus-harness` or `thalamus-pi` towards the daemon merely by
claiming the name: those identities come from the daemon's check of each module's
launch nonce. It cannot obtain a provider credential from the modules, which hold none.

Protect the daemon, the module binary, its data folders and the user account as one
trust boundary.
