# Security

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's private vulnerability reporting for
this repository. Open the repository's **Security** tab, choose **Report a
vulnerability**, and submit a private report:
https://github.com/cortexkit/thalamus/security/advisories/new

Never report a vulnerability in an issue, pull request or other shared channel.
Include the affected commit, reproduction steps, expected impact and the platform.
Remove credentials and conversation content from logs and examples.

## Threat model

Thalamus runs on one machine, as the user who runs the subconscious daemon. One
binary, `ck-thalamus-harness`, runs as one module, `thalamus-harness`, which hosts
OpenCode 2 sessions on a shared heads server and, optionally, a separate workers
server. It also runs Pi heads headless and hosts Claude Code sessions. It handles
that user's conversations. Each OpenCode 2 server and Pi head runs under a holder,
the module's own executable started in a hidden mode, so it outlives a module restart.
Each Claude Code session's process runs under a
supervisor the module starts, stays in the module's process group, and is stopped by
that supervisor when the module dies. Their boundaries are authenticated loopback
endpoints, an owner-only socket or named pipe for the vault relay, daemon-attested
identities, and the user's file permissions. Thalamus is not a sandbox against a
compromised account.

### Provider credentials

Thalamus reads provider credentials from the vault, Claustrum, under its own principal,
`reserved:thalamus-harness`. The runner and payer stores do not hold those credentials.
OpenCode's own sign-in methods can save login state in its private data folder; do not
include that folder in a diagnostic bundle.

- OpenCode 2 and Pi make their model requests themselves, through the auth plugins
  they load (for the OpenCode 2 server, those `opencode2.hosts.plugins` names). Those
  plugins read their credentials from the vault only through the module's vault relay
  (below). The relay checks that the plugin named on each request is on that launch's
  allowlist. It passes through replies to allowed credential reads, but filters
  listings and usage to the plugin's share of the `llm-provider` rows. For a credential
  outside that share the relay returns `not_found` without forwarding the request. This
  is a boundary between host launches, not between plugins inside a host: a hostile
  plugin can still name another plugin on the same launch's allowlist and read its share.
  The credential is then in the host's memory.
  When routing chooses an account, the module tells the plugin only the
  account and credential ids, never a secret.
- The deployment file rejects `opencode2.hosts.auth`. The legacy configuration
  converter accepts it only when it is an empty object and drops it.
- A Pi head's agent folder must hold only anthropic-auth's vault placeholder in its
  `auth.json`; `pi-head add` refuses a head whose `auth.json` holds anything else.
- Claude Code's model requests go through the module's gateway. Just before it
  forwards a request, the gateway leases the upstream credential from the vault: a
  subscription's access token or, when routing chooses a company gateway, that
  gateway's credential. It holds the lease in memory only, reuses it for at most 60
  seconds and overwrites a token's bytes when it is dropped. It sends that credential
  upstream in place of Claude Code's own key, so Claude Code never holds a provider
  credential.
- A company gateway reached over plain HTTP gets its credential in clear text. The
  module allows plain HTTP only at a loopback address, for a gateway proxy running on
  the same computer; whatever process holds that port receives the credential, so run
  such a proxy as the same user and keep its port to that proxy.

### Launch secrets

The module also makes secrets that are not provider credentials, so that each endpoint
below can tell its own caller from any other local process:

- Each start of a Claude Code session gets a fresh key, `thalamus-launch-` and 32
  random bytes in hex, as its `ANTHROPIC_API_KEY`, with the gateway's address as its
  `ANTHROPIC_BASE_URL`. The gateway takes a request only with the key of the session
  the request names, and never sends that key upstream. Each launch also gets a fresh
  token for the module's MCP server, written into an owner-only `mcp-config.json` that
  its command line names.
- Each Pi head gets a launch token in its environment; the holder's record keeps only
  its hash.
- Each holder has a control secret, 32 random bytes the module makes, keeps in
  Claustrum and hands the holder on its stdin.
- The module gives each OpenCode 2 server and each hosted Pi a fresh vault relay
  token in its launch environment. Only the plugin families configured for that
  server or Pi are allowed (currently only `anthropic-auth` for Pi). A sign-in update
  check gets its own temporary token, limited to the plugins it checks. Claude Code
  does not get a relay token. Claustrum keeps the token hash and allowlist for each
  held host so it can keep using the relay after the module restarts. Once the module
  proves a host is gone, it revokes that host's token and closes its relay connections.

### Loopback endpoints

Every endpoint binds `127.0.0.1` on a port the system picks. Loopback is not caller
authentication, since any local process can connect, so each endpoint requires a token
of its own. The one exception is the holder's list of models (`/models/api.json`), which
holds nothing but public facts:

| Endpoint | Caller | Authentication |
|---|---|---|
| A holder's control listener, one per OpenCode 2 server or Pi head | Module instances | Version 2 uses fresh nonces from both sides and separate HMAC-SHA256 proofs so the module and holder authenticate each other. Version 1 verifies only the module and is used for records that specify that protocol. The control secret never crosses the connection. |
| A holder's plugin listener | The OpenCode 2 server's plugin, or a Pi head's extension | A bearer token of 32 random bytes the holder makes when it starts its host, unchanged for the host's life. It reaches the host on an inherited pipe (`THALAMUS_BRIDGE_TOKEN_FD` for OpenCode 2, `THALAMUS_HOLDER_TOKEN_FD` for Pi), never in the environment or a file. A wrong token gets `401 {"error":"unauthorized"}`. The holder passes each request to the attached module instance, which serves only what it hosts: an OpenCode 2 session it does not host gets `{"managed": false}`; a Pi head's opening request must carry that head's launch token, and its other requests must name a session bound to that head. |
| A holder's host-call listener, one per OpenCode 2 server | Attached module instances | A bearer token the holder issues to each attached module instance, good for that instance's generation alone, which every request also names. Requests from a displaced generation and tokens the holder never issued are refused before the server sees anything. The protocol supports read-only tokens tied to the requesting control connection, but the offline commands cannot obtain them: they cannot read the holder's vault secret. |
| Each OpenCode 2 server's own API | Its holder alone | A password the holder makes at each server start, hands the server in its environment and sends as Basic auth. No module instance holds it. |
| The Claude Code gateway | Claude Code | The request must name a session the module hosts (`x-claude-code-session-id`) and carry that session's launch key (`x-api-key`, or `authorization: Bearer`). Otherwise it gets `401` with an `authentication_error`, and nothing is read from the vault or sent upstream. The gateway also refuses a connection from an address other than loopback. |
| The Claude Code MCP server (`/mcp`) | Claude Code | Exactly one `x-thalamus-session-token` header holding the current launch's token, 32 random bytes made before the process starts. Anything else, and every request carrying an `Origin` header, gets `403`. |
| The Antigravity gateway | Antigravity | Exactly one `x-thalamus-antigravity-key` header holding the launch key of a session the module hosts. Otherwise it gets `401`, and nothing is read from the vault or sent upstream. The gateway also refuses a connection from an address other than loopback. |

Any local account can open connections to these ports without a token. At the Antigravity
gateway such a connection takes none of the 256 places of the hosted sessions: at most 32 may
wait to show a key, each for 5 seconds, and further ones are refused with `503`. A program
that keeps those 32 taken can still delay the first request of a new connection.

The vault relay is not a loopback endpoint. It is a Unix domain socket,
`vault-relay/relay.sock` in the module's data folder, whose folder is owner-only (0700)
and socket 0600. When that path is too long for a socket, the folder is a private one
(`ck-relay-` and a digest of the data folder's path) in the user's runtime folder or the
system's temporary folder. The module uses it only if this user owns it, nobody else can
enter it, it is no link, and no other account can replace it; it removes it when it stops.
On Windows the relay is a named pipe that grants access only to the current user's
security identifier (SID) and refuses remote clients. A connection must
present a valid launch token first; one presenting an unknown or revoked token is closed without
an answer. Every request on that connection is limited to the token's allowlist. The
plugins in the OpenCode 2 server and in Pi read the relay's address and token from their
launch environment and remove both.

On Windows a plugin cannot verify the relay's owner before it sends its token. A local
user who learns the pipe name may be able to impersonate the relay while it is down.

The holders, the gateway, the MCP server and the vault relay compare tokens and keys in
constant time: one of the wrong length is refused at once, and one of the right length
is compared without stopping at the first differing byte. A Pi head's launch token is
checked against the hash its holder's record keeps.

### Daemon-attested identity

The daemon attests each module's identity. Normally the daemon starts the module with
an inherited registration channel, a connection the daemon opened for that launch,
which the module adopts at startup and makes close-on-exec before it starts any holder
or host. The daemon's module entry must enable `registration_channel` so the vault can
attest the module's own claims. Without that channel the module falls back to a launch
nonce: the daemon passes it on an inherited pipe rather than in the environment, and
the module reads it once at startup through `subc_os::launch_nonce` and sends it when
it connects. The command line, never the environment, picks which module the process
is, and each module's outgoing routes (to core, routing, tool providers and the
compaction provider) are attested with its own identity.

Operations that need a specific caller check the principal and scope stamp the daemon
put on the route, never a field in the request: a session's owner, the senders and
readers its plan names, its compaction provider, who may read an event through
`events_get`, and who may ask `diagnostics.findings`.

On macOS a same-user debugger can attach to a process without hardened runtime and
use its registration channel or read its nonce from memory, so placed binaries should
be signed with hardened runtime and without `get-task-allow`.

### Hosted programs

Each OpenCode 2 server runs with a private home, configuration, data and temporary
folder. A plugin, including an auth plugin, can act for every session on its own
server, not only the one whose request it handles. Both servers use the same module
identity and can have the same auth plugins; they are not separate credential principals.
Inherited `OPENCODE_*`, `SUBC_*` and `THALAMUS_*` variables and common provider
keys are cleared. To prevent OpenCode from loading project configuration, the
module sets `OPENCODE_DISABLE_PROJECT_CONFIG` and `OPENCODE_CONFIG_PROJECT_DISABLE`
to `true`. External skills are off, and every built-in tool is removed.
The module runs tools from the session's plan through their providers under the
session's scope. The plugin token stays out of the
shell the model's tools run in (`bridge_token_reaches_bridge_only_through_inherited_fd`
and `real_opencode2_bridge_token_stays_out_of_tool_shell` in
`thalamus-harness-opencode`). The holder copies OpenCode's output into its host log.
For hosted Pi it uses stdout for its control protocol and copies stderr into a separate log.
The holder masks whichever launch secrets apply to these logs: the OpenCode password
and its Basic authorization form, the plugin token, the Pi launch token and the vault relay
token. The log copier's `secrets_never_reach_the_log` test checks the password and Basic
authorization form. Other credentials and conversation content the host prints can
remain in the log; review it before sharing it.

OpenCode can still load machine-wide settings even with project configuration disabled.
Thalamus refuses to launch a new OpenCode 2 server if its system configuration directory
contains any entries or a macOS managed OpenCode preferences file exists. It reports the
path without reading the configuration. This check does not stop servers already running.

Unattended OpenCode sign-ins discard both output streams. The module logs and reports
fixed failure reasons, not command output that could include the vault relay bearer or
another credential. Launch-facts sidecars keep digests of the environment, provider and
authentication settings, and login configuration. Retiring a plaintext sidecar does not
change the comparison digest used to place an unchanged server.

The OpenCode 2 server that converts an OpenCode 1 chat for an import gets a private home and
configuration too, but no plugins, sign-ins or access to the vault relay. It listens on
loopback behind a password that is made for this run, and it sees a copy of the one chat.

A hosted Pi head's environment is built from nothing
(`a_hosted_head_resumes_its_session_file_with_a_private_environment` in
`thalamus-harness-pi`), and its configured `env` may not set the variables the launch
sets or any module launch variable. Pi's own built-in tools are switched off by the
extension, and plan tools run in the module.

Claude Code runs as `claude -p` with a cleared environment that holds only what the
module sets: its session's private home, XDG, temporary and configuration folders, a
fixed `PATH` and `LANG`, the file it reads each run's model and effort from, settings
for Claude Code's own behaviour (such as no automatic compaction, updates, telemetry
or error reporting), the gateway's address and its launch key. The module's MCP server
serves the session's plan tools and `submit_result` for a structured-output run in
`submit_tool` mode.

To stop a host, the module and the holders use the child process they started or,
where the system has one, a verified process handle, and they refuse a target whose
recorded identity no longer matches (`process_identity::tests::signal_refuses_reused_pid`).
Where they fall back to a pid (on macOS, or on Linux without process handles), the
identity check and the signal are separate steps, so a pid reused between them could
be signalled. These measures keep module secrets away from the tools the model runs;
they do not confine what those tools can do as the user.

### Files

The stores are owner-only through `cortexkit-store`. The holders folder
(`holders/` in the module's data folder), each Claude Code session's private folder
and the hosted-head records are owner-only
(`pi_hosted::tests::add_list_and_remove_manage_owner_only_records`). This protects
against other users, not against processes running as the same user.

Conversation content lives in the hosts' stores: the OpenCode 2 databases under
`opencode2-server/` and `opencode2-worker-server/` in the module's data folder, each
Pi head's session journal, and each Claude Code session's journal,
`claude-code/sessions/<id>/config/projects/<project>/<session-id>.jsonl` in the module's
data folder. The module's own store holds message indexes and digests, uploads,
compaction views (which include summaries of the conversation), published event
bodies and message bodies Pi reported before its journal held them. Import also writes
module-owned copies: `imports/staging/` can contain a staged native image, and
`imports/<list-id>.entries.json` contains mapped conversation parts; both are deleted with
the chat. Keep all of them out of diagnostic bundles.

The whole text of a tool result that was cut for the model is written in plain text to
`tool-outputs/thalamus-harness/` beside the module's data folder, also when the deployment
keeps sealed history. It is owner-only, stays for up to seven days and is in no backup. Text
that a `post_tool` hook removed isn't in it. The note in the result has the file's path, and
with it the account's name, like any tool output that shows a path; the module's own logs and
events have neither the text nor the path.

OpenCode full transcript windows fail without returning a partial window after 256 MiB
or 50,000 rows; intake catches up in resumable batches of at most 64 MiB or 10,000 rows.
Repeated page cursors are refused. SSE parsing caps both an unfinished line and event
at 64 MiB; events above the 1 MiB forwarding limit are recovered by a catch-up read.
Each session's live queue holds at most 4,096 events or 1 MiB; overflow also requests a
catch-up read rather than applying incomplete live changes. Moved-row files are capped
at 4 GiB and 2,000,000 rows, with a 64 MiB line cap and 1 KiB message ID cap.

Each session can reserve 1 GiB across at most 2,000 uploads, counting open uploads and
those committed in the last 30 days. Retention sweeps remove committed uploads not
referenced by any accepted send once they are 24 hours old. Once OpenCode 2, Pi or Claude
Code stored a sent file with its message, and its copy has the same SHA-256, the module
drops its own bytes, and the upload no longer counts. Reads then take the bytes from the
harness's store, and check each message against the digest taken when it came in. A send
that names the upload again gets the bytes from there, checked by SHA-256, or is refused
`upload_gone`. The module keeps its copy where the harness changed the file (Pi and Claude
Code make a large picture smaller), and on Antigravity, which keeps a person's picture as
a loose file. That copy stays until the session is retired.

### What a same-user process can and cannot do

A process running as the same user **can** read every owner-only file: the stores, the
OpenCode 2 database, Pi's and Claude Code's session journals, the daemon's connection
file, the holder records and each Claude Code session's `mcp-config.json`. Where the
operating system permits it, it can also read the environment and memory of the
module, the holders, the hosts and the Claude Code processes, and with them the
OpenCode 2 server's password, launch keys and tokens, the relay token, and any
provider credential the gateway or a host's auth plugin holds at that moment. With
those it can call the endpoints above. It can alter owner-writable configuration and
binaries.

It **cannot** act as `thalamus-harness` towards the daemon merely by claiming the
name: that identity comes from the daemon's attestation, through the registration
channel the daemon hands the module or, without it, the module's launch nonce.

Protect the daemon, the module binary, its data folders and the user account as one
trust boundary.
