# Security policy

## Local gateway listener

The gateway binds only loopback addresses. Loopback is **not** caller authentication:
other OS users and processes can connect to it. Provider forwarding still uses the
provider's authentication policy; the plugin endpoints have a separate credential.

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
