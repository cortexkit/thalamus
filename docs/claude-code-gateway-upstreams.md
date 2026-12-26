# Claude Code gateway upstreams

Claude Code still sends every model request to Thalamus's loopback gateway. The
gateway authenticates the launch key, renders the plan and compaction view, then chooses
the upstream for the credential routing selected. It never launches Claude Code directly
against a company endpoint.

## Credential integration boundary

The gateway uses routing's `account.method`, not the provider id's spelling, to
recognize a company gateway. It verifies the selected credential in the module-scoped
vault inventory: active, readable, in `llm-gateway`, serving Anthropic, and matching
the answer's provider and account. An absent vault account id uses the credential id.
The scoped read supplies both the one secret and its endpoint metadata. Missing,
malformed or refused gateway metadata fails closed; no subscription is substituted.
The gateway sends model requests only for an admitted live run. If no router is
configured, the gateway uses a subscription for that run, never a company credential.

A plan names a company gateway's model by the gateway's own provider id, for example
`{"provider": "acme-gateway", "model": "claude-opus-5-6"}`. The session keeps that name, and
routing is asked for an account with it. What the catalog says about the model, its limits and
its cache rules are looked up under `anthropic`, the provider the gateway serves. The billing
records and the provider that shortens the session's history get that name, too. The module
knows the gateways from the vault's listing. Until the vault has answered for the first time
after the module started, a plan naming any provider but `anthropic` gets a refusal that can be retried.

The manifest statically declares `anthropic.messages/gateway` runner-wide and for
Claude Code only. Every harness has its own narrowing entry: OpenCode 2 retains its
four `(wire_api, auth_method)` pairs and providers, Pi remains Anthropic OAuth only, and Claude Code has OAuth
and gateway with `explicit_providers: ["anthropic"]`. Routing matches a gateway to
that provider limit by what it serves, not by its own provider id. There is no
configuration switch. `UpstreamSource` and `test-support`'s `TestUpstreams` override
subscription metadata for stand-ins; production company metadata always comes from
the scoped read. Fusiform's model catalog must price metered Anthropic requests
authenticated with the `gateway` method.

`Upstream::Gateway(GatewayUpstream)` holds the endpoint fields:

- `base_url`: HTTPS (plain HTTP is allowed only on a loopback IP or `localhost`); a host
  and optional port and path prefix, without userinfo, query, fragment or trailing slash;
- `hosts`: an allowlist that must contain the endpoint's host (IPv6 brackets accepted);
- `auth`: a header name and `AuthScheme::Bearer` or `AuthScheme::Raw`;
- `headers`: fixed, non-secret header names and string values.

The credential secret is separate and is sent only in `auth.header`, marked sensitive.
Fixed header values are also marked sensitive and redacted in debug output.
Reserved transport headers, OAuth app/beta/version overrides, the auth header itself and
inline JSON configuration are refused in fixed headers. **Fixed `x-api-key` is always
refused.** A string cannot distinguish a placeholder from a second secret. Cloudflare's
stored-provider-key mode, where Cloudflare holds the real Anthropic key instead of the
caller supplying it, uses `cf-aig-authorization` alone here; a gateway that proves it
needs a dummy provider key will need an explicit typed vault field, not a guessed magic
string. Claude Code's own `x-api-key` is the launch secret and never goes upstream.

## Forwarding, errors and pricing

Subscription forwarding retains its OAuth header policy, beta additions and app header.
Company forwarding uses the shared API-key policy without OAuth additions, preserves
Claude Code's beta/version header lines, replaces its credential headers, adds the fixed
headers, and appends Claude Code's path and query to the gateway's path prefix. The body
rendering and response stream validation are unchanged.

A gateway 401/403 makes a typed `GatewayCredentialRefused` report. Routing emits its
existing `credential_refused` observation only when the still-held admission names that
exact credential/account and the `gateway` auth method. It does not refresh an OAuth
token or report an OAuth vault failure. Thalamus can read a bounded auth-error response
to report its structured `error.code` or `error.type` as `provider_code`, never the
free-form message. Claude Code receives the same 401 or 403 status with an error body
written by Thalamus, not the company's body. Response headers are allowlisted: only
content metadata, the request ID, and retry hints are eligible to pass through.
A gateway 429 uses `account_limit_exhausted`, including retry milliseconds, seconds or
an HTTP-date when supplied. Other response bodies retain the usual stream handling.

For a subscription, only a 401 (`authentication_error`) is reported to the vault as a
refused token, and the request is sent once more only if the vault already holds a
newer token. A 403 (`permission_error`) refuses the request, not the token: Claude Code
receives it as sent, and the vault is not told. Anthropic rotates the refresh token on
every exchange, so a needless report would make the vault refresh a token that works.

Thalamus keeps no quota reserve of its own for subscription accounts. Routing chooses
the account for every run, and a reserve is set in routing's settings (its per-account
quota floors and the share kept free for sessions a person talks to directly). A floor
set in a sign-in plugin such as anthropic-auth applies only to requests that plugin
chooses an account for itself; under routing, routing's settings decide. Without a
router, the gateway keeps the run's subscription or takes the first readable one and
checks no quota before a send.

The payer row uses the served catalog provider **`anthropic`**, the model id as sent,
and the gateway credential id as `auth_selection`. It carries no `charge_basis`: the
Spending Tracker values the call from the vault's record of that credential. Pricing
and the transcript join use that catalog provider; `auth_selection` identifies the
gateway key, so no second provider-id member is added. A missing
request-id header retains the existing response-message-id fallback for the row.

## Managed policy

Before admission and every process launch, Thalamus checks each place where Claude Code
looks for a policy on the computer. The system's own places are:

- macOS: the profile `com.anthropic.claudecode`, for the account
  (`/Library/Managed Preferences/<user>/com.anthropic.claudecode.plist`) and for every
  account (without `<user>/`)
- Windows: the text value `Settings` of the registry key `SOFTWARE\Policies\ClaudeCode`,
  in `HKLM` and in `HKCU`

Claude Code uses the highest-ranked place that has a policy. Thalamus checks each place by
itself and refuses for any of them, so a chat never depends on which one wins. The file is
`managed-settings.json`, with its sibling `managed-settings.d/` directory:

- Linux: `/etc/claude-code/managed-settings.json`
- macOS: `/Library/Application Support/ClaudeCode/managed-settings.json`
- Windows: `C:\Program Files\ClaudeCode\managed-settings.json`

Among the files, `managed-settings.json` is read first, followed by the folder's non-hidden, lowercase `.json` files
and symlinks in filename order (JavaScript UTF-16 order); subfolders are not read.
Later documents override scalars and individual `env` entries, while permission-denial
arrays combine, so an empty later array does not clear an earlier denial. Omitted or
ignored fields keep the earlier value. Missing files and folders are allowed.
Unreadable or malformed policy, managed base URL/API key, a switch to another provider
(`CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX` and the like), a `CLAUDE_CONFIG_DIR`,
disabled hooks (`disableAllHooks: true` or restrictive `allowManagedHooksOnly`),
Model Context Protocol (MCP) denials targeting the `thalamus` server or
its tools, and forced login/provider policies refuse the host
as `host_policy_refused`, naming the setting and its place, and degrade module health.
A managed proxy is allowed: Thalamus starts Claude Code with `NO_PROXY` for this computer, so
requests still reach the gateway, which sends them on by
[CortexKit's own proxy settings](module/thalamus-harness.md#behind-a-proxy). A managed
`no_proxy` that leaves out `127.0.0.1` takes that place and is refused. Claude Code is also
started with `CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST`, so it takes no provider, address or key
from a policy that Thalamus doesn't see, such as a Windows policy that counts inside WSL.
Monitoring that a company switches on for Claude Code (telemetry and hooks) isn't refused, and
covers Thalamus's sessions, too.
`allowManagedHooksOnly` restricts hooks for `true`, `"true"`, or invalid non-null values;
`false`, `"false"`, and an unset/null value do not add a restriction. Thalamus's `--plugin-dir`
plugin is not a managed plugin, so its compaction hook cannot run under this restriction.
A later clean
launch check clears that health reason. Managed bearer tokens and `apiKeyHelper` are
allowed: they do not authenticate a request without the gateway's launch key and their credential
headers are removed before forwarding.

If the process exits before a gateway request, diagnostics and health report
`host_policy_refused` with the fixed reason `process_exited_before_gateway: no gateway request`.
Thalamus discards the child's stderr because it can contain credentials or other private data.
Model output without a gateway request, or a request offering none of the plan's tools,
also refuses the run and stops the process. These guards reuse stdout, process exit and
first-request signals rather than adding a launch timer.
