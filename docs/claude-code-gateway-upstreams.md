# Claude Code gateway upstreams

Claude Code still sends every model request to Agent Runner's loopback gateway. The
gateway authenticates the launch key, renders the plan and compaction view, then chooses
the upstream for the credential routing selected. It never launches Claude Code directly
against a company endpoint.

## Credential integration boundary

`claude_code::gateway::UpstreamSource` supplies an `Upstream` for a chosen credential id.
The production source currently returns only `Subscription`; the existing scoped vault
read still supplies its OAuth token. There is no `llm-gateway` vault reader and no
`anthropic.messages/gateway` routing declaration yet. Those require the vault and routing
contract releases first: the vault must publish scoped gateway metadata and routing
must accept the `gateway` auth method before this host declares it. Gateway metered
billing also requires a catalog entry that prices metered requests for the
`(anthropic, gateway)` provider/auth-method pair. The `test-support` source
`TestUpstreams` supplies company
endpoints for synthetic credentials without changing either production decoder.

`Upstream::Gateway(GatewayUpstream)` holds the planned non-secret endpoint fields:

- `base_url`: HTTPS, or HTTP on a loopback IP or `localhost`; a host and optional port
  and path prefix, without userinfo, query, fragment or trailing slash;
- `hosts`: exactly the endpoint's host;
- `auth`: a header name and `AuthScheme::Bearer` or `AuthScheme::Raw`;
- `headers`: fixed, non-secret header names and string values.

The credential secret is separate and is sent only in `auth.header`, marked sensitive.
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
token or report an OAuth vault failure. A gateway 429 uses `account_limit_exhausted`,
including retry milliseconds, seconds or an HTTP-date when supplied. Other responses
reach Claude Code unchanged.

The payer row uses the catalog provider **`anthropic`**, the model id as sent,
`charge_basis: metered_api`, and the gateway credential id as `auth_selection`. A plan
stated on that exact credential retains `subscription_included` instead. The company
provider id is not the pricing provider.

## Managed policy

Before admission and every process launch, the host re-reads Claude Code 2.1.318's fixed
`managed-settings.json` path and the sibling `managed-settings.d/` folder:

- Linux: `/etc/claude-code/managed-settings.json`
- macOS: `/Library/Application Support/ClaudeCode/managed-settings.json`
- Windows: `C:\Program Files\ClaudeCode\managed-settings.json`

The file is read first, followed by the folder's non-hidden, lowercase `.json` files
and symlinks in filename order (JavaScript UTF-16 order); subfolders are not read.
Later documents override scalars and individual `env` entries, while permission-denial
arrays combine, so an empty later array does not clear an earlier denial. Omitted or
ignored fields keep the earlier value. Missing files and folders are allowed.
Unreadable or malformed policy, managed base URL/API key,
disabled hooks (`disableAllHooks: true` or restrictive `allowManagedHooksOnly`),
Model Context Protocol (MCP) denials targeting the `thalamus` server or
its tools, and forced login/provider policies refuse the host
as `host_policy_refused`, naming the setting and its document, and degrade module health.
`allowManagedHooksOnly` restricts hooks for `true`, `"true"`, or invalid non-null values;
`false`, `"false"`, and an unset/null value do not add a restriction. Our `--plugin-dir`
plugin is not a managed plugin, so its compaction hook cannot run under this restriction.
A later clean
launch check clears that health reason. Managed bearer tokens and `apiKeyHelper` are
allowed: they do not authenticate a request without our launch key and their credential
headers are removed before forwarding.

For policy invisible in those documents, a process exiting before a gateway request reports
`host_policy_refused` with its first stderr line retained in diagnostics and health.
Model output without a gateway request, or a request offering none of the plan's tools,
also refuses the run and stops the process. These guards reuse stdout, process exit and
first-request signals rather than adding a launch timer.
