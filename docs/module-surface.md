# Module surface

Both binaries are started by the subconscious daemon, which appends
`--subc <connection-file>` and sets `SUBC_MODULE_ID`. Neither is meant to be run
by hand except for the offline flags below. Management requests reach a module
through the daemon as `{"method": "<op>", "params": {...}}`, and a successful
reply is `{"result": ...}`. A refused management request is an error frame with a
`code` and a `message`.

## 1. `ck-thalamus`

### 1.1 Command line

| Invocation | Effect |
|---|---|
| `ck-thalamus --subc <connection-file>` | Start the gateway. |
| `ck-thalamus --version`, `-V` | Print `ck-thalamus <version> (commit <sha>)` and exit; a build from a modified tree prints `(dirty)` and one whose commit could not be read prints `(commit unknown)`. |
| `ck-thalamus --migration-chains` | Print the store migration chains this build applies, as `{"<namespace>": <highest version>}`, and exit without opening any store. |
| `ck-thalamus --help`, `-h` | Print usage and exit. |
| `ck-thalamus restore-install <restored-db> [--into <dir>]` | Place a store Engram restored over the stopped gateway's store; see [the gateway README](../crates/thalamus-module/README.md#operator-placing-a-restored-store). |

Help, version and migration chains are answered before any file is read or socket
opened. Proven by `tests::migration_chains_flag_prints_every_chain_as_json`.

### 1.2 Environment

Configuration is read from the environment, which the daemon entry's `env` block
sets (see [`examples/subc.jsonc`](../examples/subc.jsonc)).

| Variable | Default | Effect |
|---|---|---|
| `AIPROXY_LISTEN` | `127.0.0.1:8378` | Listen address, a bare port or a loopback `host:port`. A non-loopback address is refused at startup. |
| `AIPROXY_TRANSFORM_TARGET` | `magic-context` | Module id of the context transform. An empty value installs none, and the gateway forwards every request unchanged. |
| `AIPROXY_STATE_DIR` | `<data home>/cortexkit/<module id>/aiproxy-state` | Failure state, decision log and the development store fallback. |
| `AIPROXY_CAPTURE_DIR` | unset (capture off) | Request and response capture folder. |
| `AIPROXY_RESPONSE_DUMP_DIR` | unset (off) | Raw Magic Context requests and responses for each pass. |
| `AIPROXY_UPSTREAM_CREDENTIALS` | unset (off) | `1` installs the credential clients for module-launched Claude Code sessions. |
| `AIPROXY_CONTEXT_LIMIT_TOKENS` | `167000` | The context-fill denominator for a standard request. A request offering the `context-1m` beta uses 1,000,000. |
| `AIPROXY_MAX_REQUEST_BODY_BYTES` | 64 MiB | Request body cap. |
| `AIPROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT_SECS` | `120` | Wait for upstream response headers before answering 504. |
| `AIPROXY_MAX_CONCURRENT_CONNECTIONS` | `256` | Connections served at once. |
| `AIPROXY_UPSTREAM_HTTP` | unset | Send upstream over plain HTTP to this `host:port`. For hermetic tests only. |

`<data home>` is `$XDG_DATA_HOME`, or `~/.local/share` when that is unset.

### 1.3 Management operations

| Operation | Kind | Params | Result |
|---|---|---|---|
| `proxy.status` | query | none | The status object (§2). |
| `session.resolve` | query | `instance_token` | `{session_id, last_traffic_ms}` for the parent conversation that token's traffic binds to, or `{session_id: null}` for an unknown token. Exact match only. |
| `session.command.enqueue` | mutate | `instance_token`, `command` (`"wrapup"`), optional `keep` | `{status: "queued" \| "already_queued", command_id, command, keep, clamped, expires_at_ms}`. `keep` defaults to 20 and is clamped to 5..100. |
| `instance.register` | mutate | `instance_token`, `native_session_id`, `credential_source: "claustrum"`, `provider: "anthropic"`, `harness: "claude-code"`, `model`, `lifetime_ms` | `{expires_at_ms}` |
| `instance.renew` | mutate | `instance_token`, `native_session_id`, `lifetime_ms` | `{expires_at_ms}` |
| `instance.admission` | mutate | `instance_token`, `native_session_id`, `status: "admitted" \| "refused"` | `{status}` |
| `instance.unregister` | mutate | `instance_token`, `native_session_id` | `{status: "unregistered"}` |

Error codes, a closed set per operation:

| Code | When |
|---|---|
| `invalid_request` | An undecodable body, a missing `instance_token` for `session.resolve`, or invalid `session.command.enqueue` params (unknown fields are refused). |
| `unknown_method` | Any other method name. |
| `store_unavailable`, `command_queue_full` | `session.command.enqueue` could not store the command. |
| `unauthorized_caller` | An `instance.*` call from any principal other than the daemon-attested `reserved:thalamus-harness`. |
| `upstream_credentials_disabled` | An `instance.*` call on a gateway without credential clients. |
| `invalid_registration` | `instance.*` params that do not decode or name another source, provider, harness or status. |
| `upstream_credential_unavailable` | The registry refused the call. |

Proven by `tests::session_resolve_returns_null_for_unknown_token`,
`tests::command_enqueue_validation_is_strict`,
`tests::management_counts_bound_unbound_and_unknown_operations` and
`gateway_tests::instance_management_requires_exact_daemon_harness_principal`.

### 1.4 Health

The daemon's `health.check` gets `Ok` or `Degraded`, never `Failing`, while the
process can answer: a `Failing` verdict could make supervision restart a listener
that is still serving. `Degraded` can still mean every managed turn is being
refused, so read the detail. The first matching cause is reported:

| Detail | Cause |
|---|---|
| A TLS root-store reason | The upstream client has no native root certificates. |
| `value leg off: <class> (<detail>)` | The Magic Context transform is configured (`AIPROXY_TRANSFORM_TARGET`) but not installed. `<class>` is `store_boot_failed`, `consumer_connect_failed` or `attach_epoch_mismatch`. |
| `guidance off: smoke pending recovery` | The guidance check failed; it is retried without a restart. |
| The store error, or `state store unhealthy` | The managed store failed to open. |
| `reduce tool refused: ...` | The latest request's `ctx_reduce` schema did not match the pinned shape, so reduction is off. |

Proven by `tests::health_degraded_never_failing_when_store_down`,
`tests::health_degraded_when_value_leg_off_despite_store_ok`,
`tests::health_degraded_when_native_tls_roots_missing` and
`tests::health_degraded_when_reduce_tool_refused_and_recovers`.

### 1.5 Loopback endpoints

The listener also answers `POST /thalamus/v1/compaction-cut` and
`POST /thalamus/v1/steers/{take,report,unreported}` locally for the Claude Code
plugin. Their statuses are in the [refusal contract](refusal-contract.md#8-endpoints-answered-locally).

## 2. `proxy.status`

Counters count since the process started unless the field says otherwise. A
section that is `null` was not measured: no transform is configured, or the part
it describes has not started. A `null` section is not a zero.

### 2.1 Identity and files

| Field | Meaning |
|---|---|
| `listen`, `bound_addr` | The configured spec and the address actually bound. |
| `capture_dir`, `capture_write_failures` | The capture folder (`null` when off) and writes that failed after it opened. |
| `decision_log_path`, `decision_log_dropped_rows`, `decision_log_write_failures` | The current decision log file; rows refused because the writer was behind; rows the writer could not write. |
| `state_path` | The failure-state file. |
| `storage` | `{ok, store_path, descriptor_source, error}`. `descriptor_source` is `daemon` or `dev-fallback`. `null` before the store opens. |
| `upstream_credentials` | `native_shape_unverified` when the credential clients for module-launched sessions are installed, `disabled_or_unavailable` otherwise. The value names only whether the clients are installed; it does not report the outcome of the request-shape check in the [refusal contract](refusal-contract.md#5-credential-refusal-reasons). |
| `management_requests`, `management_callers` | Management requests served, by operation and by the caller principal the daemon stamped. |

### 2.2 Failures

| Field | Scope |
|---|---|
| `failure_history` | `scope: "lifetime_persisted"`: `failure_count`, `last_error`, `last_failure_at_ms`, `last_ok_at_ms`, kept in the failure-state file across restarts. |
| `current_boot` | `started_at_ms` and the same fields counted from this start. `last_error` and `last_failure_at_ms` are `null` when this boot has recorded no failure. |
| `failure_count`, `last_error`, `last_failure_at_ms`, `last_ok_at_ms` | The lifetime values again, kept for older readers. |

Proven by `tests::status_snapshot_separates_lifetime_history_from_current_boot`.

### 2.3 Context management

| Field | Meaning |
|---|---|
| `transform_configured` | A transform target is set. |
| `transform_installed`, `value_leg` | Whether it is installed, and its class: `installed` or one of the failure classes in §1.4. `null` before installation resolves. |
| `attach_epoch_check` | `{status, detail, observed_at_ms, rechecks}`. `status` is `ok`, `value_skew`, `unreachable` or `structural`. |
| `guidance_smoke` | `{enabled, detail, observed_at_ms, retries}`. |
| `transform` | Per-turn outcomes (§2.4). `null` without a transform. |
| `deadline_trips` | `{nonemergency, emergency}` transform deadline expiries. |
| `cache_ttl` | `{authored, provider_default, inherited, rejected, last_rejected, last_authored}`: what became of Magic Context's cache-lifetime policy. `rejected` means the gateway could not place a lifetime Magic Context asked for. |
| `mid_latency` | Message-id store timing measurements. |
| `ctx_commands` | `{durable, current_boot, snapshot_error}` for deferred commands. `durable` reads the store; `current_boot` counts this start. |

### 2.4 `transform`: per-turn outcomes

**Denominator: `turns_observed`**, every turn this boot classified, counted before
its outcome. `rewritten + passthrough + unavailable + raw_only_fence + peer_refused`
equals it; a larger `turns_observed` means a turn was classified under a label
this build does not count.

| Field | Meaning |
|---|---|
| `rewritten`, `passthrough`, `unavailable`, `raw_only_fence`, `peer_refused` | Outcomes, defined in the [refusal contract](refusal-contract.md#2-transform-outcomes). |
| `last_unavailable_reason`, `last_raw_only_fence_reason` | The newest reason for each; `null` if none this boot. |
| `refusals` | Turns refused with 503 after a failed transform pass, a guidance refusal or a provider rejection of a rewritten body. Refusals that happen before any transform (no transform installed, no project scope) are not counted here. |
| `raw_retries`, `last_raw_retry_status` | Rewritten bodies the provider rejected with 400 or 422, and the newest status. Despite the field names, these turns are refused, not re-sent. |
| `upstream_429` | Upstream 429 responses, whatever their cause. |
| `slow_passes`, `last_slow_pass` | Passes that took 5 seconds or more, with the newest `{wall_ms, outcome}`. |
| `binding_controls_set`, `binding_controls_preserved`, `binding_controls_failed` | Rewritten turns that got the thinking-binding control, kept the client's own, or could not take it. |

### 2.5 Request observations

| Field | Denominator |
|---|---|
| `subagent_parse_miss` | Subagent requests whose working directory could not be parsed. |
| `compaction_seen` | Summary requests refused while context management is configured. |
| `transcript_reads` | `{before_compaction, after_compaction}`: model reads of Claude Code's transcript seen in requests, on every Messages request whether managed or not. |
| `context_1m_seen` | Requests carrying the `context-1m` beta. |

### 2.6 `ctx_reduce`

**Denominator: `armed`**, forwarded responses watched for reduction calls. Every
other counter starts from a reduction call appearing in a watched response, so
all zeros with `armed` above zero means no reduction was requested; all zeros with
`armed` at zero means none was watched.

| Field | Meaning |
|---|---|
| `intercepted`, `parse_failed`, `last_parse_error` | Calls read from responses; responses that could not be parsed. |
| `queued`, `queue_dropped` | Calls handed to the delivery queue; calls the full queue dropped. |
| `server_queued`, `server_noop`, `server_duplicate`, `enqueue_failed` | Magic Context's answers, and deliveries that gave up. |
| `resolved` | Queued calls whose delivery reached a verdict. `queued - resolved` is work in flight, or lost if it persists with nothing in flight. |
| `tool_unauthorized`, `tool_refused_now` | Requests that offered a tool named `ctx_reduce` with a schema this build refused; and `true` when the most recent request offering that tool name was refused. |

## 3. `ck-thalamus-harness`

### 3.1 Command line

| Invocation | Effect |
|---|---|
| `ck-thalamus-harness --subc <connection-file>` | Start the module. |
| `ck-thalamus-harness --pi-heads --subc <connection-file>` | Start the separate `thalamus-pi` head runner instance. |
| `ck-thalamus-harness --version`, `-V` | Print the version line and exit. |
| `ck-thalamus-harness --migration-chains` | Print the applied store migration namespaces and versions as JSON and exit. |
| `ck-thalamus-harness --help`, `-h` | Print usage and exit. |
| `ck-thalamus-harness restore-install <restored-db> [--into <dir>]` | Place a store Engram restored over the stopped module's store; see [the module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store). |
| `ck-thalamus-harness pi-head add --data <thalamus-pi folder> --name <head> --session-file <file>` | List a Pi head for `thalamus-pi` to run headless; see [Hosted Pi heads](#hosted-pi-heads). |
| `ck-thalamus-harness pi-head remove --data <thalamus-pi folder> --name <head>` | Stop and unlist a hosted Pi head. |
| `ck-thalamus-harness pi-head list --data <thalamus-pi folder>` | Print each listed head as one JSON line. |

Exactly one command is accepted. An unknown argument is refused before the launch
nonce, the connection file or the daemon is touched. Proven by
`unknown_flag_is_refused_before_any_io` and `version_and_migration_chains_are_offline`
in `crates/thalamus-harness-module/tests/cli.rs`.

#### Pi heads instance

SUBC must add a **reserved** daemon module entry with id `thalamus-pi`, the same
placed executable as `thalamus-harness`, and exactly `args: ["--pi-heads"]`.
The daemon appends `--subc <connection-file>` as usual. Its principal is
`reserved:thalamus-pi`; no environment variable, including `SUBC_MODULE_ID`,
selects the mode. The default data directory is
`~/.local/share/cortexkit/thalamus-pi/` (or
`$XDG_DATA_HOME/cortexkit/thalamus-pi/`):

| Resource | Path relative to the Pi data directory |
|---|---|
| Store supplied in HELLO_ACK | `store.db` |
| Operator config (optional; `{}` or a `hosted_heads` section, see below) | `config.json` |
| Executable pin directory | `host-supervisor/` |
| Fleet diagnostics | `logs/` |
| Engram catalog | `engram-catalog.json` |
| Hosted head list, one owner-only record per head | `hosted-heads/<name>.json` |
| A hosted head's Pi agent folder, and its Pi's stderr (`pi.stderr`, the previous run's in `pi.stderr.previous`) | `heads/<name>/agent/`, `heads/<name>/` |
| Process records of running hosted heads | `hosted-heads-processes/` |
| The Pi extension placed for a deployed build | `pi-extension-<first 9 hex digits of its commit>/` |

Pi mode ignores `THALAMUS_HARNESS_CONFIG` and all OpenCode launch settings. It
validates the store's module id and directory before opening it, and pins only
inside its own directory after acquiring its store lease. On Linux the supervisor
uses `/proc/self/exe`; platforms that require a pinned executable copy use the
separate directory above, so one instance's pin cleanup cannot remove the other's.
Session references use runner `thalamus-pi` and harness `pi`. Its backup catalog
declares only `thalamus-pi/store`, `thalamus-pi/store-high-water`, and
`thalamus-pi/removals`.

This initial identity registers only a refusing Pi head host, never an OpenCode
host. Its describe lists the required role operations and **no optional groups**:
the Pi transport, codec and extension halves are not implemented yet. The single
list of withheld head groups and their enabling slices is
`PI_GROUP_OMISSIONS` in `crates/thalamus-harness-module/src/runner.rs`.
It claims none of the OpenCode module's reserved capabilities, app-reader surface
or routing declarations. The OpenCode describe and backup catalog are unchanged.

#### Hosted Pi heads

A Pi head attaches to `thalamus-pi` from inside Pi: the Thalamus extension reads the
head discovery file and opens the session there. A person can run such a Pi in a
terminal. A head listed with `pi-head add` is run by `thalamus-pi` itself instead, with
no terminal, and is kept running. Attach, adoption and sends are the same either way.

`pi-head add` checks that the session file is a Pi session file, and that the head's
agent folder `heads/<name>/agent/` exists (as `pi-head.sh init <name>` makes it), turns
Pi's compaction and cache warming off in its `settings.json`, and holds only
anthropic-auth's vault placeholder in its `auth.json`. It refuses a head otherwise,
naming the file and setting, and also refuses a name already listed or a session file
another head runs. A name is `^[a-z0-9][a-z0-9_-]{0,39}$`. The command works whether
the module is running or not; a running module reads the list every two seconds,
starts added heads and stops removed ones with the Pi launcher's stop ladder (stdin
closed, then SIGTERM, then SIGKILL).

For each listed head, `thalamus-pi` starts

```
<pi> --mode rpc --session <session file> --no-extensions -e <data>/pi-extension-<commit>/index.mjs -e <anthropic-auth>
```

in the working directory the session file's header records. `<commit>` is the first nine
hex digits of the running build's own commit. A build that names none (a dirty build), or
a build with no extension folder placed for it, starts no head and logs a warning naming
the folder. `<anthropic-auth>` is the single string entry ending in
`@cortexkit/pi-anthropic-auth` in the `packages` of the person's
`~/.pi/agent/settings.json`, resolved from that folder and read again at every start;
none, or more than one, starts no head and logs a warning saying so. The
environment is built from nothing: `PATH` (the configured Node folder, then
`/usr/bin:/bin`), `HOME` (the module's own `HOME`), `PI_CODING_AGENT_DIR` (the head's
agent folder), `THALAMUS_HEAD_DISCOVERY_FILE` (the file the module published),
`PI_ANTHROPIC_AUTH_FILE` (`~/.pi/agent/anthropic-auth.json`), and the configured `env`.
A head whose Pi exits is started again after a delay of one second, doubling with each
start that fails or exits within a minute, at most a minute. Every start, exit and
stop is logged under the `pi_hosted` target with the head's name and the exit status.
Pi's stdout is read for as long as it runs: extension notices and errors are logged
with the head's name, and an extension question (choice, confirmation, text, editor)
is answered as cancelled, since no person is there to answer it. Pi is the only
writer of its session file. Hosted heads need the Pi launcher's process control, which
runs on Linux and macOS.

The heads start only with a `hosted_heads` section in `config.json`; without one,
`thalamus-pi` starts none and logs that once at start:

```json
{
  "hosted_heads": {
    "pi": "/Users/<person>/.local/share/pi/releases/1.5.0/node_modules/.bin/pi",
    "node": "/Users/<person>/.local/share/pi/node/v24.21.0/bin",
    "env": {
      "CLAUSTRUM_SUBC_CONNECTION": "/Users/<person>/.local/share/cortexkit/run/subc-connection.json"
    }
  }
}
```

| Field | Meaning |
|---|---|
| `pi` | The Pi executable, an absolute path. |
| `node` | The folder holding the Node binary Pi runs on, an absolute path; the first `PATH` entry. |
| `env` | Further variables for the extensions Pi loads, as `opencode2.hosts.env` gives them to the OpenCode 2 server's plugins. It may not set `PATH`, `HOME`, `PI_CODING_AGENT_DIR`, `THALAMUS_HEAD_DISCOVERY_FILE` or `PI_ANTHROPIC_AUTH_FILE`, nor any `THALAMUS_BRIDGE_*` or `THALAMUS_PI_*` name, which would make the extension take its module-launched path instead of attaching. |

anthropic-auth reaches the vault through Claustrum's connection file, named by
`PI_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE` or, failing that, `CLAUSTRUM_SUBC_CONNECTION`;
without either it looks for `subc-connection.json` under `XDG_RUNTIME_DIR` (not set for
a hosted head) and then `~/.local/share/cortexkit/run/`. Its enrollment file, which
holds the token that identifies anthropic-auth to the vault, is named by
`PI_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE`, or found under
`$XDG_STATE_HOME/cortexkit/anthropic-auth/` (`~/.local/state/...` without it). Set in
`env` whichever of these isn't at its default place. `PI_SKIP_VERSION_CHECK` and
`PI_TELEMETRY` can be set there too, since nothing else gives them to a hosted head.
Refusals name the field: a relative `pi` or `node`, an unknown field, or an `env` name
above.

### 3.2 Configuration

The OpenCode instance reads a JSON file named by `THALAMUS_HARNESS_CONFIG`. Top-level keys:
`executable` and `plugin` (OpenCode 1, both required), `allowed_roots`,
`session_events`, `providers`, `opencode_rows`, `mc_ui` (`enabled`, optional
`connection_file`) and `native_tools`. Any other key is refused by name.

### 3.3 Management operations

| Operation | Kind |
|---|---|
| `events_get` | query |
| `session.transcript_page`, `session.transcript_watch` | query |
| `session.display_read`, `session.display_watch` | query |
| `session.details` | query |
| `session.enqueue_user_message`, `session.stop` | mutate |
| `upload.status` | query |
| `upload.begin`, `upload.chunk`, `upload.finish`, `upload.abort` | mutate |

The five app-reader session queries above are admitted from daemon-authored `route.bind`
metadata on the `thalamus-harness` management surface:

| Caller | App-reader queries | Send and stop | Uploads |
|---|---|---|---|
| Verified `operator_app` with `app: "alfonso-desktop"` | Allowed, as a local operator | Only through its principal's own rule | Only through its principal's own rule |
| Unscoped `callosum` principal | Allowed | Allowed | Requires a paired-device identity with a valid fingerprint |
| Unscoped local `direct` principal (development admission) | Allowed | Allowed | Allowed with the shared development fingerprint |
| Other callers | Refused | Refused | Refused |

The module declares `operator-app/v1` to receive the daemon's verified desktop
stamp. The stamp only adds: the principal-based rules are checked first, and a
route they refuse is still admitted to exactly those five reads when it carries
the desktop stamp, whatever its principal or scope. So while the local `direct`
admission is on for development, a desktop connecting directly keeps everything
it has today, and once that admission is off it can read and nothing else.
Refusals use `carrier_op_not_permitted`. An absent stamp, or one naming another
app, leaves the existing rules unchanged. The desktop is classified as an
operator, not a paired device: no device fingerprint or upload ownership is
invented for its process id.

The `llm-runner/v1` role ops are served on session-bound routes beside these; see
[the harness module as an llm-runner](harness-llm-runner.md), which also defines the
`harness.host_start` extension. Any other method is refused as `invalid_request`.
Delivery receipts are defined in the [delivery receipt contract](delivery-receipt-contract.md).
The module also serves the `agent-data/v1` internal service to Entorhinal only;
see [agent data](agent-data.md).

### 3.4 Health

`health.check` answers `Ok` or `Degraded`, never `Failing`. The detail is the
first not-ready component, and the metrics report each one separately as
`{ready, reason}`: `store`, `lease`, `migration`, `control`,
`host_readiness`, `bridge_handshake` and `observation_quality`, plus
`native_tools` when configured. Proven by
`health::tests::health_separates_components_and_never_fails`.

`lease` is brought up to date as each health report is built, with no timer: it
reads the store's writer fence on a read connection, bounded to one second, and
reports the lease lost once a newer writer has stamped a higher epoch:
`health::tests::health_report_reads_the_writer_fence_without_a_timer`.
