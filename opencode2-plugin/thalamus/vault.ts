// The vault accessor an auth plugin finds on the process when Thalamus hosts it:
// `globalThis[Symbol.for("cortexkit.vault")]`, a function of the plugin's id (its
// enrollment-name prefix: `anthropic-auth`, `openai-auth`, `antigravity-auth` or
// `claustrum-auth`) that answers a client of common-auth's `ClaustrumScopedClient` shape.
// The client reaches the vault through the Thalamus module's vault relay, a Unix domain
// socket (a named pipe on Windows) only this user can open, with the token of this module
// start. The module answers under its own vault principal and gives each plugin only its
// own share of the vault's rows; an unknown id gets a client whose every call is answered
// `not_found`.
//
// The relay's address and token come from the launch environment, which the module builds
// for each host it starts. They are read once, when the plugin loads, and removed from the
// environment at once, so the tools an agent runs never inherit them. The hosted marker
// (`CORTEXKIT_VAULT_HOST=thalamus`) stays: it tells every auth plugin it runs hosted.
//
// Replies pass through as the vault wrote them, decoded exactly as claustrum-client decodes
// them, so a receipt carries the vault's own credential id, account id, project id, record
// version and expiry, and nothing the relay made up.
//
// Errors are plain `Error`s with fixed messages, never request parameters or material:
// - a vault refusal carries the vault's own `code`, `class` (`transient`, `permanent`,
//   `auth_required`, `context_overflow`) and `action` (`gone`, `reauth`, `retry`,
//   `reduce_and_retry`), as claustrum-client's `ClaustrumCredentialError` does;
// - while the relay is away (a module restart, a lost socket, no answer in time), a read
//   or a watch reconnects to the same socket with the same token and tries again, until
//   the outage deadline from the first failure (`OUTAGE_DEADLINE_MS`), past which it fails
//   `code: "vault_unavailable"`. A report or a login condition write
//   (`reportAuthFailureScoped`, `reportUsageScoped`, `reportCondition`, `clearCondition`)
//   is sent again only when it was never written: one lost after it was written may have
//   been applied, and fails `connection_closed`, or `timeout` when it went unanswered;
// - a code the relay passed from the vault's error lane, or `unavailable` when the module
//   couldn't reach the vault, carries only that `code`.
//
// opencode2-plugin/thalamus/vault.ts and pi-extension/thalamus/head/vault.ts are the same
// file: each host loads its plugin from its own folder, so neither can import the other's
// copy. Keep the two identical; the Pi extension's tests check that they are.
import { connect } from "node:net";
import type { Socket } from "node:net";

export const RELAY_ENV = "THALAMUS_VAULT_RELAY";
export const RELAY_TOKEN_ENV = "THALAMUS_VAULT_RELAY_TOKEN";
const ACCESSOR = Symbol.for("cortexkit.vault");

// How long a call waits for its answer. The module may read the vault's listing before it
// answers, and gives each vault request 10 s.
export const CALL_DEADLINE_MS = 25_000;
// How long opening the connection may take, including the relay's answer to the token.
export const CONNECT_DEADLINE_MS = 5_000;
// How long a read or a watch keeps trying to reach the relay, from the first failure of an
// outage: a module restarting comes back well within it.
export const OUTAGE_DEADLINE_MS = 300_000;
// How long a read that the vault refuses for now is tried again.
const REFUSED_READ_MS = 10_000;
// The wait before the first try again, doubled after each failure up to `RETRY_MAX_MS`.
export const RETRY_FIRST_MS = 100;
const RETRY_MAX_MS = 2_000;
// A watch opened again that runs this long, or passes a notice, has ended its outage: a
// later loss starts a new one.
const STEADY_MS = 10_000;

export type ReporterSource = "direct" | "relay_status_field" | "relay_message_parse";

// What claustrum-client's `getScoped` answers.
export type ServedCredential = {
  material: string;
  recordVersion: number;
  expiresAtMs: number | null;
  credentialId?: string;
  projectId?: string;
  accountId?: string;
  personId?: string;
  email?: string;
  orgName?: string;
  auth?: { readonly header: string; readonly scheme: AuthScheme };
  hosts?: readonly string[];
  invalidKey?: { readonly status: number; readonly errorCode?: string; readonly errorCodeField?: string };
  // A gateway's address and its fixed headers.
  baseUrl?: string;
  headers?: Readonly<Record<string, string>>;
};

export type AuthScheme = "bearer" | "raw" | "key" | "token" | "basic" | { readonly other: string };

export type ScopedInventoryRow = {
  readonly id: string;
  readonly provider?: string;
  readonly fusiformProviderId?: string;
  readonly hosts?: readonly string[];
  readonly resource?: string;
  readonly scopes?: readonly string[];
  readonly incarnation?: string;
  readonly planTierObservedAtMs?: number;
  readonly planTierSinceMs?: number;
  readonly tokenEndsAtMs?: number;
  readonly signedInAtMs?: number;
  readonly githubApp?: { readonly appId: string; readonly slug: string };
  readonly categories: readonly string[];
  readonly credentialType: string;
  readonly serves: readonly string[];
  readonly providerIds: readonly string[];
  readonly planTier?: string;
  readonly planTierSource?: "operator" | "detected";
  readonly chargeBasis: "metered_api" | "subscription_included" | "unknown";
  readonly chargeBasisSource: "override" | "plan" | "method" | "unknown";
  readonly condition?: { readonly reason: string; readonly sinceMs: number };
  readonly authMethod?: "apikey" | "chatgpt" | "antigravity" | "oauth" | "gateway";
  readonly refreshAdapter?: string;
  readonly state: string;
  readonly recordVersion: number;
  readonly operations: readonly string[];
  readonly createdAtMs: number | null;
  readonly accountId?: string;
  readonly email?: string;
  readonly orgName?: string;
  readonly orgId?: string;
  readonly personId?: string;
};

export type ScopedGrantTuple = { readonly selectorKind: string; readonly selector: string; readonly operation: string };

// What claustrum-client's `listScoped` answers.
export type ScopedInventory = {
  readonly rows: readonly ScopedInventoryRow[];
  // Rows left out of `rows` because they couldn't be read, each by its id or position.
  readonly undecodableRows?: readonly string[];
  readonly view: string;
  readonly grants: number | undefined;
  readonly grantTuples: readonly ScopedGrantTuple[] | undefined;
};

export type ScopedWatchNotice = { kind: "changed"; epoch: string; seq: number; view: string; keys: string };
export type ScopedWatchOutcome =
  | { kind: "refused"; error: VaultError }
  | { kind: "ended" }
  | { kind: "not_accepting" }
  | { kind: "transport_lost"; error: unknown }
  | { kind: "unsupported" }
  | { kind: "stopped" };
export type ScopedWatch = { stop(): void; closed: Promise<ScopedWatchOutcome> };
export type InsulaUsageWatch = { stop(): void; readonly closed: Promise<void> };

// The client a plugin gets: common-auth's `ClaustrumScopedClient`.
export type VaultClient = {
  listScoped(enrollmentToken?: string): Promise<ScopedInventory>;
  getScoped(input: { credentialId: string; enrollmentToken?: string; minTtlMs?: number }): Promise<ServedCredential>;
  reportAuthFailureScoped(input: {
    credentialId: string;
    enrollmentToken?: string;
    providerStatus: number;
    recordVersion: number;
    reporterSource: ReporterSource;
  }): Promise<void>;
  reportCondition(input: {
    credentialId: string;
    recordVersion: number;
    reason: string;
    providerStatus: number;
    actionUrl?: string;
    enrollmentToken?: string;
  }): Promise<void>;
  clearCondition(input: { credentialId: string; recordVersion: number; enrollmentToken?: string }): Promise<boolean>;
  watchScoped(onNotice: (notice: ScopedWatchNotice) => void, options?: { enrollmentToken?: string }): ScopedWatch;
  reportUsageScoped(input: { credentialId: string; reading: Record<string, unknown>; enrollmentToken?: string }): Promise<void>;
  insula: {
    connectionFile: string;
    getUsage(): Promise<unknown>;
    watchUsage(onNotice: (body: Uint8Array) => void): InsulaUsageWatch;
  };
  close(): void;
};

export type VaultAccessor = (pluginId: unknown) => VaultClient;

const shared = globalThis as { [ACCESSOR]?: VaultAccessor };

// Read the relay's address and token from `env`, remove both, and install the accessor.
// Without both nothing is installed, and an accessor installed earlier in this process
// stays. Answers whether it installed one.
export function installVault(env: NodeJS.ProcessEnv = process.env) {
  const address = env[RELAY_ENV];
  const token = env[RELAY_TOKEN_ENV];
  delete env[RELAY_ENV];
  delete env[RELAY_TOKEN_ENV];
  if (!address || !token) return false;
  shared[ACCESSOR] = (pluginId) => createVaultClient({ address, token, plugin: typeof pluginId === "string" ? pluginId : "" });
  return true;
}

// ---- Errors -------------------------------------------------------------------------

const ERROR_CLASSES = ["transient", "permanent", "auth_required", "context_overflow"] as const;
type ErrorClass = (typeof ERROR_CLASSES)[number];
const ACTIONS: Record<ErrorClass, string> = {
  permanent: "gone",
  auth_required: "reauth",
  context_overflow: "reduce_and_retry",
  transient: "retry",
};

export type VaultError = Error & { code: string; class?: string; action?: string };

function coded(message: string, fields: { code: string; class?: string; action?: string }): VaultError {
  return Object.assign(new Error(message), fields);
}

// The relay closed, or couldn't be opened.
function connectionClosed() {
  return coded("the vault relay is not reachable", { code: "connection_closed" });
}

function timedOut() {
  return coded("the vault relay did not answer in time", { code: "timeout" });
}

// The relay stayed away past the outage deadline.
function vaultUnavailable() {
  return coded("the vault relay stayed unreachable", { code: "vault_unavailable" });
}

// Whether `error` is the relay's absence (a lost or refused connection, or no answer in
// time), not an answer the relay or the vault gave.
function relayAway(error: unknown) {
  const code = (error as { code?: unknown } | null | undefined)?.code;
  return code === "connection_closed" || code === "timeout";
}

function clientClosed() {
  return coded("the vault client is closed", { code: "client_closed" });
}

// A code the relay passed on without a reply body.
function passedOn(code: unknown) {
  return coded("the vault request failed", { code: typeof code === "string" ? code : "transport_error" });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasRefusal(response: unknown) {
  return isRecord(response) && isRecord(response.result) && Object.hasOwn(response.result, "error");
}

// The vault's refusal in `response`, as claustrum-client reads it: a known class with a
// code, else `transient` with `fallback` for a missing code. A reply that isn't a refusal but
// can't be read is `permanent`: asking again would bring the same one.
function refusal(response: unknown, fallback = "invalid_response"): VaultError {
  if (!hasRefusal(response)) {
    return coded("the vault's reply can't be read", { code: fallback, class: "permanent", action: ACTIONS.permanent });
  }
  const result = isRecord(response) && isRecord(response.result) ? response.result : undefined;
  const error = result && isRecord(result.error) ? result.error : undefined;
  const rawClass = error?.class;
  const rawCode = error?.code;
  const known = typeof rawClass === "string" && (ERROR_CLASSES as readonly string[]).includes(rawClass);
  const errorClass: ErrorClass = known && typeof rawCode === "string" ? rawClass as ErrorClass : "transient";
  return coded("the vault refused the request", {
    code: typeof rawCode === "string" ? rawCode : fallback,
    class: errorClass,
    action: ACTIONS[errorClass],
  });
}

// ---- Decoding, as claustrum-client 0.27.3 decodes the same replies --------------------
//
// A field that the client gives and this file doesn't is a field that every plugin loses under
// Thalamus, without an error. So when the client learns one, it belongs here too.

function recordVersion(value: unknown) {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function optionalString(value: unknown): value is string | undefined {
  return value === undefined || typeof value === "string";
}

function optionalStrings(value: unknown): value is readonly string[] | undefined {
  return value === undefined || Array.isArray(value) && value.every((entry) => typeof entry === "string");
}

function optionalNumber(value: unknown): value is number | undefined {
  return value === undefined || typeof value === "number" && Number.isInteger(value);
}

function optionalHeaders(value: unknown): value is Readonly<Record<string, string>> | undefined {
  return value === undefined || isRecord(value) && Object.values(value).every((entry) => typeof entry === "string");
}

// A person's or an organization's id: 1 to 128 of these characters, as the vault writes it.
function optionalProviderId(value: unknown): value is string | undefined {
  return value === undefined
    || typeof value === "string" && value.length > 0 && value.length <= 128 && !/[^A-Za-z0-9_.:-]/.test(value);
}

// How a provider takes its key, `null` when it can't be read.
function decodeAuth(value: unknown): ServedCredential["auth"] | null {
  if (value === undefined || value === null) return undefined;
  if (!isRecord(value) || typeof value.header !== "string" || typeof value.scheme !== "string") return null;
  const { header, scheme } = value;
  return scheme === "bearer" || scheme === "raw" || scheme === "key" || scheme === "token" || scheme === "basic"
    ? { header, scheme }
    : { header, scheme: { other: scheme } };
}

function decodeInvalidKey(value: unknown): ServedCredential["invalidKey"] | null {
  if (value === undefined || value === null) return undefined;
  if (!isRecord(value)) return null;
  const { status } = value;
  const errorCode = value.error_code ?? undefined;
  const errorCodeField = value.error_code_field ?? undefined;
  if (typeof status !== "number" || !Number.isInteger(status) || status < 0 || status > 65535
    || !optionalString(errorCode) || !optionalString(errorCodeField)
    || (errorCode === undefined) !== (errorCodeField === undefined)) {
    return null;
  }
  return { status, errorCode, errorCodeField };
}

export function decodeCredential(response: unknown): ServedCredential {
  if (hasRefusal(response)) throw refusal(response);
  const result = isRecord(response) && isRecord(response.result) ? response.result : undefined;
  const payload = result?.payload;
  if (!Array.isArray(payload) || payload.length === 0
    || !payload.every((value) => typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 255)) {
    throw refusal(response);
  }
  const version = recordVersion(result?.record_version);
  if (version === undefined) throw refusal(response, "invalid_record_version");
  const rawExpiry = result?.expires_at_ms;
  const expiresAtMs = rawExpiry === undefined || rawExpiry === null
    ? null
    : typeof rawExpiry === "number" && Number.isFinite(rawExpiry) ? rawExpiry : undefined;
  if (expiresAtMs === undefined) throw refusal(response, "invalid_expiry");
  const credentialId = result?.credential_id;
  const projectId = result?.project_id;
  const accountId = result?.account_id;
  const personId = result?.person_id;
  const email = result?.email;
  const orgName = result?.org_name;
  const auth = decodeAuth(result?.auth);
  const hosts = result?.hosts ?? undefined;
  const invalidKey = decodeInvalidKey(result?.invalid_key);
  const baseUrl = result?.base_url;
  const headers = result?.headers;
  if (!optionalString(credentialId) || !optionalString(projectId) || !optionalString(accountId)
    || !optionalProviderId(personId) || !optionalString(email) || !optionalString(orgName)
    || auth === null || !optionalStrings(hosts) || invalidKey === null
    || !optionalString(baseUrl) || !optionalHeaders(headers)) {
    throw refusal(response);
  }
  let material: string;
  try {
    material = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(Uint8Array.from(payload));
  } catch {
    throw refusal(response);
  }
  return {
    material, recordVersion: version, expiresAtMs, credentialId, projectId, accountId,
    ...(personId === undefined ? {} : { personId }),
    email, orgName, auth, hosts, invalidKey, baseUrl, headers,
  };
}

const GRANT_TUPLE_KEYS = ["operation", "selector", "selector_kind"] as const;

export function decodeScopedInventory(response: unknown): ScopedInventory {
  if (hasRefusal(response)) throw refusal(response);
  const result = isRecord(response) && isRecord(response.result) ? response.result : undefined;
  const rows = result?.credentials;
  if (!Array.isArray(rows)) throw refusal(response);
  const view = result?.view;
  if (typeof view !== "string" || view.length === 0) throw refusal(response);
  const decodeRow = (row: unknown): ScopedInventoryRow => {
    if (!isRecord(row)) throw refusal(response);
    const version = recordVersion(row.record_version);
    if (version === undefined) throw refusal(response, "invalid_record_version");
    const strings = (value: unknown): readonly string[] => {
      if (!Array.isArray(value) || !value.every((entry) => typeof entry === "string")) throw refusal(response);
      return value;
    };
    if (typeof row.id !== "string" || typeof row.type !== "string" || typeof row.state !== "string") throw refusal(response);
    const createdAtMs = row.created_at_ms === undefined || row.created_at_ms === null
      ? null
      : typeof row.created_at_ms === "number" && Number.isFinite(row.created_at_ms) ? row.created_at_ms : undefined;
    if (createdAtMs === undefined) throw refusal(response);
    const planTier = row.plan_tier;
    if (planTier !== undefined && (typeof planTier !== "string" || !/^[a-z][a-z0-9_]{0,31}(?![\s\S])/.test(planTier))) {
      throw refusal(response);
    }
    const rawCondition = row.condition;
    let condition: ScopedInventoryRow["condition"];
    if (rawCondition !== undefined) {
      if (!isRecord(rawCondition) || typeof rawCondition.reason !== "string"
        || typeof rawCondition.since_ms !== "number" || !Number.isSafeInteger(rawCondition.since_ms)
        || rawCondition.since_ms < 0) throw refusal(response);
      condition = { reason: rawCondition.reason, sinceMs: rawCondition.since_ms };
    }
    const rawApp = row.github_app;
    let githubApp: ScopedInventoryRow["githubApp"];
    if (rawApp !== undefined) {
      if (!isRecord(rawApp) || typeof rawApp.app_id !== "string" || rawApp.app_id.length === 0
        || typeof rawApp.slug !== "string" || rawApp.slug.length === 0) throw refusal(response);
      githubApp = { appId: rawApp.app_id, slug: rawApp.slug };
    }
    const provider = row.provider ?? undefined;
    const fusiformProviderId = row.fusiform_provider_id ?? undefined;
    const hosts = row.hosts ?? undefined;
    const resource = row.resource ?? undefined;
    const scopes = row.scopes ?? undefined;
    const incarnation = row.incarnation ?? undefined;
    const planTierObservedAtMs = row.plan_tier_observed_at_ms ?? undefined;
    const planTierSinceMs = row.plan_tier_since_ms;
    const tokenEndsAtMs = row.token_ends_at_ms;
    const signedInAtMs = row.signed_in_at_ms;
    if (!optionalString(provider) || !optionalString(fusiformProviderId) || !optionalStrings(hosts)
      || !optionalString(resource) || !optionalStrings(scopes) || !optionalString(incarnation)
      || !optionalNumber(planTierObservedAtMs) || !optionalNumber(planTierSinceMs) || (planTierSinceMs ?? 0) < 0
      || !optionalNumber(tokenEndsAtMs) || !optionalNumber(signedInAtMs)) {
      throw refusal(response);
    }
    const planTierSource = row.plan_tier_source;
    if (planTierSource !== undefined && planTierSource !== "operator" && planTierSource !== "detected") throw refusal(response);
    const basis = row.charge_basis ?? undefined;
    const basisSource = row.charge_basis_source ?? undefined;
    if (!optionalString(basis) || !optionalString(basisSource)) throw refusal(response);
    const authMethod = row.auth_method;
    if (authMethod !== undefined && authMethod !== "apikey" && authMethod !== "chatgpt"
      && authMethod !== "antigravity" && authMethod !== "oauth" && authMethod !== "gateway") {
      throw refusal(response);
    }
    const personId = row.person_id;
    const orgId = row.org_id;
    if (!optionalString(row.refresh_adapter) || !optionalString(row.account_id) || !optionalString(row.email)
      || !optionalString(row.org_name) || !optionalProviderId(personId) || !optionalProviderId(orgId)) {
      throw refusal(response);
    }
    return {
      id: row.id,
      provider,
      fusiformProviderId,
      hosts,
      ...(resource === undefined ? {} : { resource }),
      ...(scopes === undefined ? {} : { scopes }),
      incarnation,
      planTierObservedAtMs,
      planTierSinceMs,
      ...(tokenEndsAtMs === undefined ? {} : { tokenEndsAtMs }),
      ...(signedInAtMs === undefined ? {} : { signedInAtMs }),
      ...(condition === undefined ? {} : { condition }),
      ...(githubApp === undefined ? {} : { githubApp }),
      categories: strings(row.categories),
      credentialType: row.type,
      serves: strings(row.serves),
      providerIds: row.provider_ids === undefined ? [] : strings(row.provider_ids),
      authMethod,
      planTier,
      planTierSource,
      chargeBasis: basis === "metered_api" || basis === "subscription_included" ? basis : "unknown",
      chargeBasisSource: basisSource === "override" || basisSource === "plan" || basisSource === "method" ? basisSource : "unknown",
      state: row.state,
      refreshAdapter: row.refresh_adapter,
      recordVersion: version,
      operations: strings(row.operations),
      createdAtMs,
      accountId: row.account_id,
      email: row.email,
      orgName: row.org_name,
      ...(orgId === undefined ? {} : { orgId }),
      ...(personId === undefined ? {} : { personId }),
    };
  };
  // A row of a kind that this version doesn't know must not take the others with it.
  const decoded: ScopedInventoryRow[] = [];
  const undecodableRows: string[] = [];
  for (const [index, row] of rows.entries()) {
    try {
      decoded.push(decodeRow(row));
    } catch (error) {
      const { code } = error as VaultError;
      if (code === undefined) throw error;
      undecodableRows.push(`${isRecord(row) && typeof row.id === "string" ? row.id : `row ${index}`}: ${code}`);
    }
  }
  const rawGrants = result?.grants;
  let grants: number | undefined;
  if (rawGrants !== undefined) {
    if (typeof rawGrants !== "number" || !Number.isSafeInteger(rawGrants) || rawGrants < 0) throw refusal(response);
    grants = rawGrants;
  }
  const rawTuples = result?.grant_tuples;
  let grantTuples: ScopedGrantTuple[] | undefined;
  if (rawTuples !== undefined) {
    if (!Array.isArray(rawTuples)) throw refusal(response);
    grantTuples = rawTuples.map((tuple) => {
      if (!isRecord(tuple) || Object.keys(tuple).length !== GRANT_TUPLE_KEYS.length
        || !GRANT_TUPLE_KEYS.every((key) => typeof tuple[key] === "string")) {
        throw refusal(response);
      }
      return { selectorKind: tuple.selector_kind as string, selector: tuple.selector as string, operation: tuple.operation as string };
    });
  }
  return { rows: decoded, view, grants, grantTuples, ...(undecodableRows.length === 0 ? {} : { undecodableRows }) };
}

function decodeAccepted(response: unknown) {
  if (hasRefusal(response)) throw refusal(response);
  const result = isRecord(response) && isRecord(response.result) ? response.result : undefined;
  if (result?.accepted !== true) throw refusal(response);
}

function decodeCleared(response: unknown): boolean {
  if (hasRefusal(response)) throw refusal(response);
  const result = isRecord(response) && isRecord(response.result) ? response.result : undefined;
  if (typeof result?.cleared !== "boolean") throw refusal(response);
  return result.cleared;
}

// A watch notice, exactly the vault's five fields.
function decodeNotice(value: unknown): ScopedWatchNotice | undefined {
  if (!isRecord(value) || Object.keys(value).sort().join(",") !== "epoch,keys,kind,seq,view"
    || value.kind !== "changed" || typeof value.epoch !== "string" || value.epoch.length === 0
    || !Number.isSafeInteger(value.seq) || (value.seq as number) <= 0
    || typeof value.view !== "string" || typeof value.keys !== "string") {
    return undefined;
  }
  return value as ScopedWatchNotice;
}

// ---- The connection to the relay ------------------------------------------------------

type Pending = { resolve(reply: unknown): void; reject(error: Error): void; timer: ReturnType<typeof setTimeout> };
type Streaming = { notice(value: unknown): void; end(end: Record<string, unknown>): void; lost(error: Error): void };

type Link = {
  socket: Socket;
  ready: Promise<void>;
  pending: Map<number, Pending>;
  streams: Map<number, Streaming>;
};

export type RelayOptions = {
  address: string;
  token: string;
  plugin: string;
  deadlineMs?: number;
  // The outage deadline and the first wait before trying again; tests shorten them.
  outageMs?: number;
  refusedMs?: number;
  retryMs?: number;
};

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

// `promise`, or a `timeout` failure once `ms` have passed.
function within<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(timedOut()), ms);
    timer.unref?.();
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

export function createVaultClient({ address, token, plugin, deadlineMs = CALL_DEADLINE_MS,
  outageMs = OUTAGE_DEADLINE_MS, refusedMs = REFUSED_READ_MS, retryMs = RETRY_FIRST_MS }: RelayOptions): VaultClient {
  let link: Link | undefined;
  let nextId = 1;
  let closed = false;

  function open(): Link {
    // The relay supplies a Unix socket path or a Windows named pipe, never TCP.
    const socket = connect({ path: address });
    const pending = new Map<number, Pending>();
    const streams = new Map<number, Streaming>();
    let buffered = "";
    let settleReady: { resolve(): void; reject(error: Error): void } | undefined;
    const ready = new Promise<void>((resolve, reject) => { settleReady = { resolve, reject }; });
    // A caller that never awaits `ready` must not see an unhandled rejection.
    ready.catch(() => {});
    const opened: Link = { socket, ready, pending, streams };
    const readyTimer = setTimeout(() => {
      settleReady?.reject(timedOut());
      socket.destroy();
    }, CONNECT_DEADLINE_MS);
    readyTimer.unref?.();
    const lost = () => {
      clearTimeout(readyTimer);
      if (link === opened) link = undefined;
      settleReady?.reject(connectionClosed());
      settleReady = undefined;
      for (const [, waiting] of pending) {
        clearTimeout(waiting.timer);
        waiting.reject(connectionClosed());
      }
      pending.clear();
      for (const [, stream] of streams) stream.lost(connectionClosed());
      streams.clear();
    };
    socket.setEncoding("utf8");
    socket.on("connect", () => {
      socket.write(JSON.stringify({ token, plugin }) + "\n");
    });
    socket.on("data", (chunk: string) => {
      buffered += chunk;
      let end: number;
      while ((end = buffered.indexOf("\n")) >= 0) {
        const text = buffered.slice(0, end);
        buffered = buffered.slice(end + 1);
        let line: Record<string, unknown>;
        try {
          const parsed: unknown = JSON.parse(text);
          if (!isRecord(parsed)) continue;
          line = parsed;
        } catch {
          continue;
        }
        if (line.ready === true) {
          clearTimeout(readyTimer);
          settleReady?.resolve();
          settleReady = undefined;
          continue;
        }
        const id = line.id;
        if (typeof id !== "number") continue;
        const waiting = pending.get(id);
        if (waiting) {
          pending.delete(id);
          clearTimeout(waiting.timer);
          if ("reply" in line) waiting.resolve(line.reply);
          else waiting.reject(passedOn(isRecord(line.error) ? line.error.code : undefined));
          continue;
        }
        const stream = streams.get(id);
        if (!stream) continue;
        if ("notice" in line) stream.notice(line.notice);
        else if (isRecord(line.end)) {
          streams.delete(id);
          stream.end(line.end);
        }
      }
    });
    socket.on("error", () => {});
    socket.on("close", lost);
    return opened;
  }

  async function connected(): Promise<Link> {
    if (closed) throw clientClosed();
    link ??= open();
    const current = link;
    await current.ready;
    return current;
  }

  // One try of `op`, taking at most `limitMs` from connecting to the answer. `sent.written`
  // turns true once the request is on the wire: past that, a loss can't tell whether the
  // relay acted on it.
  async function attempt(op: string, params: Record<string, unknown>, sent: { written: boolean }, limitMs: number): Promise<unknown> {
    const started = Date.now();
    const current = await within(connected(), limitMs);
    if (current.socket.destroyed) throw connectionClosed();
    const id = nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        current.pending.delete(id);
        reject(timedOut());
      }, Math.max(1, limitMs - (Date.now() - started)));
      timer.unref?.();
      current.pending.set(id, { resolve, reject, timer });
      sent.written = true;
      current.socket.write(JSON.stringify({ id, op, params }) + "\n");
    });
  }

  // Retry a lost connection or a read refused temporarily, with bounded backoff. A refused
  // read is given up much sooner: the vault is there, and the plugin may have another login.
  // With `once`, a request already written is never sent again.
  async function call(op: string, params: Record<string, unknown>, once = false): Promise<unknown> {
    let since: number | undefined;
    let wait = retryMs;
    for (;;) {
      const sent = { written: false };
      const left = since === undefined ? deadlineMs : Math.min(deadlineMs, since + outageMs - Date.now());
      try {
        const reply = await attempt(op, params, sent, Math.max(1, left));
        if (hasRefusal(reply)) throw refusal(reply);
        return reply;
      } catch (error) {
        const retryRead = !once && (error as VaultError | undefined)?.class === "transient";
        if (closed || (!relayAway(error) && !retryRead) || (once && sent.written)) throw error;
        since ??= Date.now();
        const limit = retryRead ? Math.min(outageMs, refusedMs) : outageMs;
        const remaining = since + limit - Date.now();
        if (remaining <= 0) throw retryRead ? error : vaultUnavailable();
        await sleep(Math.min(wait, remaining));
        wait = Math.min(wait * 2, RETRY_MAX_MS);
        if (closed) throw clientClosed();
      }
    }
  }

  // Run watch `op` on the relay. `stream` hears its notices and each end `final` accepts;
  // any other end, or the connection's loss, opens it again on the same socket and token,
  // until the outage deadline from the first failure, when `stream` hears it lost with
  // `vault_unavailable`. Answers how to stop it.
  function watch(op: string, stream: Streaming, final: (end: Record<string, unknown>) => boolean, stopped: () => boolean) {
    let id: number | undefined;
    let current: Link | undefined;
    let since: number | undefined;
    let wait = retryMs;
    let retry: ReturnType<typeof setTimeout> | undefined;
    let steady: ReturnType<typeof setTimeout> | undefined;
    const settled = () => {
      clearTimeout(steady);
      since = undefined;
      wait = retryMs;
    };
    const again = (error: Error) => {
      clearTimeout(steady);
      current = undefined;
      id = undefined;
      if (stopped()) return;
      if (closed) {
        stream.lost(error);
        return;
      }
      since ??= Date.now();
      const remaining = since + outageMs - Date.now();
      if (remaining <= 0) {
        stream.lost(vaultUnavailable());
        return;
      }
      retry = setTimeout(start, Math.min(wait, remaining));
      wait = Math.min(wait * 2, RETRY_MAX_MS);
    };
    const start = () => {
      connected().then((opened) => {
        if (stopped()) return;
        if (opened.socket.destroyed) {
          again(connectionClosed());
          return;
        }
        current = opened;
        id = nextId++;
        opened.streams.set(id, {
          notice(value) {
            settled();
            stream.notice(value);
          },
          end(end) {
            if (final(end)) stream.end(end);
            else again(connectionClosed());
          },
          lost: again,
        });
        opened.socket.write(JSON.stringify({ id, op, params: {} }) + "\n");
        if (since !== undefined) {
          steady = setTimeout(settled, STEADY_MS);
          steady.unref?.();
        }
      }, again);
    };
    start();
    return () => {
      clearTimeout(retry);
      clearTimeout(steady);
      if (current && id !== undefined && current.streams.delete(id) && !current.socket.destroyed) {
        current.socket.write(JSON.stringify({ id, stop: true }) + "\n");
      }
    };
  }

  function watchScoped(onNotice: (notice: ScopedWatchNotice) => void): ScopedWatch {
    let settled = false;
    let resolve!: (outcome: ScopedWatchOutcome) => void;
    let reject!: (error: Error) => void;
    const closedPromise = new Promise<ScopedWatchOutcome>((yes, no) => { resolve = yes; reject = no; });
    let unwatch = () => {};
    const finish = (outcome: ScopedWatchOutcome | Error) => {
      if (settled) return;
      settled = true;
      unwatch();
      if (outcome instanceof Error) reject(outcome);
      else resolve(outcome);
    };
    unwatch = watch("auth.watch_scoped", {
      notice(value) {
        if (settled) return;
        const notice = decodeNotice(value);
        if (!notice) {
          finish(coded("the vault sent a notice it can't have sent", { code: "invalid_notice" }));
          return;
        }
        try {
          onNotice(notice);
        } catch {
          finish(coded("the watch's notice handler failed", { code: "callback_failed" }));
        }
      },
      end(end) {
        switch (end.kind) {
          case "refused": finish({ kind: "refused", error: refusal(end.reply) }); break;
          case "not_accepting": finish({ kind: "not_accepting" }); break;
          case "unsupported": finish({ kind: "unsupported" }); break;
          default: finish({ kind: "ended" });
        }
      },
      lost(error) {
        finish({ kind: "transport_lost", error });
      },
    }, (end) => ["refused", "not_accepting", "unsupported", "ended"].includes(end.kind as string), () => settled);
    return { stop: () => finish({ kind: "stopped" }), closed: closedPromise };
  }

  function watchUsage(onNotice: (body: Uint8Array) => void): InsulaUsageWatch {
    let settled = false;
    let resolve!: () => void;
    let reject!: (error: Error) => void;
    const closedPromise = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
    let unwatch = () => {};
    const finish = (error?: Error) => {
      if (settled) return;
      settled = true;
      unwatch();
      if (error) reject(error);
      else resolve();
    };
    unwatch = watch("usage.watch", {
      notice(value) {
        if (settled) return;
        onNotice(new TextEncoder().encode(JSON.stringify(value)));
      },
      end(end) {
        if (end.kind === "ended") finish();
        else finish(passedOn(end.code));
      },
      lost(error) {
        finish(error);
      },
    }, (end) => end.kind === "ended" || end.kind === "refused", () => settled);
    return { stop: () => finish(), closed: closedPromise };
  }

  return {
    async listScoped() {
      return decodeScopedInventory(await call("credential.list_scoped", {}));
    },
    async getScoped(input) {
      const params: Record<string, unknown> = { credential_id: input.credentialId };
      if (input.minTtlMs !== undefined) params.min_ttl_ms = input.minTtlMs;
      return decodeCredential(await call("credential.get_scoped", params));
    },
    async reportAuthFailureScoped(input) {
      decodeAccepted(await call("credential.report_auth_failure", {
        credential_id: input.credentialId,
        provider_status: input.providerStatus,
        record_version: input.recordVersion,
        reporter_source: input.reporterSource,
      }, true));
    },
    async reportCondition(input) {
      decodeAccepted(await call("credential.report_condition", {
        credential_id: input.credentialId,
        record_version: input.recordVersion,
        reason: input.reason,
        provider_status: input.providerStatus,
        action_url: input.actionUrl,
      }, true));
    },
    async clearCondition(input) {
      return decodeCleared(await call("credential.clear_condition", {
        credential_id: input.credentialId,
        record_version: input.recordVersion,
      }, true));
    },
    watchScoped,
    async reportUsageScoped(input) {
      decodeAccepted(await call("usage.report_scoped", { credential_id: input.credentialId, reading: input.reading }, true));
    },
    insula: {
      connectionFile: address,
      getUsage: () => call("usage.get", {}),
      watchUsage,
    },
    close() {
      closed = true;
      link?.socket.destroy();
      link = undefined;
    },
  };
}
