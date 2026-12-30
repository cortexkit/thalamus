// The consumer-facing subc client. Mirrors the canonical pure consumer
// (subc-core/src/bin/subc-probe.rs): authenticate -> catalog.list (optional) ->
// route.open -> request on the returned route channel. There is no client HELLO
// — HELLO is module-registration only.
//
// A single background loop reads every inbound frame and demuxes it by
// (channel, corr) to the matching in-flight request. Never assume positional
// read order: subc may interleave a control reply ahead of another exchange's
// response on the same connection, so frames are matched to their request by
// correlation id, not arrival order.
import { promises as fs } from "node:fs";
import { createHash } from "node:crypto";
import { debuglog } from "node:util";
import { AuthError, authenticateClient } from "./auth.js";
import { attestationInteger, callerOrigin, readRouteOpenTarget } from "./attestation.js";
import { ClaimError, isRetryableClaimCode } from "./claim.js";
import { ConnectionFileError, readConnectionFile, readConnectionFileWithLocalEndpoint, readDiscoveryConnectionFile } from "./connection-file.js";
import { discoverConnection } from "./connection-file-discovery.js";
import { AdmissionClass, DAEMON_ORIGIN_FLAG, buildFrame, buildFlags, DecodeError, encodeFrame, FrameType, hasBinary, Priority, SUBSCRIPTION_FLAG, } from "./envelope.js";
import { launchNonceOrUndefinedAsync } from "./launch-nonce.js";
import { bindConsumer, boundIdentityOverride, hasClaimBinding } from "./registration-channel.js";
import { RequestGate } from "./request-gate.js";
import { readRestoreStatusEvent } from "./restore.js";
import { belongsToConnection, createRouteHandle, newConnectionToken, reverseRequestHandler, ReverseRequestRegistry, sameRouteHandle, StaleRouteHandleError, } from "./route-handle.js";
import { SocketClosedError, SocketTimeoutError, SocketWriteNotQueuedError, SocketWriteQueuedError, SubcSocket, writeBorrowed, writeTrackedBorrowed, } from "./socket.js";
const debug = debuglog("subc-client");
const DEFAULT_HANDSHAKE_TIMEOUT_MS = 10_000;
export const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
/** Optional capability discovery must not spend a route's normal request budget. */
export const CAPABILITY_PROBE_TIMEOUT = 2_000;
const DEFAULT_SLEEP_GRACE_MS = 15_000;
// Timer jitter and a starved event loop advance both clocks, not just wall time,
// so they must not count as sleep. Require a clear gap before extending a deadline.
const SLEEP_DETECTION_THRESHOLD_MS = 2_000;
// Socket timers use milliseconds; never dispatch with less than one left.
const MIN_REQUEST_BUDGET_MS = 1;
// When a request-timeout timer fires, its reply may already be sitting in the
// socket read buffer, unprocessed only because the event loop was starved (Node
// runs the TIMERS phase before the POLL phase, so an expired timer can beat an
// already-arrived frame). Rather than settle as a timeout immediately, arbitrate:
// yield one check-phase turn (setImmediate) so a fully-buffered reply dispatches
// and wins, and — only while the reader is actively draining the same socket —
// allow a small hard-capped grace for a reply whose header/body spans more than
// one loop turn. This is a demux tiebreak for a reply that RACED the deadline,
// NOT a deadline extension: an absent reply still settles right after the check
// phase. Capped so it can never approach BODY_READ_TIMEOUT_MS.
export const TIMEOUT_ARBITRATION_GRACE_MS = 50;
export const LIVENESS_PROBE_WINDOW_MS = 2000;
// Internal marker set as the `code` on the SubcError a request-deadline timeout
// rejects with, so the managed classifier can tell a deadline (reply may simply
// not have been read in time) from an actual connection drop. Never surfaced to
// callers directly — it is refined into DEADLINE_NO_DROP_CODE by classifyFailure.
const REQUEST_DEADLINE_MARKER = "request_deadline";
// The consumer-facing code for a managed call whose deadline elapsed while its
// bytes were queued to the local socket and NO connection drop / GOODBYE was
// observed. Distinct from "connection_dropped" so a caller can skip a
// was-it-even-sent recovery path — but still kind=outcome_unknown (never safe to
// retry: "queued to the local socket" is NOT proof the daemon received or ran it).
const DEADLINE_NO_DROP_CODE = "deadline_exceeded_no_drop_observed";
// A retryable route.open rejection (target booting / reloading / momentarily
// absent) is retried in-place against the same connection up to this deadline
// before it is surfaced as not_sent. Mirrors subc-client-rs
// DEFAULT_ROUTE_RETRY_DEADLINE so a target that is unavailable while it restarts
// recovers without a misleading terminal error.
// Sized against a real module restart, not a single bind: the daemon drains the
// module's routes (up to 30s), waits for the old process to stop (up to its stop
// budget, 25s by default), then boots the new one. A measured prefrontal-core
// restart kept route.open refused for 62.5s end to end, which a 30s budget gave
// up on halfway through. 90s covers that window with room for a slow boot. A
// call that sets its own timeoutMs still stops retrying at that timeout.
export const ROUTE_OPEN_RETRY_DEADLINE_MS = 90_000;
// The most route.open requests this client keeps outstanding on one connection.
// Mirrors the daemon's MAX_PENDING_ROUTE_OPENS_PER_CONNECTION
// (crates/subc-daemon/src/server.rs): the daemon refuses every open beyond that
// many with a retryable target_unavailable, so sending more at once only
// manufactures refusals. Extra opens wait here, first come first served, and the
// wait counts against the same retry deadline as the refusals do.
export const MAX_ROUTE_OPENS_IN_FLIGHT = 8;
// Once a header arrives, its body must follow promptly; bound it so a truncated
// frame cannot wedge the read loop forever.
const BODY_READ_TIMEOUT_MS = 30_000;
const EMPTY_BODY = new Uint8Array(0);
const DEFAULT_MANAGED_TARGET_KIND = "management_surface";
export const SUBC_MODULE_ID_ENV = "SUBC_MODULE_ID";
export { SUBC_LAUNCH_NONCE_ENV } from "./launch-nonce.js";
function catalogEntries(modules) {
    return modules.map((entry) => {
        attestationInteger(entry.spawn, "spawn");
        return { ...entry, ...(entry.origin !== undefined ? { origin: callerOrigin(entry.origin) } : {}) };
    });
}
/** Whether the module is running. Older daemons omit `state` and list only connected modules. */
export function isCatalogEntryRunning({ state }) {
    return state == null || state === "running";
}
export const DEFAULT_RECONNECT_BACKOFF = {
    baseMs: 100,
    capMs: 2_000,
    maxAttempts: 6,
};
const MANAGED_RECONNECT_WAIT_MS = 60_000;
// An absent local service normally fails the dial immediately. Leave room for
// reading its new connection file and authenticating between polls.
const MANAGED_RECONNECT_MAX_PAUSE_MS = 750;
/**
 * Managed call failure with send-outcome semantics.
 *
 * `not_sent` is intentionally narrow: the request bytes provably never left the
 * local process (the connection was already closed, or net.Socket.write failed
 * before queuing bytes). Managed call() may retry only this case.
 *
 * `outcome_unknown` is the safe default once bytes have been handed to the local
 * socket. The daemon or module may have received the request before the response
 * was lost, so call() never retries it automatically; the caller must decide
 * whether the operation is idempotent or needs a check-then-act recovery.
 *
 * `terminal` covers protocol Error frames and non-retryable client/setup errors.
 */
export class SubcCallError extends Error {
    kind;
    code;
    cause;
    constructor(kind, message, code, cause) {
        super(message);
        this.kind = kind;
        this.code = code;
        this.cause = cause;
        this.name = "SubcCallError";
    }
    /**
     * Machine-parsable payload from the wire `ErrorBody.detail`, surfaced from
     * the underlying Error frame when one caused this failure. Typed refusal
     * reasons (for example certification refusals) ride this field; consumers
     * classify on it and must not have to reach into `cause`.
     */
    get detail() {
        return this.cause instanceof SubcError ? this.cause.detail : undefined;
    }
    /** Whether an Error frame reported that the established route is no longer usable. */
    isRouteDead() {
        return (this.cause instanceof SubcError || this.cause instanceof SubcCallError)
            && this.cause.isRouteDead();
    }
    /** Why the route ended. A reason never makes an in-flight call safe to resend. */
    get closeReason() {
        return this.cause instanceof SubcError || this.cause instanceof SubcCallError
            ? this.cause.closeReason : undefined;
    }
}
/** No connection was available, so the call was never sent. */
export class DaemonUnavailableError extends SubcCallError {
    recovery = "user_action_required";
    constructor(cause, waitedAMinute = false) {
        super("not_sent", (waitedAMinute
            ? "CortexKit hasn't answered on this computer for a minute."
            : "CortexKit isn't answering on this computer.") +
            " This tool call was not sent. Try again once later; CortexKit may still be starting. If it still doesn't answer, ask the person using this computer to check it with `ck doctor`.", errorCode(cause), cause);
        this.name = "DaemonUnavailableError";
    }
}
/** Whether an Error frame reported that the subscription's route is no longer usable. */
export function isRouteDead(end) {
    return end.kind === "route_dead";
}
function subscriptionErrorEnd(error) {
    return {
        kind: error.isRouteDead() ? "route_dead" : "error",
        code: error.code,
        message: error.message,
        detail: error.detail,
    };
}
/** The end of a subscription whose request this client could not encode, such as an oversized one. */
function subscriptionRefusedEnd(error) {
    return { kind: "error", code: errorCode(error), message: error.message };
}
export class SubcError extends Error {
    code;
    detail;
    closeReason;
    constructor(message, code, 
    /**
     * Machine-parsable payload from the wire `ErrorBody.detail` field, carried
     * verbatim. Providers use it for typed refusal reasons (for example
     * synapse's certification-refusal reasons); dropping it here would strand
     * those reasons at the transport boundary.
     */
    detail, closeReason) {
        super(message);
        this.code = code;
        this.detail = detail;
        this.closeReason = closeReason;
    }
    /** Whether an Error frame reported that the established route is no longer usable. */
    isRouteDead() {
        return establishedRouteDeaths.has(this);
    }
}
// Keep wire flags on the original error so retry policy can use them after the
// managed call wraps it, without exposing frame metadata to callers.
const errorFrameFlags = new WeakMap();
const establishedRouteDeaths = new WeakSet();
function requireBinaryBody(body) {
    if (body instanceof Uint8Array)
        return body;
    const type = body === null ? "null" : Array.isArray(body) ? "array" : typeof body;
    throw new SubcError(`binary request body must be a Uint8Array; got ${type}`, "binary_body_required");
}
/** Every close reason this client can interpret, declared per route to capable daemons. */
export const ACCEPTS_CLOSE_REASONS = Object.freeze([
    "reload", "restart", "disable", "crash", "capability_denied", "scope_ended",
    "scope_carrier_removed", "scope_delegation_changed", "scope_parent_ended", "authority_changed",
]);
const SCOPE_ROUTE_CLOSE_REASONS = new Set([
    "scope_ended",
    "scope_carrier_removed",
    "scope_delegation_changed",
    "scope_parent_ended",
]);
/**
 * Decode a daemon close reason without rejecting a future wire value.
 *
 * An unknown reason remains observable as `unknown`; callers must use the
 * strict disposition instead of treating an unrecognized policy change as safe.
 */
export function parseRouteCloseReason(reason) {
    switch (reason) {
        case "reload":
        case "restart":
        case "daemon_shutdown":
        case "disable":
        case "crash":
        case "capability_denied":
        case "scope_ended":
        case "scope_carrier_removed":
        case "scope_delegation_changed":
        case "scope_parent_ended":
        case "authority_changed":
            return reason;
        default:
            return "unknown";
    }
}
/** Unknown close reasons take the strictest action and must not trigger a reopen. */
export function classifyRouteCloseReason(reason) {
    switch (parseRouteCloseReason(reason)) {
        case "reload":
        case "restart":
        case "authority_changed":
            return "may_reopen";
        case "disable":
        case "daemon_shutdown":
        case "crash":
        case "capability_denied":
        case "scope_ended":
        case "scope_carrier_removed":
        case "scope_delegation_changed":
        case "scope_parent_ended":
        case "unknown":
            return "must_not_reopen";
    }
}
/** Decode a close reason from a route lifecycle control push, if present. */
export function routeCloseReason(push) {
    if (push.op !== "route.closing" && push.op !== "route.closed")
        return undefined;
    return parseRouteCloseReason(push.body.reason);
}
/**
 * First-come-first-served limit on the route.open requests one client has
 * outstanding. A slot is held from just before the open is written until its
 * answer, or its failure, settles. The client holds one connection at a time,
 * and replacing it fails every open still in flight on the old one, so one gate
 * per client is a per-connection limit.
 */
class RouteOpenGate {
    limit;
    inFlight = 0;
    waiters = [];
    constructor(limit) {
        this.limit = limit;
    }
    /**
     * Resolve with a release function once a slot is free, or with null when
     * `timeoutMs` passes first. Without a timeout the caller waits until a slot
     * frees, which happens as each open in flight settles.
     */
    acquire(timeoutMs) {
        if (this.inFlight < this.limit && this.waiters.length === 0) {
            this.inFlight += 1;
            return Promise.resolve(this.releaser());
        }
        if (timeoutMs !== undefined && timeoutMs <= 0)
            return Promise.resolve(null);
        return new Promise((resolve) => {
            let timer;
            const waiter = (release) => {
                if (timer !== undefined)
                    clearTimeout(timer);
                resolve(release);
            };
            this.waiters.push(waiter);
            if (timeoutMs !== undefined) {
                timer = setTimeout(() => {
                    const index = this.waiters.indexOf(waiter);
                    if (index === -1)
                        return;
                    this.waiters.splice(index, 1);
                    resolve(null);
                }, timeoutMs);
            }
        });
    }
    releaser() {
        let released = false;
        return () => {
            if (released)
                return;
            released = true;
            // Hand the slot straight to the oldest waiter, so a newcomer cannot take
            // it between this release and that waiter resuming.
            const next = this.waiters.shift();
            if (next)
                next(this.releaser());
            else
                this.inFlight -= 1;
        };
    }
}
/**
 * The route.open refusals one retry loop has seen: the most recent one, and the
 * one that best explains why the target was unreachable. When the deadline runs
 * out, the error describes the best one. After a module restart the most recent
 * refusal is often admission pressure ("8 binds in flight"), which points a
 * reader at the client's concurrency when the module was simply down.
 */
class RouteOpenRefusals {
    best;
    last;
    count = 0;
    record(refusal) {
        this.count += 1;
        this.last = refusal;
        // At equal rank the newer refusal wins: it describes the target's latest state.
        if (!this.best || routeOpenRefusalRank(refusal) >= routeOpenRefusalRank(this.best)) {
            this.best = refusal;
        }
    }
}
// Errors of openings that ended only because the deadline of the call that
// started them ran out, with the refusals seen until then. The route may still
// open, so a call that shared such an opening and has time left tries again.
const expiredOpenings = new WeakMap();
// Numbers the registries with handlers that managed calls carried, for the route
// cache key. A question on a route is answered by the registry that opened it, so
// calls with different registries must not share one.
const registryIds = new WeakMap();
let nextRegistryId = 1;
// A route.open is shared, but each caller waits for the connection on its own time.
class RouteOpenDisconnected {
    cause;
    refusals;
    constructor(cause, refusals) {
        this.cause = cause;
        this.refusals = refusals;
    }
}
export class SubcClient {
    sock;
    currentConn;
    opts;
    closeReasonSupport;
    nextCorr = 1n;
    pending = new Map();
    lateResponses = new Map();
    routes = new Map();
    liveRoutes = new Map();
    routeModules = new Map();
    routeEndReasons = new Map();
    legacyChannelReasons = new Map();
    connectionToken = newConnectionToken();
    ingressEpochDropCount = 0;
    closedErr = null;
    closeStarted = false;
    reconnecting = null;
    generation = 1;
    routeOpenGateInstance;
    requestGates;
    wireSlots;
    get gates() { return (this.requestGates ??= new Map()); }
    get slots() { return (this.wireSlots ??= new Map()); }
    /**
     * Questions of modules that a handler is answering, by route and the module's
     * number. The numbers are the module's own, so an equal one in `pending` is
     * another request.
     */
    openQuestions;
    get questions() { return (this.openQuestions ??= new Map()); }
    // True while the read loop is actively reading/dispatching a frame off the
    // current socket (between reading a header and finishing its dispatch). The
    // timeout arbitration reads it to decide whether a just-fired timeout should
    // grant a reply mid-arrival a small grace window before settling.
    readerActive = false;
    constructor(sock, currentConn, opts) {
        this.sock = sock;
        this.currentConn = currentConn;
        this.opts = opts;
        void this.readLoop(sock, this.generation);
    }
    get conn() {
        return this.currentConn;
    }
    // Created on first use, so a client assembled without running its constructor
    // (as the unit tests do) still paces its route.opens.
    get routeOpenGate() {
        return (this.routeOpenGateInstance ??= new RouteOpenGate(MAX_ROUTE_OPENS_IN_FLIGHT));
    }
    /** Read the connection file, connect, authenticate, and start the read loop. */
    static async connect(opts) {
        const normalized = normalizeConnectOptions(opts);
        try {
            const opened = await SubcClient.openConnection(normalized);
            return new SubcClient(opened.sock, opened.conn, normalized);
        }
        catch (err) {
            if (errorCode(err) === "ENOENT" || errorCode(err) === "ECONNREFUSED") {
                throw new DaemonUnavailableError(err);
            }
            throw err;
        }
    }
    /**
     * List modules subc knows about (channel-0 catalog.list). The result doesn't
     * say whether an unlisted module is missing for good; `catalogSnapshot` does.
     */
    async catalogList(moduleId) {
        return catalogEntries((await this.readCatalog(moduleId === undefined ? {} : { module_id: moduleId })).modules ?? []);
    }
    /** Read the catalog, optionally narrowed to one module, with its completeness. */
    async catalogSnapshot(moduleId) {
        const reply = await this.readCatalog(moduleId === undefined ? {} : { module_id: moduleId });
        const { generation, modules, catalog_complete: complete } = reply;
        // An unreadable list must not pass for an empty one.
        if (!Array.isArray(modules) || typeof generation !== "number" ||
            !Number.isInteger(generation) || generation < 0) {
            throw new SubcError("malformed catalog.list reply");
        }
        return {
            generation,
            modules: catalogEntries(modules),
            ...(typeof complete === "boolean" ? { catalog_complete: complete } : {}),
        };
    }
    async readCatalog(only) {
        const body = this.encode({ op: "catalog.list", ...only });
        return this.parseJson(await this.controlRpc(body));
    }
    /** Send a typed restore request on channel zero. Mutations aren't replayed after a lost reply. */
    async restore(request) {
        const timeout = request.op === "restore.begin" || request.op === "restore.undo" ? DEFAULT_REQUEST_TIMEOUT_MS + 290_000 : undefined;
        return this.parseJson(await this.controlRpc(this.encode(request), undefined, undefined, timeout));
    }
    /** Watch whole restore snapshots. Reopen after a reconnect. */
    restoreWatch(onStatus) {
        return this.subscribeOnRoute(null, { op: "restore.watch" }, (bytes) => {
            const event = readRestoreStatusEvent(bytes);
            if (event)
                onStatus(event.status);
        });
    }
    /**
     * Watch coalesced catalog generations on channel zero; unsubscribe sends CANCEL.
     * Uses activity.subscribe framing: STREAM_DATA events, STREAM_END or ERROR at
     * termination (crates/subc-daemon/src/control/activity.rs, handle_activity_read and
     * cancel_activity_subscription). The Rust SDK's generic subscription reader
     * also accepts a terminal RESPONSE (crates/subc-client-rs/src/consumer.rs).
     */
    catalogWatch(onEvent) {
        return this.subscribeOnRoute(null, { op: "catalog.watch" }, (bytes) => {
            const event = JSON.parse(new TextDecoder().decode(bytes));
            if (event.op !== "catalog.watch" || typeof event.generation !== "number" ||
                !Number.isInteger(event.generation) || event.generation < 0)
                return;
            onEvent({ op: "catalog.watch", generation: event.generation });
        });
    }
    async supportsCloseReasons(remainingMs) {
        // Cache failures as well as successes: an older daemon must never lose a route
        // merely because it cannot describe this optional wire extension.
        let probe = this.closeReasonSupport;
        const budget = Math.min(CAPABILITY_PROBE_TIMEOUT, remainingMs);
        if (!probe) {
            let resolve;
            let settled = false;
            const promise = new Promise((done) => { resolve = done; });
            probe = this.closeReasonSupport = {
                promise,
                finish: (supported) => { if (!settled) {
                    settled = true;
                    resolve(supported);
                } },
            };
            const current = probe;
            void this.controlRpc(this.encode({ op: "server.describe" }), undefined, undefined, budget)
                .then((frame) => {
                const body = this.parseJson(frame);
                current.finish(Array.isArray(body?.capabilities) && body.capabilities.includes("route-close-reasons/v1"));
            }).catch(() => current.finish(false));
        }
        // A concurrent opener with less time left can end the shared probe early.
        // Late successful discovery cannot undo a cached timeout on this connection.
        const current = probe;
        const timer = setTimeout(() => current.finish(false), budget);
        try {
            return await current.promise;
        }
        finally {
            clearTimeout(timer);
        }
    }
    /**
     * Resolve the sole running catalog claimant for a capability.
     *
     * This expresses singular intent even when the fleet permits plural claims;
     * ambiguity is returned instead of selecting an arbitrary module.
     * `capability_unprovided` also covers an installed provider that restarts at this
     * moment. Use `findProvider` where that makes a difference.
     */
    async resolveProvider(capability) {
        const claimants = await this.resolveProviders(capability);
        if (claimants.length === 0) {
            throw new SubcError(`no catalog claimant for capability ${capability}`, "capability_unprovided");
        }
        return this.sole(capability, claimants);
    }
    sole(capability, claimants) {
        if (claimants.length > 1) {
            throw new SubcError(`multiple catalog claimants for capability ${capability}: ${claimants.join(", ")}`, "capability_ambiguous");
        }
        return claimants[0];
    }
    /**
     * Who offers `capability` on this computer, whether or not it runs now.
     *
     * Use this instead of `resolveProvider` when "nobody has it here" leads to another
     * decision than "it is away for a moment", for example to go on without it.
     * `resolveProvider` answers `capability_unprovided` in both cases, also in the seconds
     * in which an update restarts the provider. Several running providers are an error, as there.
     */
    async findProvider(capability) {
        const running = await this.resolveProviders(capability);
        if (running.length > 0)
            return { status: "running", moduleId: this.sole(capability, running) };
        // The narrowed list leaves out a module whose declaration nobody knows yet, and it
        // could be the one. Only the whole list shows it.
        const { modules, catalog_complete: complete } = await this.catalogSnapshot();
        const enabled = modules.filter((module) => module.configured_enabled !== false);
        const offering = enabled.filter((module) => module.capabilities?.provides.includes(capability));
        const started = offering.filter(isCatalogEntryRunning).map((module) => module.module_id);
        if (started.length > 0)
            return { status: "running", moduleId: this.sole(capability, started) };
        if (offering.length > 0) {
            const away = offering.map((module) => ({ moduleId: module.module_id, state: module.state }));
            return { status: "away", modules: away.sort((a, b) => (a.moduleId < b.moduleId ? -1 : 1)) };
        }
        // Only a module that is on its way up can still turn out to offer it. One that
        // failed or stands still would keep the question open for good.
        const undeclared = enabled.some((module) => (module.state === "starting" || module.state === "restarting") && !module.capabilities);
        if (complete === undefined)
            return { status: "older_service" };
        return { status: complete === true && !undeclared ? "not_offered" : "unknown" };
    }
    /** Resolve every running catalog claimant in deterministic module-id order. */
    async resolveProviders(capability) {
        if (!isValidCapabilityIdentifier(capability)) {
            throw new SubcError(`malformed capability identifier ${JSON.stringify(capability)}`, "invalid_capability_identifier");
        }
        // An older daemon answers with all modules, so each row is still looked at.
        const modules = catalogEntries((await this.readCatalog({ provides: capability })).modules ?? []);
        return modules
            .filter(isCatalogEntryRunning)
            .filter((module) => module.capabilities?.provides.includes(capability) ?? false)
            .map((module) => module.module_id)
            .sort();
    }
    /**
     * Open a route and return its connection-bound immutable handle. At most
     * MAX_ROUTE_OPENS_IN_FLIGHT opens are outstanding at once; further calls wait
     * their turn.
     * A scoped open requires the caller to be the scope's owner or a listed carrier.
     */
    async routeOpen(target, identity, opts = {}) {
        const scope = validatedRouteScope(opts.scope);
        // Without a timeout the gate always grants a slot eventually.
        const release = (await this.routeOpenGate.acquire());
        try {
            return await this.sendRouteOpen(target, identity, { ...opts, scope });
        }
        finally {
            release();
        }
    }
    /** One route.open exchange. The caller holds a route-open gate slot. */
    async sendRouteOpen(target, identity, opts = {}, deadline = (this.opts?.now?.() ?? Date.now()) + DEFAULT_REQUEST_TIMEOUT_MS) {
        const scope = validatedRouteScope(opts.scope);
        const consumerIdentity = await routeOpenConsumerIdentity(opts);
        const reverseRequests = opts.reverseRequests ?? new ReverseRequestRegistry();
        reverseRequests.seal();
        const consumerCapabilities = reverseRequests.capabilities();
        const remaining = () => Math.max(0, deadline - (this.opts?.now?.() ?? Date.now()));
        let connection;
        let acceptsCloseReasons;
        do {
            connection = this.connectionToken;
            acceptsCloseReasons = await this.supportsCloseReasons(remaining());
            // A timer may fire up to a millisecond early, so one left counts as none.
            if (remaining() <= MIN_REQUEST_BUDGET_MS) {
                // server.describe used up the caller's time. A route.open sent now could not
                // be answered in time, so end here and leave the connection to its check,
                // because other calls may be running on it. The check waits for
                // setImmediate: until then the timed-out server.describe still counts as
                // pending and would keep the check from starting.
                setImmediate(() => this.probeLivenessAfterDeadline());
                throw new SubcError("the time ran out while server.describe was unanswered; route.open was not sent", REQUEST_DEADLINE_MARKER);
            }
        } while (connection !== this.connectionToken);
        const body = this.encode({
            op: "route.open",
            busy_refusals: true,
            target,
            identity,
            ...(acceptsCloseReasons ? { accepts_close_reasons: ACCEPTS_CLOSE_REASONS } : {}),
            ...(consumerIdentity ? { consumer_identity: consumerIdentity } : {}),
            ...(consumerCapabilities.length > 0 ? { consumer_capabilities: consumerCapabilities } : {}),
            ...(scope ? { scope: { owner: scope.owner, ref: scope.ref, scope_epoch: scope.scopeEpoch,
                    ...(scope.bindProof !== undefined ? { bind_proof: scope.bindProof } : {}),
                } } : {}),
        });
        let installed = null;
        const install = (frame) => {
            if (frame.header.ty !== FrameType.Response)
                return true;
            const parsed = this.parseJson(frame);
            if (typeof parsed.route_channel !== "number" || typeof parsed.route_epoch !== "number") {
                throw new SubcError(`route.open returned no route handle: ${JSON.stringify(parsed)}`);
            }
            installed = this.installRoute(parsed.route_channel, parsed.route_epoch, reverseRequests, readRouteOpenTarget(parsed.target));
            if (parsed.request_window !== undefined)
                this.gates.set(installed, new RequestGate(parsed.request_window, parsed.watch_window));
            this.routeModules.set(parsed.route_channel, target.module_id);
            return true;
        };
        const closeLateRoute = (frame) => {
            if (frame.header.ty !== FrameType.Response)
                return;
            try {
                const parsed = this.parseJson(frame);
                if (typeof parsed.route_channel !== "number" || typeof parsed.route_epoch !== "number")
                    return;
                const lateHandle = this.installRoute(parsed.route_channel, parsed.route_epoch);
                this.failHandle(lateHandle, new SubcError("late route.open was closed", "route_closed", undefined, "closed_by_caller"));
                this.liveRoutes.delete(lateHandle.channel);
                this.sendRouteGoodbye(lateHandle, true);
            }
            catch {
                this.closeConnectionAfterCleanupFailure();
            }
        };
        try {
            await this.controlRpc(body, install, closeLateRoute, remaining());
        }
        catch (error) {
            if (error instanceof SubcError && error.code === REQUEST_DEADLINE_MARKER)
                this.probeLivenessAfterDeadline();
            throw error;
        }
        if (!installed)
            throw new SubcError("route.open response was not installed");
        return installed;
    }
    /** Send a data-plane request on exactly the supplied route generation. */
    async request(handle, body, opts = {}) {
        this.assertLiveHandle(handle);
        const binary = opts.binary ?? false;
        const bytes = binary ? requireBinaryBody(body) : body instanceof Uint8Array ? body : this.encode(body);
        const priority = opts.priority ?? Priority.Interactive;
        const admission = opts.admissionClass ?? AdmissionClass.Normal;
        const reply = await this.send(handle, bytes, priority, admission, opts.timeoutMs, opts.onProgress, undefined, undefined, binary, opts.signal, validatedSleepGraceMs(opts.sleepGraceMs ?? this.opts.sleepGraceMs ?? DEFAULT_SLEEP_GRACE_MS));
        return this.decodeReply(reply);
    }
    /**
     * Managed route + request convenience. Opens and caches a route for the module,
     * reconnecting after transport drops with fresh route.open requests.
     * Scoped routes are isolated by owner/ref/epoch and require owner or carrier authority.
     * A scope-ending close permanently ends that scoped cache entry; other route
     * closes are evicted so a later call asks the daemon to open a fresh route.
     * A daemon refusal proving the module never received the request
     * (`unknown_channel`, `stale_route_epoch`, or `module_reloading` while the
     * module drains for a restart, reload or disable) evicts the cached route,
     * reopens it and resends once. A `module_reloading` resend is skipped when
     * `signal` is aborted or `timeoutMs` has run out, and its reopen waits out the
     * daemon's route.open refusals so it reaches the replacement process. A second
     * such refusal is thrown.
     */
    async call(moduleId, method, params, opts = {}) {
        if ((opts.targetKind ?? this.opts.targetKind) === "tool_provider") {
            throw new SubcError("call() sends a method envelope; use callTool(moduleId, name, args, opts) for a tool provider", "tool_provider_requires_call_tool");
        }
        if (opts.binary) {
            throw new SubcError("call() builds a JSON body and cannot send a binary request; use callBinary(moduleId, body, opts) with a Uint8Array", "binary_call_requires_call_binary");
        }
        const body = params === undefined ? { method } : { method, params };
        return (await this.managedCall(moduleId, body, opts));
    }
    /**
     * Managed tool-provider call. Opens and caches a `tool_provider` route for
     * the module — the same managed route path `call()` uses — and sends the
     * `ToolCallRequest` body the provider decodes: `{ name, arguments }` plus
     * only the optional members the caller supplies. It returns the provider's
     * reply exactly as `call()` returns replies. It inherits `call()`'s
     * retry and eviction behaviour (one in-place resend after
     * `unknown_channel`, `stale_route_epoch` or `module_reloading`; reconnect
     * recovery after a transport drop) because it runs through the same
     * managed-call path.
     */
    async callTool(moduleId, name, args = {}, opts = {}) {
        const body = { name, arguments: args };
        if (opts.tool_call_id !== undefined)
            body.tool_call_id = opts.tool_call_id;
        if (opts.progress_token !== undefined)
            body.progress_token = opts.progress_token;
        if (opts.call_key !== undefined)
            body.call_key = opts.call_key;
        if (opts.schema_pin !== undefined)
            body.schema_pin = opts.schema_pin;
        if (opts.preset !== undefined)
            body.preset = opts.preset;
        if (opts.origin !== undefined)
            body.origin = opts.origin;
        if (opts.output_refs !== undefined)
            body.output_refs = opts.output_refs;
        return (await this.managedCall(moduleId, body, { ...opts, targetKind: "tool_provider" }));
    }
    /**
     * Managed route + raw opaque-body request convenience. Unlike call(), this
     * sends bytes without a JSON method envelope because the BINARY flag is the
     * receiver's only signal that the body is not JSON. A BINARY reply resolves
     * to Uint8Array; a non-binary reply is decoded as JSON.
     */
    async callBinary(moduleId, body, opts = {}) {
        const bytes = requireBinaryBody(body);
        return this.managedCall(moduleId, bytes, { ...opts, binary: true });
    }
    async managedCall(moduleId, body, opts) {
        // One resend per call after a refusal that proves the module never
        // received the request (route dead, or the module draining).
        let retriedUnknownChannel = false;
        let bytes;
        const reconnect = {
            signal: opts.signal,
            callDeadline: opts.timeoutMs === undefined ? undefined : this.opts.now() + opts.timeoutMs,
        };
        for (;;) {
            const routeHandle = await this.cachedRouteHandle(moduleId, opts, reconnect);
            if (reconnect.waited && opts.signal?.aborted)
                throw this.reconnectAborted(opts.signal);
            // Before the remaining time is measured, because a large body takes time too.
            // A resend uses the same bytes.
            try {
                bytes ??= opts.binary ? requireBinaryBody(body) : body instanceof Uint8Array ? body : this.encode(body);
            }
            catch (error) {
                throw this.terminalCallError("managed call failed", error);
            }
            // Opening the route spends the call's time too. The request gets what is left.
            let requestOpts = opts;
            if (reconnect.callDeadline !== undefined) {
                const remaining = reconnect.callDeadline - this.opts.now();
                if (remaining < MIN_REQUEST_BUDGET_MS)
                    throw this.notSentCallError("the call deadline passed before the request was sent", new SubcError("call deadline exceeded", REQUEST_DEADLINE_MARKER));
                requestOpts = { ...opts, timeoutMs: remaining };
            }
            try {
                return await this.managedRequest(routeHandle, bytes, requestOpts);
            }
            catch (err) {
                if (!(err instanceof SubcCallError))
                    throw this.terminalCallError("managed call failed", err);
                // unknown_channel is the daemon ROUTER refusing an unrouted channel — the
                // request provably never reached a module, so one in-place retry cannot
                // double-execute anything. The cached bind is dead (module restarted and
                // its route-gone GOODBYE raced or was missed); evict it so the retry
                // re-opens the route instead of resending into the same dead channel.
                // stale_route_epoch is the same class with a sharper cause (subconscious
                // issue #39): the channel is known but its epoch was released while this
                // request was in flight. The daemon's contract for the code is
                // NOT-FORWARDED — dropped before delivery — so the retry is safe by
                // construction, and the remedy is identical: evict, re-open, resend once.
                const deadBindCode = isEstablishedRouteDead(err.cause instanceof SubcError ? (errorFrameFlags.get(err.cause) ?? 0) : 0, err.code);
                if (deadBindCode && !retriedUnknownChannel && !this.closeStarted) {
                    reconnect.sent = true;
                    retriedUnknownChannel = true;
                    this.evictRouteHandle(routeHandle);
                    continue;
                }
                // module_reloading answering a request on an established route is the
                // daemon's drain refusal: see isDataPlaneDrainRefusal. It shares the
                // single resend above, so a call resends at most once whichever code
                // arrives. Unlike a dead bind, the reopen waits out route.open refusals
                // while the old process drains and the new one starts, so a call whose
                // time has run out or whose signal was aborted is not resent.
                if (isDataPlaneDrainRefusal(err.code) && !retriedUnknownChannel && !this.closeStarted && !opts.signal?.aborted
                    && (reconnect.callDeadline === undefined || reconnect.callDeadline > this.opts.now())) {
                    reconnect.sent = true;
                    retriedUnknownChannel = true;
                    this.evictRouteHandle(routeHandle);
                    continue;
                }
                if (deadBindCode && retriedUnknownChannel) {
                    this.evictRouteHandle(routeHandle);
                }
                if (err.code === "route_closed") {
                    this.evictRouteHandle(routeHandle);
                    throw err;
                }
                if (err.kind === "not_sent") {
                    if (!this.closedErr || reconnect.sent)
                        throw err;
                    await this.waitForReconnect(reconnect, err);
                    continue;
                }
                if (err.kind === "outcome_unknown" && err.code !== DEADLINE_NO_DROP_CODE) {
                    // A route failure can have an unknown outcome without the shared socket
                    // failing. Only a diagnosed transport drop warrants replacing it.
                    if (this.closedErr)
                        this.scheduleReconnectAfterDrop(err);
                }
                else if (err.kind === "outcome_unknown" && err.code === DEADLINE_NO_DROP_CODE) {
                    // Keeping the socket is only correct when the socket is actually
                    // alive. A HALF-OPEN socket (peer gone with no FIN/RST — the
                    // post-sleep/wake shape) produces the identical observable, and
                    // keeping it pins every future call to a corpse: this exact keep
                    // turned one host sleep into a whole session's tool outage. The
                    // probe supplies the discriminator neither timer can.
                    this.probeLivenessAfterDeadline();
                }
                throw err;
            }
        }
    }
    /** Open a held request on exactly one route generation. */
    subscribe(handle, body, onEvent, opts = {}) {
        this.assertLiveHandle(handle);
        if (this.gates.has(handle))
            return this.subscribeGated(handle, body, onEvent, opts);
        return this.subscribeOnRoute(handle, body, onEvent, opts);
    }
    subscribeOnRoute(handle, body, onEvent, opts = {}) {
        const connection = this.connectionToken;
        const bytes = body instanceof Uint8Array ? body : this.encode(body);
        const priority = opts.priority ?? Priority.Interactive;
        const admission = opts.admissionClass ?? AdmissionClass.Normal;
        const corr = this.allocateCorr();
        const key = pendingKey(handle, corr);
        let subscriptionPending = null;
        let resolveClosed = null;
        let resolveEnded;
        const ended = new Promise((resolve) => { resolveEnded = resolve; });
        const endFailure = (err, frame) => {
            if (frame?.header.ty === FrameType.Error) {
                resolveEnded(subscriptionErrorEnd(err));
            }
            else if (err instanceof SubcError && err.closeReason && err.closeReason !== "connection_lost") {
                resolveEnded({ kind: "route_closed", reason: err.closeReason });
            }
            else {
                resolveEnded({ kind: "connection_lost" });
            }
        };
        const closed = new Promise((resolve, reject) => {
            if (this.closedErr) {
                endFailure(this.closedErr);
                reject(this.closedErr);
                return;
            }
            let encoded;
            try {
                // Mark held subscriptions so that a draining module doesn't wait for them to finish.
                encoded = encodeFrame(buildFrame(FrameType.Request, buildFlags(false, priority, false, admission) | SUBSCRIPTION_FLAG, handle?.channel ?? 0, handle?.epoch ?? 0, corr, bytes));
            }
            catch (error) {
                // Nothing is registered or sent yet, so no answer would ever end this subscription.
                const refused = error instanceof Error ? error : new SubcError(String(error));
                resolveEnded(subscriptionRefusedEnd(refused));
                reject(refused);
                return;
            }
            resolveClosed = resolve;
            subscriptionPending = {
                handle,
                resolve: (frame) => {
                    resolveEnded(frame.header.ty === FrameType.Response
                        ? { kind: "response", body: frame.body }
                        : { kind: "stream_end" });
                    resolve();
                },
                reject: (err, frame) => {
                    endFailure(err, frame);
                    reject(err);
                },
                onProgress: onEvent,
                timer: null,
                subscription: true,
                sentAtMs: performance.now(),
            };
            this.pending.set(key, subscriptionPending);
            writeBorrowed(this.sock, encoded, Date.now() + DEFAULT_REQUEST_TIMEOUT_MS).catch((err) => {
                const pending = this.pending.get(key);
                if (pending)
                    this.rejectPending(key, pending, err instanceof Error ? err : new SubcError(String(err)));
            });
        });
        let cancelled = false;
        const unsubscribe = () => {
            if (cancelled)
                return;
            cancelled = true;
            if (!subscriptionPending)
                return;
            if (resolveClosed)
                this.settle(key, subscriptionPending, () => {
                    resolveEnded({ kind: "cancelled" });
                    resolveClosed?.();
                });
            if (handle && this.isLiveHandle(handle))
                this.cancel(handle, corr, priority);
            else if (!handle && !this.closedErr && this.connectionToken === connection) {
                const frame = buildFrame(FrameType.Cancel, buildFlags(false, priority, false), 0, 0, corr, EMPTY_BODY);
                writeBorrowed(this.sock, encodeFrame(frame), Date.now() + DEFAULT_REQUEST_TIMEOUT_MS).catch(() => undefined);
            }
        };
        return { unsubscribe, closed, ended };
    }
    /**
     * Emit CANCEL for one in-flight request when its caller's signal fires.
     *
     * Emits only while the request is unsettled by this client's own book, which is
     * a fact it owns and can check without racing. It deliberately does NOT check
     * whether the route still exists: that would be a guess, and a wrong guess turns
     * a frame the daemon would harmlessly drop into a frame never sent -- removing
     * the caller's only chance at the cost of saving nothing.
     */
    attachCancelSignal(signal, key, handle, corr, priority) {
        if (!handle)
            return;
        const emit = () => {
            if (!this.pending.has(key))
                return;
            try {
                this.cancel(handle, corr, priority);
            }
            catch {
                // A stale handle or a closed socket cannot be acted on, and the caller
                // already treats an unanswered cancel as unknown rather than as failure.
            }
        };
        if (signal.aborted) {
            emit();
            return;
        }
        signal.addEventListener("abort", emit, { once: true });
        // `once` removes the listener only when abort fires; a request that
        // settles first would otherwise leave its closure on the signal, and a
        // long-lived signal reused across calls would accumulate one per request.
        const pending = this.pending.get(key);
        if (pending) {
            const previous = pending.onSettle;
            pending.onSettle = () => {
                previous?.();
                signal.removeEventListener("abort", emit);
            };
        }
    }
    /** Send a pure-header cancellation for an in-flight request. */
    cancel(handle, corr, priority = Priority.Interactive) {
        this.assertLiveHandle(handle);
        const cancel = buildFrame(FrameType.Cancel, buildFlags(false, priority, false), handle.channel, handle.epoch, corr, EMPTY_BODY);
        writeBorrowed(this.sock, encodeFrame(cancel), Date.now() + DEFAULT_REQUEST_TIMEOUT_MS).catch(() => undefined);
    }
    /** Poll status or liveness for exactly the supplied route generation. */
    async routePoll(handle, kind) {
        this.assertLiveHandle(handle);
        const body = this.encode({
            op: "route.poll",
            route_channel: handle.channel,
            route_epoch: handle.epoch,
            kind,
        });
        const reply = await this.controlRpc(body, (frame) => {
            if (frame.header.ty !== FrameType.Response)
                return true;
            const parsed = this.parseJson(frame);
            return parsed.route_channel === handle.channel && parsed.route_epoch === handle.epoch;
        });
        return this.parseJson(reply);
    }
    /** Tear down exactly the supplied route generation. */
    async closeRoute(handle, opts = {}) {
        this.assertLiveHandle(handle);
        for (const [key, cached] of this.routes) {
            if (cached.handle && sameRouteHandle(cached.handle, handle)) {
                cached.closed = true;
                cached.handle = null;
                this.routes.delete(key);
            }
        }
        if (opts.drain)
            await this.drainUnaryOnHandle(handle);
        this.failHandle(handle, new SubcError("route closed by closeRoute", "route_closed", undefined, "closed_by_caller"));
        if (this.liveRoutes.get(handle.channel) === handle)
            this.liveRoutes.delete(handle.channel);
        this.sendRouteGoodbye(handle);
    }
    /** Close a cached managed route by its route-open identity tuple. */
    async closeManagedRoute(target, identity, opts = {}) {
        const familiesKey = routeCacheKey(target, identity, await routeOpenConsumerIdentity(opts), (opts.reverseRequests ?? new ReverseRequestRegistry()).capabilities(), validatedRouteScope(opts.scope));
        const registryId = opts.reverseRequests && registryIds.get(opts.reverseRequests);
        const key = registryId === undefined ? undefined : `${familiesKey}\0${registryId}`;
        const handles = [];
        for (const cached of [...this.routes.values()]) {
            if (key === undefined ? cached.familiesKey !== familiesKey : cached.key !== key)
                continue;
            cached.closed = true;
            this.routes.delete(cached.key);
            if (cached.handle)
                handles.push(cached.handle);
            cached.handle = null;
        }
        await Promise.all(handles.map((handle) => this.closeRoute(handle, opts)));
    }
    /** Alias retained for callers that name the operation by protocol channel; it still requires a full handle. */
    async closeRouteChannel(handle, opts = {}) {
        await this.closeRoute(handle, opts);
    }
    close() {
        this.closeStarted = true;
        const error = new SubcError("client closed");
        if (this.reconnecting)
            this.finishReconnect(this.reconnecting, {
                error: this.notSentCallError("client closed before the request was sent"),
            });
        this.fail(error);
        this.sock.close();
    }
    drainUnaryOnHandle(handle) {
        const waiters = [];
        for (const pending of this.pending.values()) {
            if (pending.handle === handle && !pending.subscription) {
                waiters.push(new Promise((resolve) => {
                    const previous = pending.onSettle;
                    pending.onSettle = () => {
                        previous?.();
                        resolve();
                    };
                }));
            }
        }
        return Promise.all(waiters).then(() => undefined);
    }
    sendRouteGoodbye(handle, closeOnQueueFailure = false) {
        this.assertLiveConnection(handle);
        if (this.closedErr) {
            if (closeOnQueueFailure)
                this.closeConnectionAfterCleanupFailure();
            return;
        }
        const goodbye = buildFrame(FrameType.Goodbye, buildFlags(false, Priority.Interactive, false), handle.channel, handle.epoch, 0n, EMPTY_BODY);
        const write = writeTrackedBorrowed(this.sock, encodeFrame(goodbye), Date.now() + DEFAULT_REQUEST_TIMEOUT_MS);
        if (!write.queued && closeOnQueueFailure)
            this.closeConnectionAfterCleanupFailure();
        write.completed.catch(() => {
            if (closeOnQueueFailure && !write.queued)
                this.closeConnectionAfterCleanupFailure();
        });
    }
    static async openConnection(opts, signal) {
        const localTransport = opts.transport === "local";
        let conn;
        if (opts.connectionFile !== undefined) {
            conn = localTransport ? await readConnectionFileWithLocalEndpoint(opts.connectionFile)
                : await readConnectionFile(opts.connectionFile);
        }
        else if (opts.discoveredConnectionFile !== undefined) {
            conn = (await readDiscoveryConnectionFile(opts.discoveredConnectionFile)).infoForTransport(localTransport);
        }
        else {
            const { path, file } = await discoverConnection();
            conn = file.infoForTransport(localTransport);
            // Reconnect to the same installation, not whatever discovery finds next.
            opts.discoveredConnectionFile = path;
        }
        const deadline = Date.now() + (opts.handshakeTimeoutMs ?? DEFAULT_HANDSHAKE_TIMEOUT_MS);
        const endpoint = conn.endpoints[0];
        let sock;
        if (opts.transport === "local") {
            const local = conn.localEndpoint;
            if (!local)
                throw new SubcError("connection file has no local_endpoint", "local_endpoint_absent");
            if ((local.kind === "unix") !== (process.platform !== "win32")) {
                throw new SubcError("unsupported local endpoint kind on this platform", "local_endpoint_unsupported");
            }
            sock = await SubcSocket.connectLocal(local.kind === "unix" ? local.path : local.name, deadline, signal);
        }
        else {
            sock = await SubcSocket.connect(endpoint.host, endpoint.port, deadline, signal);
        }
        const abort = () => sock.close();
        signal?.addEventListener("abort", abort, { once: true });
        try {
            signal?.throwIfAborted();
            await authenticateClient(sock, conn, deadline);
            await bindConsumer(sock, deadline);
            signal?.throwIfAborted();
        }
        catch (err) {
            sock.close();
            throw err;
        }
        finally {
            signal?.removeEventListener("abort", abort);
        }
        return { sock, conn };
    }
    async controlRpc(body, acceptFrame, onLateResponse, timeoutMs) {
        return this.send(null, body, Priority.Interactive, AdmissionClass.Normal, timeoutMs, undefined, acceptFrame, onLateResponse);
    }
    send(...args) {
        const [handle, body, priority, admission, timeoutMs, onProgress, acceptFrame, onLateResponse, binary, signal, sleepGraceMs] = args;
        if (!handle || !this.gates.has(handle))
            return this.sendAttempt(...args);
        return this.gatedRequest(handle, false, timeoutMs, signal, (slot, remaining) => this.sendAttempt(handle, body, priority, admission, remaining, onProgress, acceptFrame, onLateResponse, binary, signal, sleepGraceMs, slot));
    }
    async gatedRequest(handle, watch, timeoutMs, signal, attempt) {
        const gate = this.gates.get(handle);
        const deadline = this.opts.now() + (timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS);
        let slot;
        try {
            slot = await gate.acquire(watch, deadline - this.opts.now(), signal);
        }
        catch (error) {
            throw this.notSentCallError("request was not sent while waiting for a route slot", error);
        }
        let delay = 25;
        let busyDeadlineError;
        try {
            for (;;) {
                if (gate.signal.aborted)
                    throw gate.signal.reason;
                if (signal?.aborted)
                    throw this.notSentCallError("request cancelled before write", signal.reason);
                this.assertLiveHandle(handle);
                const budget = deadline - this.opts.now();
                if (budget < MIN_REQUEST_BUDGET_MS)
                    throw busyDeadlineError ?? this.notSentCallError("request deadline elapsed before write", new Error("less than 1ms remains before the request deadline"));
                try {
                    return await attempt(slot, budget);
                }
                catch (error) {
                    const refusal = error instanceof SubcError ? error
                        : error instanceof SubcCallError && error.cause instanceof SubcError ? error.cause : undefined;
                    // Only a negotiated daemon-origin refusal proves that retry cannot
                    // execute a module operation twice. Keep the slot through the sleep.
                    if (!refusal || !isRouteBusyRetryable(errorFrameFlags.get(refusal) ?? 0, refusal.code, this.gates.get(handle) === gate))
                        throw error;
                    const exhausted = () => new SubcCallError("not_sent", `daemon refused before forwarding: ${refusal.message}`, "route_busy", refusal);
                    busyDeadlineError = exhausted();
                    const remaining = deadline - this.opts.now();
                    if (remaining <= 0 || signal?.aborted)
                        throw exhausted();
                    const ms = Math.min(remaining, delay * (0.5 + this.opts.random() * 0.5));
                    delay = Math.min(1_000, delay * 2);
                    const proceed = await this.busySleep(ms, gate.signal, signal);
                    if (gate.signal.aborted)
                        throw gate.signal.reason;
                    if (!proceed || this.opts.now() >= deadline)
                        throw exhausted();
                }
            }
        }
        finally {
            // A timed-out attempt that was written keeps its slot, held by its
            // correlation, until a late terminal arrives, because the daemon still
            // counts it. A refused or proven-unwritten attempt has no response
            // outstanding on the wire, so its slot is released here.
            if (!slot.inFlight)
                slot.release();
        }
    }
    async busySleep(ms, closed, signal) {
        if (closed.aborted || signal?.aborted)
            return false;
        let abort;
        const cancelled = new Promise((resolve) => { abort = () => resolve(false); });
        closed.addEventListener("abort", abort, { once: true });
        signal?.addEventListener("abort", abort, { once: true });
        try {
            return await Promise.race([this.opts.sleep(ms).then(() => true), cancelled]);
        }
        finally {
            closed.removeEventListener("abort", abort);
            signal?.removeEventListener("abort", abort);
        }
    }
    subscribeGated(handle, body, onEvent, opts) {
        const bytes = body instanceof Uint8Array ? body : this.encode(body);
        const priority = opts.priority ?? Priority.Interactive;
        const admission = opts.admissionClass ?? AdmissionClass.Normal;
        const abort = new AbortController();
        let current;
        let cancelled = false;
        let resolveClosed;
        let rejectClosed;
        let resolveEnded;
        const closed = new Promise((resolve, reject) => { resolveClosed = resolve; rejectClosed = reject; });
        const ended = new Promise((resolve) => { resolveEnded = resolve; });
        void this.gatedRequest(handle, true, undefined, abort.signal, (slot, remaining) => this.sendAttempt(handle, bytes, priority, admission, remaining, onEvent, undefined, undefined, false, undefined, undefined, slot, true, (key, pending, corr) => { current = { key, pending, corr }; }))
            .then((frame) => {
            if (cancelled)
                return;
            resolveEnded(frame.header.ty === FrameType.Response ? { kind: "response", body: frame.body } : { kind: "stream_end" });
            resolveClosed();
        }, (error) => {
            if (cancelled)
                return;
            if (error instanceof SubcError && error.closeReason)
                resolveEnded(error.closeReason === "connection_lost"
                    ? { kind: "connection_lost" } : { kind: "route_closed", reason: error.closeReason });
            else if (error instanceof SubcError || error instanceof SubcCallError)
                resolveEnded(subscriptionErrorEnd(error));
            // The reader closes the connection with this error too. Only an error from
            // before the request was registered is about the request itself.
            else if (error instanceof DecodeError && !current && !this.closedErr)
                resolveEnded(subscriptionRefusedEnd(error));
            else
                resolveEnded({ kind: "connection_lost" });
            rejectClosed(error);
        });
        return { closed, ended, unsubscribe: () => {
                if (cancelled)
                    return;
                cancelled = true;
                abort.abort();
                if (current && this.pending.get(current.key) === current.pending) {
                    const { key, pending, corr } = current;
                    this.settle(key, pending, () => pending.reject(new SubcError("subscription cancelled")));
                    if (this.isLiveHandle(handle))
                        this.cancel(handle, corr, priority);
                }
                resolveEnded({ kind: "cancelled" });
                resolveClosed();
            } };
    }
    sendAttempt(handle, body, priority, admission, timeoutMs, onProgress, acceptFrame, onLateResponse, binary = false, signal, sleepGraceMs = this.opts.sleepGraceMs ?? DEFAULT_SLEEP_GRACE_MS, slot, subscription = false, registered) {
        if (handle)
            this.assertLiveHandle(handle);
        if (this.closedErr)
            return Promise.reject(this.closedErr);
        const ms = timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
        const deadline = this.opts.now() + ms;
        let corr;
        try {
            corr = this.allocateCorr();
        }
        catch (error) {
            return Promise.reject(error);
        }
        const key = pendingKey(handle, corr);
        const channel = handle?.channel ?? 0;
        const epoch = handle?.epoch ?? 0;
        const encoded = encodeFrame(buildFrame(FrameType.Request, buildFlags(binary, priority, false, admission) | (subscription ? SUBSCRIPTION_FLAG : 0), channel, epoch, corr, body));
        // Copying a large body into its frame spends the request's time too.
        const remaining = deadline - this.opts.now();
        if (remaining < MIN_REQUEST_BUDGET_MS) {
            return Promise.reject(new SubcError(this.timeoutMessage(channel, corr, ms), REQUEST_DEADLINE_MARKER));
        }
        return new Promise((resolve, reject) => {
            const pending = {
                handle,
                resolve,
                reject,
                onProgress,
                timer: null,
                acceptFrame,
                onLateResponse,
                slot,
                subscription,
            };
            if (!subscription)
                this.armRequestTimeout(key, pending, channel, corr, ms, remaining, sleepGraceMs);
            this.pending.set(key, pending);
            registered?.(key, pending, corr);
            if (slot && handle) {
                slot.inFlight = true;
                this.slots.set(key, { handle, slot });
            }
            const write = writeTrackedBorrowed(this.sock, encoded, Date.now() + remaining);
            if (slot && !write.queued) {
                this.slots.delete(key);
                slot.inFlight = false;
                slot.release();
            }
            write.completed.catch((error) => {
                // Preserve the socket's public error shape. Slot ownership above uses
                // write.queued, not the error's class, to prove an attempt was unsent.
                if (error instanceof SocketWriteNotQueuedError || error instanceof SocketWriteQueuedError)
                    error = error.cause ?? error;
                const current = this.pending.get(key);
                // A route.open that runs out of time while its write is unfinished says
                // nothing about the connection. Its own timer, set to the same time, ends
                // it as a deadline and closes the route if the daemon still grants it.
                if (current?.onLateResponse && error instanceof SocketTimeoutError)
                    return;
                if (current)
                    this.rejectPending(key, current, error instanceof Error ? error : new SubcError(String(error)));
            });
            // Queue REQUEST first: an already-aborted signal emits CANCEL immediately,
            // and the daemon can only cancel a correlation it has already received.
            if (signal)
                this.attachCancelSignal(signal, key, handle, corr, priority);
        });
    }
    /** The timer runs for `remaining`. The error names `ms`, the time that the caller gave. */
    armRequestTimeout(key, pending, channel, corr, ms, remaining, sleepGraceMs) {
        pending.sleepGrace = { wallStartMs: Date.now(), awakeStartMs: performance.now(), ms: sleepGraceMs, used: false };
        pending.timer = setTimeout(() => this.arbitrateTimeout(key, pending, channel, corr, ms), remaining);
    }
    /**
     * A request-deadline timer has fired. Before settling as a timeout, arbitrate
     * the timer-vs-poll race: a reply may already be in the socket buffer, unread
     * only because the loop was starved. Yield one check phase (setImmediate) so a
     * fully-buffered reply dispatches and wins via settle()'s identity guard; then,
     * only while the reader is actively draining THIS socket (a frame mid-arrival),
     * grant a single hard-capped grace before finally settling. Absent replies
     * still settle right after the check phase. The settle carries the deadline
     * marker so the managed classifier reports deadline-not-drop.
     */
    arbitrateTimeout(key, pending, channel, corr, ms) {
        const settleAsTimeout = () => {
            if (pending.onLateResponse)
                this.lateResponses.set(key, pending.onLateResponse);
            if (pending.slot?.inFlight && pending.handle && this.isLiveHandle(pending.handle))
                this.cancel(pending.handle, corr);
            this.rejectPending(key, pending, new SubcError(this.timeoutMessage(channel, corr, ms), REQUEST_DEADLINE_MARKER));
        };
        const graceDeadline = Date.now() + this.opts.timeoutArbitrationGraceMs;
        const arbitrate = () => {
            // Already settled (by dispatch, fail, GOODBYE, or close)? Nothing to do.
            if (this.pending.get(key) !== pending)
                return;
            // A reply is mid-arrival on this socket (or bytes are buffered), and we are
            // still inside the grace window: give the reader another turn to finish
            // dispatching it. The generation guard in readLoop keeps this scoped to the
            // live socket; the grace cap keeps it from approaching the body-read timeout.
            const readerDraining = this.readerActive || this.sock.bufferedBytes() > 0;
            if (readerDraining && Date.now() < graceDeadline) {
                setImmediate(arbitrate);
                return;
            }
            const sleep = pending.sleepGrace;
            if (sleep && !sleep.used && sleep.ms > 0) {
                const wallElapsed = Date.now() - sleep.wallStartMs;
                const awakeElapsed = performance.now() - sleep.awakeStartMs;
                const sleptMs = wallElapsed - awakeElapsed;
                // Some platforms count sleep in performance.now() too. Then the clocks
                // advance together and no grace is granted: the safe, unchanged behaviour.
                if (sleptMs > SLEEP_DETECTION_THRESHOLD_MS) {
                    sleep.used = true;
                    pending.timer = setTimeout(() => this.arbitrateTimeout(key, pending, channel, corr, ms), sleep.ms);
                    return;
                }
            }
            settleAsTimeout();
        };
        setImmediate(arbitrate);
    }
    async managedRequest(handle, bytes, opts) {
        const binary = opts.binary ?? false;
        const priority = opts.priority ?? Priority.Interactive;
        const admission = opts.admissionClass ?? AdmissionClass.Normal;
        try {
            const reply = await this.sendManaged(handle, bytes, priority, admission, opts.timeoutMs, opts.onProgress, binary, opts.signal, validatedSleepGraceMs(opts.sleepGraceMs ?? this.opts.sleepGraceMs ?? DEFAULT_SLEEP_GRACE_MS));
            return this.decodeReply(reply);
        }
        catch (error) {
            if (error instanceof SubcCallError)
                throw error;
            throw this.terminalCallError("managed call failed", error);
        }
    }
    sendManaged(...args) {
        const [handle, body, priority, admission, timeoutMs, onProgress, binary, signal, sleepGraceMs] = args;
        if (!this.gates.has(handle))
            return this.sendManagedAttempt(...args);
        return this.gatedRequest(handle, false, timeoutMs, signal, (slot, remaining) => this.sendManagedAttempt(handle, body, priority, admission, remaining, onProgress, binary, signal, sleepGraceMs, slot));
    }
    sendManagedAttempt(handle, body, priority, admission, timeoutMs, onProgress, binary = false, signal, sleepGraceMs = this.opts.sleepGraceMs ?? DEFAULT_SLEEP_GRACE_MS, slot) {
        try {
            this.assertLiveHandle(handle);
        }
        catch (error) {
            return Promise.reject(this.notSentCallError("request used a stale route handle", error));
        }
        if (this.closedErr) {
            return Promise.reject(this.notSentCallError("request was not sent because the subc connection was already closed", this.closedErr));
        }
        const ms = timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
        const deadline = this.opts.now() + ms;
        let corr;
        try {
            corr = this.allocateCorr();
        }
        catch (error) {
            return Promise.reject(this.notSentCallError("request correlation allocator was exhausted", error));
        }
        const key = pendingKey(handle, corr);
        const encoded = encodeFrame(buildFrame(FrameType.Request, buildFlags(binary, priority, false, admission), handle.channel, handle.epoch, corr, body));
        // Copying a large body into its frame spends the call's time too.
        const remaining = deadline - this.opts.now();
        if (remaining < MIN_REQUEST_BUDGET_MS) {
            return Promise.reject(this.notSentCallError("the call deadline passed before the request was sent", new SubcError("call deadline exceeded", REQUEST_DEADLINE_MARKER)));
        }
        let handedToSocket = false;
        const classifyFailure = (error) => {
            if (!handedToSocket)
                return this.notSentCallError("request bytes were not queued to the subc socket", error);
            if (error instanceof SubcError && error.code === REQUEST_DEADLINE_MARKER) {
                return new SubcCallError("outcome_unknown", `managed call deadline exceeded after request bytes were queued to the local socket; no terminal response was observed; outcome unknown${causeMessage(error)}`, DEADLINE_NO_DROP_CODE, error);
            }
            return this.outcomeUnknownCallError("connection dropped before the managed call returned a response", error);
        };
        return new Promise((resolve, reject) => {
            const pending = {
                handle,
                resolve,
                reject,
                onProgress,
                timer: null,
                classifyFailure,
                slot,
            };
            this.armRequestTimeout(key, pending, handle.channel, corr, ms, remaining, sleepGraceMs);
            this.pending.set(key, pending);
            if (slot) {
                slot.inFlight = true;
                this.slots.set(key, { handle, slot });
            }
            const write = writeTrackedBorrowed(this.sock, encoded, Date.now() + remaining);
            handedToSocket = write.queued;
            if (slot && !write.queued) {
                this.slots.delete(key);
                slot.inFlight = false;
                slot.release();
            }
            write.completed.catch((error) => {
                const current = this.pending.get(key);
                if (current)
                    this.rejectPending(key, current, error instanceof Error ? error : new SubcError(String(error)));
            });
            // Preserve REQUEST/CANCEL order even when the signal was already aborted.
            if (signal && write.queued)
                this.attachCancelSignal(signal, key, handle, corr, priority);
        });
    }
    async cachedRouteHandle(moduleId, opts, reconnect) {
        const scope = validatedRouteScope(opts.scope);
        const identity = opts.identity ?? this.opts.identity;
        if (!identity) {
            throw new SubcCallError("terminal", "managed call requires a BindIdentity in SubcClient.connect({ identity }) or call(..., { identity })", "missing_identity");
        }
        const target = { kind: opts.targetKind ?? this.opts.targetKind, module_id: moduleId };
        const consumerIdentity = await routeOpenConsumerIdentity(opts);
        const reverseRequests = opts.reverseRequests ?? new ReverseRequestRegistry();
        reverseRequests.seal();
        const families = reverseRequests.capabilities();
        const familiesKey = routeCacheKey(target, identity, consumerIdentity, families, scope);
        const key = families.length === 0 ? familiesKey : `${familiesKey}\0${registryIdOf(reverseRequests)}`;
        // The retries end at the retry deadline or at the call's own timeoutMs,
        // whichever comes first. Without timeoutMs the call has no overall deadline
        // here: the default request timeout bounds only the response wait.
        const startedAt = this.opts.now();
        const callDeadline = reconnect.callDeadline;
        const retryDeadline = startedAt + this.opts.routeOpenRetryDeadlineMs;
        const deadline = callDeadline === undefined ? retryDeadline : Math.min(retryDeadline, callDeadline);
        let refusals = new RouteOpenRefusals();
        for (;;) {
            let cached = this.routes.get(key);
            if (!cached) {
                cached = {
                    key,
                    familiesKey,
                    moduleId,
                    target,
                    identity,
                    scope,
                    consumerIdentity,
                    reverseRequests,
                    handle: null,
                    opening: null,
                };
                this.routes.set(key, cached);
            }
            if (cached.endReason !== undefined)
                throw this.endedCachedRoute(cached.endReason);
            if (cached.handle && this.isLiveHandle(cached.handle))
                return cached.handle;
            let opening = cached.opening;
            const sharesOpening = opening !== null;
            if (!opening) {
                const entry = cached;
                opening = entry.opening = this.openCachedRoute(entry, deadline, refusals).finally(() => {
                    entry.opening = null;
                });
            }
            // Another call is already opening this route, on its own deadline. Share its
            // result, but never wait past this call's own timeout for it.
            try {
                return await (sharesOpening && callDeadline !== undefined
                    ? this.awaitOpeningUntil(opening, callDeadline, moduleId, refusals)
                    : opening);
            }
            catch (error) {
                if (error instanceof RouteOpenDisconnected) {
                    if (cached.closed)
                        throw this.routeClosedDuringOpen();
                    if (reconnect.sent)
                        throw this.notSentCallError("the connection was lost while reopening the route", error.cause);
                    cached.reconnectWaiters = (cached.reconnectWaiters ?? 0) + 1;
                    try {
                        await this.waitForReconnect(reconnect, error.cause);
                    }
                    finally {
                        cached.reconnectWaiters--;
                    }
                    if (cached.closed)
                        throw this.routeClosedDuringOpen();
                    refusals = error.refusals;
                    continue;
                }
                // The other call's time ran out, not this one's: go round again and open
                // the route on this call's own time. Every other failure counts for both,
                // and a closed route or an aborted call must not open anything new.
                const seen = error instanceof SubcCallError ? expiredOpenings.get(error) : undefined;
                if (!sharesOpening || !seen || cached.closed || opts.signal?.aborted || this.opts.now() >= deadline)
                    throw error;
                refusals = seen;
            }
        }
    }
    awaitOpeningUntil(opening, deadline, moduleId, refusals) {
        return new Promise((resolve, reject) => {
            const timer = setTimeout(
            // Refusals from an earlier opening this call shared say more than its own timeout.
            () => reject(refusals.last
                ? this.routeOpenRetryExhausted(moduleId, refusals)
                : this.notSentCallError("call deadline elapsed waiting for another call's route.open")), Math.max(0, deadline - this.opts.now()));
            opening.then((handle) => {
                clearTimeout(timer);
                resolve(handle);
            }, (error) => {
                clearTimeout(timer);
                reject(error);
            });
        });
    }
    async openCachedRoute(cached, deadline, refusals) {
        let routeRetryDelay = this.opts.reconnectBackoff.baseMs;
        for (;;) {
            if (cached.closed)
                throw this.routeClosedDuringOpen();
            if (cached.endReason !== undefined)
                throw this.endedCachedRoute(cached.endReason);
            if (this.closeStarted)
                throw this.notSentCallError("client closed before the request was sent");
            if (this.closedErr)
                throw new RouteOpenDisconnected(this.closedErr, refusals);
            if (cached.handle && this.isLiveHandle(cached.handle))
                return cached.handle;
            // Do not start a zero-budget control call after the last retry sleep: its
            // local timeout would hide the daemon refusal that exhausted the deadline.
            if (this.opts.now() >= deadline) {
                if (refusals.last)
                    throw this.routeOpenRetryExhausted(cached.moduleId, refusals);
                throw this.routeOpenExpired(cached.moduleId, refusals);
            }
            // Waiting for a free slot spends the same deadline as retrying refusals.
            const release = await this.routeOpenGate.acquire(Math.max(0, deadline - this.opts.now()));
            if (!release)
                throw this.routeOpenRetryExhausted(cached.moduleId, refusals);
            let outcome;
            try {
                outcome = {
                    handle: await this.sendRouteOpen(cached.target, cached.identity, {
                        scope: cached.scope,
                        consumerIdentity: cached.consumerIdentity ?? (hasClaimBinding() ? undefined : null),
                        reverseRequests: cached.reverseRequests,
                    }, deadline),
                };
            }
            catch (error) {
                outcome = { error };
            }
            finally {
                release();
            }
            if ("handle" in outcome) {
                const { handle } = outcome;
                if (cached.closed) {
                    this.failHandle(handle, new SubcError("route closed during route.open", "route_closed", undefined, "closed_by_caller"));
                    this.liveRoutes.delete(handle.channel);
                    this.sendRouteGoodbye(handle);
                    throw this.routeClosedDuringOpen();
                }
                cached.handle = handle;
                return handle;
            }
            const { error } = outcome;
            if (error instanceof SubcCallError && error.code === "route_closed")
                throw error;
            if (!this.closeStarted && isConsumerReconnectTransient(error)) {
                throw new RouteOpenDisconnected(error, refusals);
            }
            if (!this.closeStarted && error instanceof SubcError && isRetryableRouteOpenRefusal(error)) {
                // The deadline is the ONLY binder here. An attempt cap used to share
                // this condition, and because the capped backoff sums to ~3.1s it
                // strictly dominated the deadline — the advertised reload patience was
                // never delivered, so every module restart whose reload exceeded ~3s
                // failed managed callers with module_reloading. A restart legitimately
                // keeps routes refused for about a minute; the backoff cap below bounds
                // retry pressure instead.
                refusals.record(error);
                const remaining = deadline - this.opts.now();
                if (remaining > 0) {
                    // Every route on a connection is closed together when its module
                    // drains, so without jitter they all retry in lock step and arrive at
                    // the daemon as one burst each round.
                    await this.opts.sleep(Math.min(equalJitter(routeRetryDelay, this.opts.random), remaining));
                    routeRetryDelay = Math.min(routeRetryDelay * 2, this.opts.reconnectBackoff.capMs);
                    continue;
                }
                throw this.routeOpenRetryExhausted(cached.moduleId, refusals);
            }
            // route.open's control call is bounded by the same deadline, so the last
            // attempt can time out locally with only a millisecond or two left. The
            // caller's request was still never sent: report the refusals that used up
            // the deadline, not the local timeout of the final, unanswered attempt.
            // The real control timer can expire before the injected retry clock moves;
            // its timeout alone proves that the route-open budget has elapsed.
            if (!this.closeStarted && error instanceof SubcError && error.code === REQUEST_DEADLINE_MARKER) {
                if (refusals.last)
                    throw this.routeOpenRetryExhausted(cached.moduleId, refusals);
                throw this.routeOpenExpired(cached.moduleId, refusals, error);
            }
            throw this.terminalCallError(`route.open failed for module ${cached.moduleId}`, error);
        }
    }
    /** The not_sent error for an opening that ran out of time without any refusal. */
    routeOpenExpired(moduleId, refusals, cause) {
        const expired = this.notSentCallError(`the route to module ${moduleId} was not open before the deadline`, cause ?? new SubcError("the time ran out before route.open could be sent", REQUEST_DEADLINE_MARKER));
        expiredOpenings.set(expired, refusals);
        return expired;
    }
    /**
     * The not_sent error for a route.open whose retry deadline ran out. Its code
     * and cause are the most recent refusal, as they always were; its message
     * describes the most informative refusal seen, so a module that was reloading
     * is not reported as admission pressure on the client's own connection.
     */
    routeOpenRetryExhausted(moduleId, refusals) {
        const { best, last, count } = refusals;
        if (!best || !last) {
            const unopened = this.notSentCallError(`route.open for module ${moduleId} waited until its deadline for one of ${MAX_ROUTE_OPENS_IN_FLIGHT} route.open slots on this connection`);
            expiredOpenings.set(unopened, refusals);
            return unopened;
        }
        const recent = last === best ? "" : `; the most recent refusal was ${describeRouteOpenRefusal(last)}`;
        const exhausted = new SubcCallError("not_sent", `route.open failed for module ${moduleId}: ${describeRouteOpenRefusal(best)} (retry deadline exhausted after ${count} attempts${recent})`, last.code, last);
        expiredOpenings.set(exhausted, refusals);
        return exhausted;
    }
    // Frames received so far; read by the liveness probe. A count and not a time,
    // because the computer's clock can be set back between a Ping and its Pong.
    inboundFrames = 0;
    // Single-flight guard: overlapping deadline-no-drop settles share one probe.
    livenessProbe = null;
    /**
     * Discriminate event-loop starvation from a half-open socket after a
     * deadline-no-drop settle. The arbitration deliberately keeps the socket on
     * that verdict (a late-read reply under load must not cost a healthy
     * connection), but a half-open socket — peer vanished with no FIN/RST, as
     * after host sleep/wake — yields the SAME verdict forever, so the keep
     * becomes a permanent pin to a dead transport. The discriminator is
     * socket-level liveness evidence: send a channel-0 Ping (the daemon always
     * answers — subc-core control.rs) and require ANY inbound frame within the
     * window; the Pong suffices, and a busy socket's other traffic proves the
     * link just as well. Silence convicts: the socket is failed with a named
     * cause and closed, so the ordinary drop path (pending rejection now,
     * reconnect on the next call) takes over.
     *
     * Starvation cannot be falsely convicted by a short window: a loop starved
     * enough to delay the read loop delays this probe's own timer identically,
     * and when both wake the buffered Pong dispatches before the check runs.
     *
     * A CHANNEL-0 REQUEST THAT CAN HOLD THE DAEMON'S LOOP KEEPS THE PROBE FROM
     * STARTING. The daemon reads a connection in one loop and works on most
     * channel-0 requests inside it, one after another: catalog.list,
     * server.describe and route.poll, for example. While it does, OUR Ping sits
     * unread behind the request, so silence says nothing about the socket. Two
     * kinds of pending request cannot hold the loop: a route.open, because the
     * daemon waits for the module in a task of its own, and a subscription that
     * has had its first answer, because the loop is done with it and it stays
     * pending only for later events. Both can be pending for as long as the
     * connection lives, so they must not keep the probe from starting. A
     * subscription still waiting for its first answer has no deadline either, so
     * it counts only for as long as an ordinary request may take. After that, its
     * missing answer is no reason to trust the socket.
     *
     * A control request that appears during the window changes nothing: it was
     * written after the Ping on the same socket, so it cannot hold the Ping up. It
     * is also the normal case on a dead connection, where the next call waits for
     * its own route.open; sparing the socket for it would keep the dead connection
     * for as long as calls follow each other.
     *
     * Runs after a managed call on an open route, and after any route.open, that
     * got no answer in time, also when the time ran out before the route.open could
     * be sent because server.describe was unanswered. A slow module leaves a route.open unanswered too, but
     * the daemon still answers the Ping, so the connection stays.
     */
    hasRequestHoldingDaemonLoop() {
        const now = performance.now();
        for (const pending of this.pending.values()) {
            if (pending.handle !== null)
                continue;
            if (pending.onLateResponse)
                continue; // set only for route.open
            if (pending.subscription && pending.answered)
                continue;
            if (pending.sentAtMs !== undefined && now - pending.sentAtMs >= DEFAULT_REQUEST_TIMEOUT_MS)
                continue;
            return true;
        }
        return false;
    }
    probeLivenessAfterDeadline() {
        if (this.livenessProbe || this.closeStarted || this.closedErr)
            return;
        if (this.hasRequestHoldingDaemonLoop())
            return; // silence would be self-explained; the next unanswered request tries again
        const sock = this.sock;
        const generation = this.generation;
        let corr;
        try {
            corr = this.allocateCorr();
        }
        catch {
            return; // allocator exhausted: the next reconnect resets it
        }
        const framesBefore = this.inboundFrames;
        const ping = buildFrame(FrameType.Ping, buildFlags(false, Priority.Interactive, false, AdmissionClass.Normal), 0, 0, corr, new Uint8Array());
        const probe = (async () => {
            // A failed WRITE is not exonerating: swallow it and let the window
            // check run — a socket that cannot carry a Ping will not produce an
            // inbound frame either, and conviction is the right verdict.
            await writeBorrowed(sock, encodeFrame(ping), Date.now() + this.opts.livenessProbeWindowMs).catch(() => { });
            await this.opts.sleep(this.opts.livenessProbeWindowMs);
            if (this.sock !== sock || this.generation !== generation || this.closeStarted)
                return;
            if (this.inboundFrames !== framesBefore)
                return; // link proven — keep the socket
            this.fail(new SocketClosedError(`liveness probe convicted a half-open socket: no inbound frame for ${this.opts.livenessProbeWindowMs}ms after a channel-0 Ping (deadline-no-drop settles preceded this); closing so the next call reconnects`));
            sock.close();
        })().finally(() => {
            this.livenessProbe = null;
        });
        this.livenessProbe = probe;
    }
    scheduleReconnectAfterDrop(err) {
        if (this.closeStarted || this.reconnecting)
            return;
        this.startReconnect(err, true);
    }
    reconnectAborted(signal) {
        return this.notSentCallError("the call was aborted before the request was sent", signal.reason);
    }
    async waitForReconnect(call, trigger) {
        if (this.closeStarted)
            throw this.notSentCallError("client closed before the request was sent");
        const { signal, callDeadline } = call;
        if (signal?.aborted)
            throw this.reconnectAborted(signal);
        const now = this.opts.now();
        call.waited = true;
        const waitDeadline = call.waitDeadline ??= this.opts.customReconnectBackoff ? Infinity : now + MANAGED_RECONNECT_WAIT_MS;
        const deadline = Math.min(callDeadline ?? Infinity, waitDeadline);
        const expired = (cause) => deadline < waitDeadline
            ? new DaemonUnavailableError(new SubcError("call deadline exceeded while reconnecting", REQUEST_DEADLINE_MARKER))
            : new DaemonUnavailableError(cause, true);
        if (now >= deadline)
            throw expired(trigger);
        const run = this.reconnecting ?? this.startReconnect(trigger, false);
        await new Promise((resolve, reject) => {
            let timer;
            const abort = () => waiter.finish({ error: this.reconnectAborted(signal) });
            const waiter = {
                deadline,
                expire: () => waiter.finish({ error: expired(run.lastError) }),
                finish: (result) => {
                    clearTimeout(timer);
                    signal?.removeEventListener("abort", abort);
                    run.waiters.delete(waiter);
                    if (!run.background && run.waiters.size === 0)
                        this.finishReconnect(run);
                    if (result)
                        reject(this.notSentRecoveryError("the request was not sent because reconnect failed", result.error));
                    else
                        resolve();
                },
            };
            run.waiters.add(waiter);
            signal?.addEventListener("abort", abort, { once: true });
            if (Number.isFinite(deadline))
                timer = setTimeout(waiter.expire, deadline - now);
            run.speedUp?.();
        });
    }
    startReconnect(trigger, background) {
        const run = { cancel: new AbortController(), waiters: new Set(), background, lastError: trigger };
        this.reconnecting = run;
        void this.reconnectWithRetry(run).then(() => this.finishReconnect(run), (error) => this.finishReconnect(run, { error }));
        return run;
    }
    finishReconnect(run, result) {
        if (this.reconnecting !== run)
            return;
        this.reconnecting = null;
        run.cancel.abort();
        for (const waiter of run.waiters)
            waiter.finish(result);
    }
    expireReconnectWaiters(run) {
        const now = this.opts.now();
        for (const waiter of run.waiters) {
            if (now >= waiter.deadline)
                waiter.expire();
        }
    }
    async reconnectWithRetry(run) {
        const signal = run.cancel.signal;
        const { reconnectBackoff: backoff, customReconnectBackoff: custom } = this.opts;
        let attempt = 0;
        let delay = backoff.baseMs;
        for (;;) {
            this.expireReconnectWaiters(run);
            signal.throwIfAborted();
            attempt += 1;
            try {
                const opened = await SubcClient.openConnection(this.opts, signal);
                this.expireReconnectWaiters(run);
                if (signal.aborted) {
                    opened.sock.close();
                    throw signal.reason;
                }
                this.replaceConnection(opened);
                return;
            }
            catch (err) {
                signal.throwIfAborted();
                run.lastError = err;
                const transient = isConsumerReconnectTransient(err);
                if (!transient)
                    throw err;
                const attemptsExhausted = attempt >= backoff.maxAttempts;
                if (attemptsExhausted)
                    run.background = false;
                this.expireReconnectWaiters(run);
                signal.throwIfAborted();
                if (attemptsExhausted && (custom || run.waiters.size === 0)) {
                    if (!(err instanceof AuthError))
                        throw new DaemonUnavailableError(err);
                    // An auth failure that survives the whole budget (which re-reads the
                    // connection file every attempt) is no longer explainable by key
                    // rotation — but the raw "impostor daemon" wording sent a real
                    // operator down the wrong path, so name the likelier operational
                    // causes and the recovery action.
                    if (err instanceof AuthError && attempt > 1) {
                        throw new AuthError(`reconnect gave up after ${attempt} attempts: ${err.message} — the connection file and the daemon's key disagree persistently ` +
                            `(daemon restarting in a loop, split connection-file paths, or a genuinely foreign daemon on this port); ` +
                            `check the daemon, then restart this host app`);
                    }
                    throw err;
                }
                let pause = delay;
                if (!custom && run.waiters.size > 0) {
                    pause = Math.min(pause, MANAGED_RECONNECT_MAX_PAUSE_MS);
                    if (!run.background) {
                        let nextDeadline = Infinity;
                        for (const waiter of run.waiters)
                            nextDeadline = Math.min(nextDeadline, waiter.deadline);
                        pause = Math.min(pause, Math.max(0, nextDeadline - this.opts.now()));
                    }
                }
                await this.sleepForReconnect(run, pause, !custom && pause > MANAGED_RECONNECT_MAX_PAUSE_MS);
                delay = Math.min(delay * 2, backoff.capMs);
            }
        }
    }
    sleepForReconnect(run, ms, canSpeedUp) {
        const signal = run.cancel.signal;
        return new Promise((resolve, reject) => {
            let timer;
            const cleanup = () => {
                clearTimeout(timer);
                signal.removeEventListener("abort", abort);
                if (run.speedUp === done)
                    run.speedUp = undefined;
            };
            const done = () => { cleanup(); resolve(); };
            const abort = () => { cleanup(); reject(signal.reason); };
            signal.addEventListener("abort", abort, { once: true });
            // A caller joining a background retry should not inherit its longer pause.
            if (canSpeedUp)
                run.speedUp = done;
            if (this.opts.reconnectSleep) {
                void this.opts.reconnectSleep(ms).then(done, (error) => { cleanup(); reject(error); });
            }
            else {
                timer = setTimeout(done, ms);
            }
        });
    }
    replaceConnection(opened) {
        // The old reader is generation-gated and cannot fail its waiters after the
        // swap. Settle them now, before correlation numbers can be reused.
        this.fail(new SubcError("subc connection replaced"));
        this.sock.close();
        this.sock = opened.sock;
        this.currentConn = opened.conn;
        this.closedErr = null;
        this.generation += 1;
        this.connectionToken = newConnectionToken();
        this.liveRoutes.clear();
        this.lateResponses.clear();
        this.nextCorr = 1n;
        this.closeReasonSupport = undefined;
        void this.readLoop(opened.sock, this.generation);
    }
    // A request timeout carries the local socket port and (channel, corr) so a
    // packet capture can pinpoint the exact on-wire exchange — the decisive evidence
    // for whether a "timed out" reply was actually delivered to this socket (a
    // client-local demux problem) or never sent (a daemon/module problem).
    timeoutMessage(channel, corr, ms) {
        const port = this.sock.localPort();
        const where = port === null ? "channel" : `local_port=${port} channel`;
        return `request on ${where} ${channel} corr ${corr} timed out after ${ms}ms`;
    }
    routeClosedDuringOpen() {
        const cause = new SubcError("route was closed before route.open completed", "route_closed", undefined, "closed_by_caller");
        return new SubcCallError("not_sent", cause.message, cause.code, cause);
    }
    endedCachedRoute(reason) {
        // This is only retained for scope-ending closes: the session is over, so a
        // later call under the same selector must not reopen it.
        const cause = new SubcError(`cached route closed by subc (${reason}); must not reopen`, "route_closed", undefined, reason);
        return this.terminalCallError(cause.message, cause);
    }
    async readLoop(sock, generation) {
        try {
            for (;;) {
                this.readerActive = false;
                const frame = await sock.readFrame(Number.POSITIVE_INFINITY, { afterHeaderMs: this.opts.bodyReadTimeoutMs ?? BODY_READ_TIMEOUT_MS }, () => {
                    this.readerActive = true;
                });
                try {
                    if (this.sock === sock && this.generation === generation)
                        this.dispatch(frame);
                }
                finally {
                    this.readerActive = false;
                }
            }
        }
        catch (error) {
            if (this.sock === sock && this.generation === generation) {
                this.fail(error instanceof Error ? error : new SubcError(String(error)));
            }
        }
    }
    dispatch(frame) {
        // Every dispatched frame proves the socket delivers inbound bytes; the
        // post-deadline liveness probe reads this count. Counted after readLoop's
        // generation gate, so a stale socket's late frames never vouch for the
        // live one.
        //
        // PLACEMENT IS LOAD-BEARING: every inbound frame passes this one point
        // before demux, which is the whole reason a single count works. A future
        // fast path or drain-and-dispatch refactor that routes frames around
        // dispatch() makes the count skippable, and it quietly stops meaning
        // "the link delivered bytes" -- the cheapest
        // correctness property here is also the easiest to lose in a refactor.
        this.inboundFrames += 1;
        if (frame.header.channel === 0 && frame.header.ty === FrameType.Push) {
            // Daemon-originated control push (route.closing / route.closed / future
            // ops). Never matches a pending (corr is daemon-chosen), never an error
            // path: unparseable bodies drop silently. Reasons are recorded even without
            // an observer, and an observer throw is
            // swallowed for the same reason as onProgress below -- a caller callback
            // must not fail the read loop.
            const observer = this.opts.onControlPush;
            {
                let parsed = null;
                try {
                    const body = this.parseJson(frame);
                    if (body && typeof body.op === "string")
                        parsed = { op: body.op, body };
                }
                catch {
                    // Unparseable control push: ignored by contract.
                }
                if (parsed) {
                    this.recordRouteEnd(parsed);
                    try {
                        observer?.(parsed);
                    }
                    catch {
                        // Observer's own throw, on its own stack; the stream must survive.
                    }
                }
            }
            return;
        }
        let handle = null;
        if (frame.header.channel !== 0) {
            handle = this.liveRoutes.get(frame.header.channel) ?? null;
            if (!handle || handle.epoch !== frame.header.epoch) {
                this.ingressEpochDropCount += 1;
                return;
            }
        }
        if (frame.header.ty === FrameType.Request && handle) {
            this.dispatchReverseRequest(frame, handle);
            return;
        }
        if (frame.header.ty === FrameType.Cancel && handle) {
            this.withdrawQuestion(frame, handle);
            return;
        }
        const key = pendingKey(handle, frame.header.corr);
        const pending = this.pending.get(key);
        if (frame.header.ty === FrameType.Response || frame.header.ty === FrameType.Error || frame.header.ty === FrameType.StreamEnd) {
            const record = this.slots.get(key);
            if (record) {
                this.slots.delete(key);
                record.slot.inFlight = false;
                const busy = frame.header.ty === FrameType.Error && pending?.slot === record.slot &&
                    isRouteBusyRetryable(frame.header.flags, this.errorFromFrame(frame).code, !!handle && this.gates.has(handle));
                if (!busy)
                    record.slot.release();
            }
        }
        if (pending) {
            if (pending.acceptFrame && !pending.acceptFrame(frame))
                return;
            switch (frame.header.ty) {
                case FrameType.Push:
                case FrameType.StreamData:
                    pending.answered = true;
                    // A THROW FROM CALLER CODE MUST NOT REACH THE READ LOOP.
                    //
                    // `onProgress` (and `onEvent`, which is the same slot) is supplied by
                    // the caller and runs INSIDE readLoop's frame dispatch. An escaping
                    // throw unwinds into readLoop's catch, which treats it as a socket
                    // failure: it calls fail(), rejecting EVERY in-flight request on this
                    // connection -- other routes included -- with the caller's own error as
                    // the reported cause, and stops reading. One consumer's bad event
                    // handler therefore drops the whole connection, and the surfaced error
                    // names the handler rather than the transport, so the failure reads as
                    // a subc fault.
                    //
                    // Swallowing is deliberate and is NOT hiding a fault from the caller:
                    // the throw happened in their own callback, on their own stack, where
                    // they are the party able to catch it. What the client owes them is
                    // that the stream and every sibling route keep working.
                    try {
                        pending.onProgress?.(frame.body);
                    }
                    catch {
                        // Swallow the caller's own handler error so one bad callback cannot
                        // abort the read loop or fail unrelated requests. See above.
                    }
                    return;
                case FrameType.Response:
                case FrameType.StreamEnd:
                    this.settle(key, pending, () => pending.resolve(frame));
                    return;
                case FrameType.Error:
                    this.settle(key, pending, () => pending.reject(this.errorFromFrame(frame), frame));
                    return;
                default:
                    return;
            }
        }
        const late = this.lateResponses.get(key);
        if (late && (frame.header.ty === FrameType.Response || frame.header.ty === FrameType.Error)) {
            this.lateResponses.delete(key);
            late(frame);
            return;
        }
        if (frame.header.ty === FrameType.Goodbye && handle) {
            // Carries `route_closed` like the other two route-close sites (closeRoute,
            // late route.open). It was the only one without a code, so a consumer
            // branching on `route_closed` to recognise a gone route saw this one as an
            // uncoded generic failure and fell through to whatever its default was.
            //
            // THE CODE MUST NOT MAKE THIS RETRYABLE. A GOODBYE arriving mid-request
            // means the request was already forwarded and the module may have run it,
            // so it stays kind=outcome_unknown -- the same class as a mid-flight socket
            // drop, and never the not_sent/unknown_channel class that call() retries.
            // The code says WHICH route ended, not that it is safe to send again.
            this.failHandle(handle, new SubcError("route closed by subc (GOODBYE)", "route_closed", undefined, this.routeEndReason(handle.channel)));
            this.handleCachedRouteClose(handle.channel, this.routeEndReason(handle.channel));
            if (this.liveRoutes.get(handle.channel) === handle)
                this.liveRoutes.delete(handle.channel);
            this.evictRouteHandle(handle);
            return;
        }
        if (frame.header.ty === FrameType.Response ||
            frame.header.ty === FrameType.Error ||
            frame.header.ty === FrameType.StreamEnd) {
            debug("dropped terminal frame with no waiter: type=%d channel=%d epoch=%d corr=%s port=%s", frame.header.ty, frame.header.channel, frame.header.epoch, frame.header.corr, this.sock.localPort() ?? "?");
        }
    }
    /**
     * Settle a pending exactly once. The object-identity guard (the map still
     * holds THIS pending under `key`) is the single-winner primitive: whichever of
     * dispatch, a timeout, fail(), failChannel(), a GOODBYE, or a deferred timeout
     * arbitration reaches it first wins, and every later caller no-ops. This is what
     * makes the deferred-timeout arbitration safe — it cannot double-settle, reject
     * an already-resolved promise, or delete a pending re-created for a later corr.
     * Returns true when this call was the settler.
     */
    settle(key, pending, run) {
        if (this.pending.get(key) !== pending)
            return false;
        this.pending.delete(key);
        if (pending.timer)
            clearTimeout(pending.timer);
        run();
        pending.onSettle?.();
        return true;
    }
    rejectPending(key, pending, err) {
        this.settle(key, pending, () => pending.reject(pending.classifyFailure?.(err) ?? err));
    }
    dispatchReverseRequest(frame, handle) {
        const method = reverseRequestMethod(frame.body);
        const methodFamily = method?.split("/", 1)[0];
        const handler = methodFamily ? reverseRequestHandler(handle, methodFamily) : undefined;
        const sock = this.sock;
        const generation = this.generation;
        // ONE CODE, TWO SITES, ON PURPOSE. `reverse_request_unhandled` is emitted
        // both here (no handler registered) and below (a handler that threw), with
        // different MESSAGES and the same CODE. That is a ruling, not an oversight:
        // the distinction between "nobody listening" and "the listener broke" is
        // ours to log, and every provider's decision is identical for both -- not
        // granted, retry later. A second code would be a second thing every
        // consumer's decoder must learn for a branch none of them takes. If one ever
        // needs it, the message carries it. (Settled with prefrontal, the lane's
        // first consumer, before anyone pinned on it.)
        //
        // What must NOT join them: a handler that RETURNS bytes declining the
        // request answers with an ordinary Response in the provider's own
        // vocabulary. Error means "the consumer did not answer", never "the consumer
        // said no" -- that separation is the reason this lane exists.
        const reply = async () => {
            if (!handler || !method) {
                await this.sendReverseError(frame, handle, "reverse_request_unhandled", methodFamily
                    ? `no reverse-request handler is registered for ${methodFamily}`
                    : "reverse request has no valid method", sock, generation);
                return;
            }
            const key = pendingKey(handle, frame.header.corr);
            const question = { handle, withdrawn: new AbortController() };
            this.questions.set(key, question);
            // False when the module took the question back or the route has ended.
            const stillOpen = () => this.questions.get(key) === question && this.questions.delete(key);
            let body;
            try {
                body = await handler(frame.body, { corr: frame.header.corr, method, signal: question.withdrawn.signal });
                if (!(body instanceof Uint8Array)) {
                    throw new TypeError("reverse-request handler must return a Uint8Array");
                }
            }
            catch (error) {
                if (!stillOpen())
                    return;
                await this.sendReverseError(frame, handle, "reverse_request_unhandled", error instanceof Error ? error.message : String(error), sock, generation);
                return;
            }
            if (!stillOpen())
                return;
            await this.sendReverseReply(frame, handle, FrameType.Response, body, sock, generation);
        };
        void reply().catch((error) => {
            if (this.sock === sock && this.generation === generation && !this.closeStarted) {
                debug("failed to answer reverse request: %s", causeMessage(error));
            }
        });
    }
    /** The module no longer waits for its question. Its Cancel never means a request of this client. */
    withdrawQuestion(cancel, handle) {
        const key = pendingKey(handle, cancel.header.corr);
        const question = this.questions.get(key);
        if (!question)
            return;
        this.questions.delete(key);
        question.withdrawn.abort();
        void this.sendReverseError(cancel, handle, "cancelled", "the question was withdrawn", this.sock, this.generation)
            .catch((error) => debug("failed to answer a withdrawn reverse request: %s", causeMessage(error)));
    }
    /** Tell the handlers that nobody waits for their answers: the route has ended, or all have. */
    dropQuestions(handle) {
        for (const [key, question] of this.questions) {
            if (handle && question.handle !== handle)
                continue;
            this.questions.delete(key);
            question.withdrawn.abort();
        }
    }
    async sendReverseError(request, handle, code, message, sock, generation) {
        await this.sendReverseReply(request, handle, FrameType.Error, this.encode({ code, message }), sock, generation);
    }
    async sendReverseReply(request, handle, type, body, sock, generation) {
        if (this.sock !== sock ||
            this.generation !== generation ||
            !this.isLiveHandle(handle) ||
            this.closeStarted ||
            this.closedErr) {
            return;
        }
        const frame = buildFrame(type, buildFlags(false, Priority.Interactive, false), handle.channel, handle.epoch, request.header.corr, body);
        await writeBorrowed(sock, encodeFrame(frame), Date.now() + DEFAULT_REQUEST_TIMEOUT_MS);
    }
    errorFromFrame(frame) {
        try {
            const parsed = JSON.parse(Buffer.from(frame.body).toString("utf8"));
            const error = new SubcError(parsed.message ?? "subc error", parsed.code, parsed.detail);
            errorFrameFlags.set(error, frame.header.flags);
            if (frame.header.channel !== 0 && isEstablishedRouteDead(frame.header.flags, error.code)) {
                establishedRouteDeaths.add(error);
            }
            return error;
        }
        catch {
            return new SubcError(Buffer.from(frame.body).toString("utf8") || "subc error");
        }
    }
    evictRouteHandle(handle) {
        for (const cached of this.routes.values()) {
            if (cached.handle && sameRouteHandle(cached.handle, handle))
                cached.handle = null;
        }
    }
    recordRouteEnd(push) {
        const reason = routeCloseReason(push);
        if (reason === undefined)
            return;
        if ("channels" in push.body) {
            if (Array.isArray(push.body.channels)) {
                for (const channel of push.body.channels) {
                    if (typeof channel !== "number" || !Number.isInteger(channel) || channel < 0 || channel > 65535)
                        continue;
                    const final = push.op === "route.closed";
                    if (final || !this.routeEndReasons.get(channel)?.final) {
                        this.routeEndReasons.set(channel, { reason, final });
                        if (final)
                            this.handleCachedRouteClose(channel, reason);
                    }
                }
            }
        }
        else if (typeof push.body.module_id === "string") {
            for (const [channel, module] of this.routeModules) {
                if (module === push.body.module_id) {
                    this.legacyChannelReasons.set(channel, reason);
                    if (push.op === "route.closed")
                        this.handleCachedRouteClose(channel, reason);
                }
            }
        }
    }
    handleCachedRouteClose(channel, reason) {
        for (const [key, cached] of this.routes) {
            if (cached.handle?.channel !== channel)
                continue;
            if (SCOPE_ROUTE_CLOSE_REASONS.has(reason)) {
                // The session authority represented by this selector has ended. Keeping
                // this tombstone prevents a later call from reviving that same scope.
                cached.endReason = reason;
            }
            else {
                // A later call is new work: let route.open, not the close disposition,
                // decide whether this target may serve it.
                this.routes.delete(key);
            }
        }
    }
    routeEndReason(channel) {
        const specific = this.routeEndReasons.get(channel);
        if (specific)
            return specific.reason;
        return this.legacyChannelReasons.get(channel) ?? "unknown";
    }
    failHandle(handle, error) {
        this.gates.get(handle)?.close(error);
        this.gates.delete(handle);
        for (const [key, record] of this.slots) {
            if (sameRouteHandle(record.handle, handle)) {
                record.slot.release();
                this.slots.delete(key);
            }
        }
        for (const [key, pending] of this.pending) {
            if (pending.handle && sameRouteHandle(pending.handle, handle))
                this.rejectPending(key, pending, error);
        }
        this.dropQuestions(handle);
    }
    fail(err) {
        const routeError = err instanceof SubcError && err.closeReason ? err
            : new SubcError(err.message, errorCode(err), undefined, this.closeStarted ? "closed_by_caller" : "connection_lost");
        if (!this.closedErr)
            this.closedErr = err;
        for (const gate of this.gates.values())
            gate.close(routeError);
        this.gates.clear();
        this.slots.clear();
        this.routeEndReasons.clear();
        this.legacyChannelReasons.clear();
        this.routeModules.clear();
        // Connection loss invalidates active routes. Keep scope tombstones, whose
        // session-ending decision must survive transport replacement, and entries that
        // a call is opening: that call goes on with its entry after the reconnect, and
        // if the cache had dropped it, the next call would open a second route and
        // closeManagedRoute would not find the first.
        for (const [key, cached] of this.routes) {
            // The next connection may use the same channel number for another route.
            if (cached.opening || cached.reconnectWaiters || cached.endReason !== undefined)
                cached.handle = null;
            else
                this.routes.delete(key);
        }
        for (const [key, pending] of this.pending) {
            this.rejectPending(key, pending, pending.handle ? routeError : err);
        }
        this.dropQuestions();
    }
    notSentCallError(message, cause) {
        return new SubcCallError("not_sent", `${message}${causeMessage(cause)}`, errorCode(cause), cause);
    }
    outcomeUnknownCallError(message, cause) {
        return new SubcCallError("outcome_unknown", `${message}${causeMessage(cause)}`, errorCode(cause), cause);
    }
    terminalCallError(message, cause) {
        if (cause instanceof SubcCallError)
            return cause;
        return new SubcCallError("terminal", `${message}${causeMessage(cause)}`, errorCode(cause), cause);
    }
    notSentRecoveryError(message, cause) {
        if (cause instanceof SubcCallError)
            return cause;
        if (isConsumerReconnectTransient(cause))
            return this.notSentCallError(message, cause);
        return this.terminalCallError(message, cause);
    }
    /** Number of nonzero-channel ingress frames dropped by endpoint epoch validation. */
    get droppedIngressFrames() {
        return this.ingressEpochDropCount;
    }
    installRoute(channel, epoch, reverseRequests = new ReverseRequestRegistry(), target) {
        const previous = this.liveRoutes.get(channel);
        if (previous && this.gates.has(previous))
            this.failHandle(previous, new SubcError("route replaced", "route_closed", undefined, "closed_by_caller"));
        const handle = createRouteHandle(channel, epoch, this.connectionToken, reverseRequests, target);
        this.routeEndReasons.delete(channel);
        this.legacyChannelReasons.delete(channel);
        this.routeModules.delete(channel);
        this.liveRoutes.set(channel, handle);
        return handle;
    }
    isLiveHandle(handle) {
        return belongsToConnection(handle, this.connectionToken) && this.liveRoutes.get(handle.channel) === handle;
    }
    assertLiveConnection(handle) {
        if (!belongsToConnection(handle, this.connectionToken))
            throw new StaleRouteHandleError(handle);
    }
    assertLiveHandle(handle) {
        if (!this.isLiveHandle(handle))
            throw new StaleRouteHandleError(handle);
    }
    allocateCorr() {
        const maximum = 0xffffffffffffffffn;
        if (this.nextCorr > maximum) {
            const error = new SubcError("channel-0 correlation id allocator exhausted", "corr_exhausted");
            this.fail(error);
            this.sock.close();
            this.scheduleReconnectAfterDrop(error);
            throw error;
        }
        const corr = this.nextCorr;
        this.nextCorr += 1n;
        return corr;
    }
    closeConnectionAfterCleanupFailure() {
        const error = new SubcError("late route cleanup could not be queued", "late_route_cleanup_failed");
        this.fail(error);
        this.sock.close();
        this.scheduleReconnectAfterDrop(error);
    }
    encode(value) {
        return Buffer.from(JSON.stringify(value), "utf8");
    }
    /** Decode a terminal response according to the representation on the wire. */
    decodeReply(frame) {
        return hasBinary(frame.header.flags) ? frame.body : this.parseJson(frame);
    }
    parseJson(frame) {
        const b = frame.body;
        return JSON.parse(Buffer.from(b.buffer, b.byteOffset, b.byteLength).toString("utf8"));
    }
}
export function isConsumerReconnectTransient(err) {
    if (err instanceof ClaimError)
        return isRetryableClaimCode(err.code);
    if (err instanceof SocketClosedError || err instanceof SocketTimeoutError)
        return true;
    if (err instanceof SocketWriteNotQueuedError || err instanceof SocketWriteQueuedError)
        return true;
    if (err instanceof SubcCallError)
        return err.kind === "not_sent" || err.kind === "outcome_unknown";
    // AuthError is transient DURING RECONNECT (this classifier's only call site):
    // the daemon rotates its key on every restart, and with a fixed port a client
    // racing the restart can read the pre-rotation file yet still connect — the
    // proof mismatch then means "stale key mid-rotation", not "impostor". Every
    // retry re-reads the connection file (openConnection), so the next attempt
    // picks up the rotated key; server-proves-first protects each attempt, so
    // retrying costs nothing security-wise. First-connect auth failures never
    // reach here — connect() throws them directly, where they stay permanent
    // (that IS the impostor/misconfig case).
    if (err instanceof AuthError)
        return true;
    if (err instanceof SubcError || err instanceof ConnectionFileError)
        return false;
    const code = errorCode(err);
    return code === "ECONNREFUSED" || code === "ECONNRESET" || code === "EPIPE" || code === "ETIMEDOUT" || code === "ENOENT";
}
/**
 * The closed set of route.open rejection codes that mean "the target is
 * momentarily unavailable but the request could succeed on retry" — the target
 * is booting, mid-reload, transiently absent, or the bind relay timed out. A
 * daemon-rejected route.open is provably pre-send (no data frame ever left the
 * client), so the managed path may retry them in-place within
 * ROUTE_OPEN_RETRY_DEADLINE_MS; use isRetryableRouteOpenRefusal when the body is
 * available to honor the daemon's recovery verdict. Permanent rejections (module_removed,
 * bad_consumer_identity, config_divergence, unknown_target, ...) are excluded — they are pre-send but
 * would never succeed, so retrying them would only storm the daemon. In
 * particular, capability_forbidden is an explicit non-retryable policy refusal,
 * and unknown_module is terminal: it now means only "no module of this id is
 * registered or supervised here" (a typo or an undeployed peer), because the
 * daemon reports a configured-but-late target with module_warming or
 * target_unavailable.
 * Kept byte-identical to subc-client-rs is_retryable_route_open_code for cross-client
 * classification parity.
 */
export function isRetryableRouteOpenCode(code) {
    // A capability deny is policy, never a transient target-availability failure.
    if (code === "capability_forbidden")
        return false;
    // Targets must explicitly opt into flow and agent-run scope behaviour.
    if (code === "target_flow_unsupported")
        return false;
    if (code === "operator_carrier_required")
        return false;
    if (code === "target_federated_unsupported")
        return false;
    if (code === "target_personal_unsupported" || code === "scope_personal_unsupported" || code === "scope_personal_changed")
        return false;
    if (code === "target_agent_run_unsupported")
        return false;
    if (code === "scope_bind_proof_required" || code === "scope_bind_proof_mismatch")
        return false;
    if (code === "scope_epoch_in_use")
        return false;
    if (code === "target_changed")
        return false;
    return (code === "module_reloading" ||
        code === "module_warming" ||
        code === "target_unavailable" ||
        code === "module_timeout" ||
        // A scoped open refused before the scope's owner re-synced, or because the
        // scope changed between admission and commit: nothing was sent, and a
        // re-open can succeed.
        code === "scope_not_synced" ||
        code === "scope_parent_pending" ||
        code === "scope_changed" ||
        code === "stale_authority_epoch" ||
        // A target module that can't yet resolve where the session's state lives
        // refuses the bind; nothing was sent, so a re-open can succeed.
        code === "session_address_unavailable" ||
        code === "operator_verification_unavailable" ||
        // A target module whose state for the route is temporarily in use (a read
        // or write still running on it) refuses the bind; nothing was sent on it.
        code === "bind_busy");
}
/** Whether this refusal can be retried in place, honoring the daemon's recovery verdict. */
export function isRetryableRouteOpenRefusal({ code, detail }) {
    return isRetryableRouteOpenCode(code) &&
        !(typeof detail === "object" && detail !== null && "expected_back" in detail && detail.expected_back === false);
}
/**
 * "Equal jitter": half the delay is kept and the other half is random, so
 * retries spread out while still backing off. `random` returns a value in [0, 1).
 */
function equalJitter(delayMs, random) {
    const half = delayMs / 2;
    return half + random() * half;
}
// The daemon's reasons for refusing a route.open because too many binds are
// already in flight: on the client's connection, or towards the target module
// (crates/subc-daemon/src/control/route_open.rs, route_open_capacity_refusal and
// route_open_target_capacity_refusal). Both are sent as target_unavailable.
const ROUTE_OPEN_ADMISSION_PRESSURE_REASONS = new Set(["open_admission_full", "target_binds_full"]);
// Matches the messages of those same admission-pressure refusals. The daemon
// currently logs the reason but leaves it out of the refusal's detail, so the
// message is the only way to recognise them.
const ROUTE_OPEN_ADMISSION_PRESSURE_MESSAGE = /route\.open binds in flight|route\.bind relays in flight/;
function refusalReason(refusal) {
    const detail = refusal.detail;
    if (typeof detail !== "object" || detail === null || !("reason" in detail))
        return undefined;
    const reason = detail.reason;
    return typeof reason === "string" ? reason : undefined;
}
/**
 * How much a route.open refusal says about why the target was unreachable,
 * highest first: the module was changing state (reloading or warming); a
 * delegation was not registered; the daemon was refusing for admission pressure
 * (too many binds in flight); anything else.
 */
function routeOpenRefusalRank(refusal) {
    if (refusal.code === "module_reloading" || refusal.code === "module_warming")
        return 3;
    const reason = refusalReason(refusal);
    if (refusal.code === "delegation_not_registered" || reason === "delegation_not_registered")
        return 2;
    if (refusal.code === "target_unavailable") {
        const admissionPressure = reason === undefined
            ? ROUTE_OPEN_ADMISSION_PRESSURE_MESSAGE.test(refusal.message)
            : ROUTE_OPEN_ADMISSION_PRESSURE_REASONS.has(reason);
        if (admissionPressure)
            return 1;
    }
    return 0;
}
function describeRouteOpenRefusal(refusal) {
    const reason = refusalReason(refusal);
    return `${refusal.code ?? "refused"}${reason === undefined ? "" : ` (reason ${reason})`}: ${refusal.message}`;
}
export const UNKNOWN_CHANNEL = "unknown_channel";
export const STALE_ROUTE_EPOCH = "stale_route_epoch";
/** Whether to evict this route, reopen it, and resend once. A consumer deriving
 * custody, provider, or suspect verdicts from route death owns its own code list.
 * Kept byte-identical to subc-protocol error_codes::is_established_route_dead.
 * The origin bit is recorded but not enforced until every daemon consumers can
 * meet sets it on these frames (landed and deployed); requiring it sooner would
 * stop a new SDK from evicting genuine stale routes on older daemons.
 */
export function isEstablishedRouteDead(_flags, code) {
    return code === UNKNOWN_CHANNEL || code === STALE_ROUTE_EPOCH;
}
/** A module cannot authorize replay; both route negotiation and origin are required. */
export function isRouteBusyRetryable(flags, code, routeOptedIn) {
    return routeOptedIn && (flags & DAEMON_ORIGIN_FLAG) !== 0 && code === "route_busy";
}
/** Whether an ERROR answering a managed call's request is the daemon's drain
 * refusal, `module_reloading`, which call() may resend once after reopening.
 *
 * On an established route the daemon answers `module_reloading` only when the
 * module is draining (restart, reload or disable) and the request could not
 * take a route credit, and it answers BEFORE forwarding, so the module never
 * received the request and a resend cannot run it twice (the guarantee is
 * documented on subc-protocol `error_codes::MODULE_RELOADING`).
 *
 * Kept apart from isEstablishedRouteDead on purpose: that predicate decides
 * route DEATH, it mirrors the shared subc-protocol predicate byte for byte,
 * and other consumers map it to their own verdicts. Adding a drain code there
 * would change those verdicts. Mirrors subc-client-rs
 * `is_data_plane_drain_refusal`.
 */
function isDataPlaneDrainRefusal(code) {
    return code === "module_reloading";
}
export async function connectionFileExists(path) {
    try {
        await fs.access(path);
        return true;
    }
    catch {
        return false;
    }
}
function normalizeConnectOptions(opts) {
    return {
        connectionFile: opts.connectionFile,
        transport: opts.transport ?? "tcp",
        handshakeTimeoutMs: opts.handshakeTimeoutMs,
        identity: opts.identity,
        targetKind: opts.targetKind ?? DEFAULT_MANAGED_TARGET_KIND,
        reconnectBackoff: opts.reconnectBackoff ?? DEFAULT_RECONNECT_BACKOFF,
        customReconnectBackoff: opts.reconnectBackoff !== undefined,
        reconnectSleep: opts.sleep,
        sleep: opts.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms))),
        now: opts.now ?? Date.now,
        random: opts.random ?? Math.random,
        routeOpenRetryDeadlineMs: opts.routeOpenRetryDeadlineMs ?? ROUTE_OPEN_RETRY_DEADLINE_MS,
        timeoutArbitrationGraceMs: opts.timeoutArbitrationGraceMs ?? TIMEOUT_ARBITRATION_GRACE_MS,
        sleepGraceMs: validatedSleepGraceMs(opts.sleepGraceMs ?? DEFAULT_SLEEP_GRACE_MS),
        bodyReadTimeoutMs: opts.bodyReadTimeoutMs,
        livenessProbeWindowMs: opts.livenessProbeWindowMs ?? LIVENESS_PROBE_WINDOW_MS,
        onControlPush: opts.onControlPush,
    };
}
function validatedSleepGraceMs(ms) {
    if (!Number.isFinite(ms) || ms < 0 || ms > 2_147_483_647) {
        throw new RangeError("sleepGraceMs must be finite and in 0..2147483647 milliseconds");
    }
    return ms;
}
/** Validate the exact capability-grammar identifier before catalog I/O. */
export function isValidCapabilityIdentifier(identifier) {
    if (/\s/u.test(identifier))
        return false;
    const separator = identifier.indexOf("/v");
    if (separator <= 0 || identifier.indexOf("/v", separator + 1) !== -1)
        return false;
    const name = identifier.slice(0, separator);
    const version = identifier.slice(separator + 2);
    if (new TextEncoder().encode(name).byteLength > 64 || version.length === 0)
        return false;
    if (!/^[a-z][a-z0-9-]*[a-z0-9]$/u.test(name) && !/^[a-z]$/u.test(name))
        return false;
    if (name.includes("--"))
        return false;
    if (!/^\d+$/u.test(version) || (version.length > 1 && version.startsWith("0")))
        return false;
    const numericVersion = Number(version);
    return Number.isSafeInteger(numericVersion) && numericVersion >= 1 && numericVersion <= 0xffff_ffff;
}
function registryIdOf(registry) {
    let id = registryIds.get(registry);
    if (id === undefined) {
        id = nextRegistryId++;
        registryIds.set(registry, id);
    }
    return id;
}
function routeCacheKey(target, identity, consumerIdentity, consumerCapabilities, scope) {
    const consumerPart = consumerIdentity
        ? `${consumerIdentity.module_id}\0${consumerIdentity.launch_nonce}`
        : "";
    const capabilitiesPart = [...consumerCapabilities].sort().join("\0");
    // A JSON tuple keeps opaque refs (including embedded separators) distinct.
    const scopePart = scope
        ? JSON.stringify([scope.owner.kind, scope.owner.kind === "reserved" ? scope.owner.module_id : null, scope.ref, scope.scopeEpoch,
            scope.bindProof === undefined ? null : createHash("sha256").update(scope.bindProof).digest("hex")])
        : "";
    return `${target.kind}\0${target.module_id}\0${identity.project_root ?? ""}\0${identity.harness}\0${identity.session}\0${consumerPart}\0${capabilitiesPart}\0${scopePart}`;
}
/** Validate before any route-open I/O, and snapshot caller-owned mutable values for reopens. */
function validatedRouteScope(scope) {
    if (scope === undefined)
        return undefined;
    if (!scope || typeof scope.owner !== "object" || !scope.owner ||
        !["reserved", "direct", "unverified"].includes(scope.owner.kind) ||
        (scope.owner.kind === "reserved" && (typeof scope.owner.module_id !== "string" || scope.owner.module_id.length === 0))) {
        throw new SubcError("scope.owner must be a Principal with a non-empty reserved module_id", "invalid_scope");
    }
    if (typeof scope.ref !== "string" || scope.ref.length === 0) {
        throw new SubcError("scope.ref must be a non-empty string", "invalid_scope");
    }
    if (scope.scopeEpoch === undefined) {
        throw new SubcError("scope.scopeEpoch is required", "scope_epoch_required");
    }
    if (!Number.isSafeInteger(scope.scopeEpoch) || scope.scopeEpoch < 0) {
        throw new SubcError("scope.scopeEpoch must be a safe non-negative integer", "invalid_scope");
    }
    return { owner: { ...scope.owner }, ref: scope.ref, scopeEpoch: scope.scopeEpoch,
        ...(scope.bindProof !== undefined ? { bindProof: scope.bindProof } : {}),
    };
}
async function routeOpenConsumerIdentity(opts = {}) {
    boundIdentityOverride(opts.consumerIdentity);
    if (hasClaimBinding())
        return undefined;
    if (opts.consumerIdentity !== undefined)
        return opts.consumerIdentity ?? undefined;
    const moduleId = process.env[SUBC_MODULE_ID_ENV];
    // The nonce comes from the one process-wide accessor, never straight from the
    // environment: the module's HELLO may already have read and closed the
    // descriptor, and a second reader would find some other file at its number.
    // A refused descriptor means this process has no identity to present, so the
    // route opens without one, as the Rust consumer does.
    const launchNonce = (await launchNonceOrUndefinedAsync())?.value;
    if (!moduleId || !launchNonce)
        return undefined;
    return { module_id: moduleId, launch_nonce: launchNonce };
}
function errorCode(err) {
    if (typeof err === "object" && err !== null && "code" in err) {
        const code = err.code;
        if (typeof code === "string")
            return code;
    }
    return undefined;
}
function causeMessage(cause) {
    if (cause === undefined)
        return "";
    return `: ${cause instanceof Error ? cause.message : String(cause)}`;
}
function pendingKey(handle, corr) {
    return handle ? `${handle.channel}:${handle.epoch}:${corr}` : `0:0:${corr}`;
}
function reverseRequestMethod(body) {
    try {
        const parsed = JSON.parse(Buffer.from(body).toString("utf8"));
        return typeof parsed.method === "string" && parsed.method.length > 0 ? parsed.method : undefined;
    }
    catch {
        return undefined;
    }
}
//# sourceMappingURL=client.js.map