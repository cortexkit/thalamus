function object(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value);
}
/** @internal Reject rounded authority identifiers before comparing or exposing them. */
export function attestationInteger(value, field) {
    if (value !== undefined && value !== null &&
        (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
        throw new TypeError(`malformed ${field}: expected an integer in 0..${Number.MAX_SAFE_INTEGER}`);
    }
}
/** @internal */
export function callerOrigin(value) {
    return value === "release" || value === "development" ? value : "other";
}
/** @internal Incomplete attestations never become partial authorization evidence. */
export function readCaller(value) {
    if (!object(value))
        return undefined;
    // Unsafe numeric identifiers are malformed even if another field is missing.
    for (const field of ["spawn", "authority_epoch"]) {
        if (typeof value[field] === "number")
            attestationInteger(value[field], field);
    }
    if (typeof value.incarnation !== "string" || typeof value.spawn !== "number" ||
        typeof value.authority_epoch !== "number" || typeof value.claim !== "string" ||
        typeof value.first_party !== "boolean" || typeof value.origin !== "string" ||
        typeof value.approved_declarations_digest !== "string" ||
        (value.declaration !== undefined && !object(value.declaration)) ||
        (value.declaration_digest !== undefined && typeof value.declaration_digest !== "string") ||
        ((value.declaration !== undefined) !== (value.declaration_digest !== undefined)))
        return undefined;
    const claim = ["own", "brokered", "relay", "legacy"].includes(value.claim)
        ? value.claim : "unknown";
    const first_party = claim === "own" && value.first_party;
    return {
        incarnation: value.incarnation, spawn: value.spawn, authority_epoch: value.authority_epoch,
        claim, first_party, origin: callerOrigin(value.origin),
        approved_declarations_digest: value.approved_declarations_digest,
        ...(first_party && value.declaration !== undefined ? {
            declaration: value.declaration,
            declaration_digest: value.declaration_digest,
        } : {}),
    };
}
/**
 * @internal The facts are read as one value, as in Rust: if one is malformed,
 * all are absent. The bind still reaches the handler, which decides without them.
 */
export function readBindPeerFacts(body) {
    const { observed_peer: peer, operator_app: app, peer_build: build, confined } = body;
    const absent = (value) => value === undefined || value === null;
    const isText = (value) => typeof value === "string";
    const isU32 = (value) => typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 0xffff_ffff;
    const facts = {};
    let wrong;
    if (!absent(peer)) {
        if (!object(peer) || !isText(peer.status) || !(absent(peer.uid) || isU32(peer.uid))
            || ![peer.sid, peer.exe, peer.signing_id].every((value) => absent(value) || isText(value)))
            wrong = "observed_peer";
        else {
            facts.observed_peer = { status: peer.status };
            if (isU32(peer.uid))
                facts.observed_peer.uid = peer.uid;
            for (const field of ["sid", "exe", "signing_id"]) {
                const value = peer[field];
                if (isText(value))
                    facts.observed_peer[field] = value;
            }
        }
    }
    if (!absent(app)) {
        if (!object(app) || !isText(app.app) || !isU32(app.pid))
            wrong = "operator_app";
        else
            facts.operator_app = { app: app.app, pid: app.pid };
    }
    if (!absent(build)) {
        if (!isText(build))
            wrong = "peer_build";
        else
            facts.peer_build = build;
    }
    if (!absent(confined)) {
        if (!isText(confined))
            wrong = "confined";
        else
            facts.confined = confined;
    }
    if (wrong === undefined)
        return facts;
    console.warn(`route.bind ${wrong} is malformed; treating peer facts as absent`);
    return {};
}
/** @internal */
export function readRouteOpenTarget(value) {
    if (!object(value))
        return undefined;
    if (value.kind === "spawn") {
        attestationInteger(value.spawn, "spawn");
        attestationInteger(value.authority_epoch, "authority_epoch");
    }
    if (typeof value.incarnation !== "string" || typeof value.kind !== "string" ||
        typeof value.first_party !== "boolean")
        return undefined;
    if (value.kind !== "spawn")
        return {
            incarnation: value.incarnation,
            kind: value.kind === "prefix" || value.kind === "unsupervised" ? value.kind : "unknown",
            first_party: false,
        };
    if (typeof value.spawn !== "number" || typeof value.authority_epoch !== "number" ||
        typeof value.approved_declarations_digest !== "string")
        return undefined;
    return {
        incarnation: value.incarnation, kind: "spawn", first_party: value.first_party,
        spawn: value.spawn, authority_epoch: value.authority_epoch,
        approved_declarations_digest: value.approved_declarations_digest,
        ...(typeof value.effective_declarations_digest === "string"
            ? { effective_declarations_digest: value.effective_declarations_digest }
            : {}),
    };
}
//# sourceMappingURL=attestation.js.map