/** A refused presentation always closes its connection, even for these codes. */
export function isRetryableClaimCode(code) {
    return code === "claim_connection_limit" || code === "claim_rate_limited" || code === "claim_unredeemed_limit";
}
export class ClaimError extends Error {
    code;
    detail;
    cause;
    constructor(code, detail, cause) {
        super(`claim operation refused: ${code}${cause === undefined ? "" : `: ${causeText(cause)}`}`);
        this.code = code;
        this.detail = detail;
        this.cause = cause;
    }
}
// Read `message` by shape, not `instanceof Error`: older Bun raises module
// resolution failures as a ResolveMessage, which is not an Error subclass.
function causeText(cause) {
    const message = cause?.message;
    return typeof message === "string" ? message : String(cause);
}
function object(value) {
    if (!value || typeof value !== "object" || Array.isArray(value))
        throw new ClaimError("invalid_claim_wire");
    return value;
}
function token(value) {
    if (typeof value !== "string" || !/^[A-Za-z0-9_-]{22}$/.test(value))
        throw new ClaimError("invalid_claim_wire");
    return value;
}
export function readClaimMintRequest(value) {
    const body = object(value);
    if (body.op !== "claim.mint")
        throw new ClaimError("invalid_claim_wire");
    if (body.purpose === "prefix" && typeof body.module_id === "string")
        return { op: body.op, purpose: body.purpose, module_id: body.module_id };
    if ((body.purpose === "self" || body.purpose === "helper" || body.purpose === "relay") && body.module_id === undefined) {
        return { op: body.op, purpose: body.purpose };
    }
    throw new ClaimError("invalid_claim_wire");
}
export function readClaimMintReply(value) {
    const body = object(value);
    if (body.op !== "claim.mint" || typeof body.expires_at_ms !== "number" || !Number.isSafeInteger(body.expires_at_ms)
        || body.expires_at_ms < 0)
        throw new ClaimError("invalid_claim_wire");
    return { op: body.op, claim: token(body.claim), expires_at_ms: body.expires_at_ms };
}
export function readClaimPresentRequest(value) {
    const body = object(value);
    if (body.op !== "claim.present")
        throw new ClaimError("invalid_claim_wire");
    return { op: body.op, claim: token(body.claim) };
}
export function readClaimPresentReply(value) {
    if (object(value).op !== "claim.present")
        throw new ClaimError("invalid_claim_wire");
    return { op: "claim.present" };
}
/** Unknown refusal codes remain terminal and retain their structured detail. */
export function readClaimRefusal(value) {
    const body = object(value);
    if (typeof body.code !== "string")
        throw new ClaimError("invalid_claim_wire");
    return new ClaimError(body.code, body.detail);
}
/** One pool for one live registration binding. Tokens expire by local age,
 * never by the daemon's informational wall-clock expiry. No token is reused. */
export class ClaimBroker {
    request;
    sleep;
    now;
    beforeMint;
    pool = [];
    tail = Promise.resolve();
    live = true;
    constructor(request, sleep = (ms) => new Promise(r => setTimeout(r, ms)), now = () => performance.now(), beforeMint) {
        this.request = request;
        this.sleep = sleep;
        this.now = now;
        this.beforeMint = beforeMint;
    }
    close() { this.live = false; this.pool = []; }
    async mint(purpose) {
        this.beforeMint?.();
        const result = this.tail.then(async () => {
            this.beforeMint?.();
            if (!this.live)
                throw new ClaimError("registration_closed");
            if (purpose.purpose !== "self")
                return this.fresh(purpose);
            this.pool = this.pool.filter(c => this.now() - c.minted < 20_000);
            if (this.pool.length === 0) {
                // Four claims amortize bursts without approaching the daemon's cap of 64.
                for (let i = 0; i < 4; i++) {
                    try {
                        this.pool.push({ claim: await this.fresh(purpose), minted: this.now() });
                    }
                    catch (error) {
                        if (this.pool.length === 0)
                            throw error;
                        break;
                    }
                }
            }
            if (!this.live)
                throw new ClaimError("registration_closed");
            return this.pool.shift().claim;
        });
        this.tail = result.catch(() => { });
        return result;
    }
    async fresh(purpose) {
        for (let attempt = 0;; attempt++) {
            if (!this.live)
                throw new ClaimError("registration_closed");
            this.beforeMint?.();
            let reply;
            try {
                reply = await this.request({ op: "claim.mint", ...purpose });
            }
            catch (error) {
                const refusal = error;
                const failure = new ClaimError(refusal.code ?? "unknown", refusal.detail);
                if (refusal.code !== "claim_rate_limited")
                    throw failure;
                const ms = refusal.detail?.retry_after_ms;
                // Host timers wrap above the signed 32-bit range and would retry early.
                if (typeof ms !== "number" || !Number.isSafeInteger(ms) || ms < 0 || ms > 2_147_483_647) {
                    throw new ClaimError("invalid_claim_refusal");
                }
                await this.sleep(ms);
                if (attempt >= 3)
                    throw failure;
                continue;
            }
            const value = readClaimMintReply(reply);
            if (!this.live)
                throw new ClaimError("registration_closed");
            return value.claim;
        }
    }
}
//# sourceMappingURL=claim.js.map