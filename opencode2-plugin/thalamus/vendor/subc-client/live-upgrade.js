export const LIVE_UPGRADE_CAPABILITY = "live-upgrade/v1";
export const RESUME_REFUSED = "resume_refused";
export const LOCAL_ENDPOINT_CLIENTS_ONLY = "local_endpoint_clients_only";
export function resumeDeadline(reconnectByMs) {
    if (typeof reconnectByMs !== "number" || !Number.isSafeInteger(reconnectByMs) || reconnectByMs < 0) {
        throw new Error("invalid module.upgrading reconnect_by_ms");
    }
    return performance.now() + Math.max(0, reconnectByMs - Date.now());
}
export function raceAbort(work, signal) {
    return new Promise((resolve, reject) => {
        const abort = () => reject(signal.reason);
        work.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
        if (signal.aborted)
            abort();
        else
            signal.addEventListener("abort", abort, { once: true });
    });
}
/** The monotonic deadline bounds the whole handshake, not only socket reads. */
export async function untilResumeDeadline(deadline, stop, attempt) {
    const controller = new AbortController();
    const abort = () => controller.abort();
    let timer;
    const check = () => {
        const remaining = deadline - performance.now();
        if (remaining <= 0)
            abort();
        else
            timer = setTimeout(check, Math.min(remaining, 0x7fff_ffff));
    };
    stop.addEventListener("abort", abort, { once: true });
    if (stop.aborted)
        abort();
    check();
    try {
        controller.signal.throwIfAborted();
        return await raceAbort(attempt(controller.signal), controller.signal);
    }
    finally {
        clearTimeout(timer);
        stop.removeEventListener("abort", abort);
    }
}
//# sourceMappingURL=live-upgrade.js.map