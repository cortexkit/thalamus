/** One FIFO lane. A handoff reserves capacity before the next caller resumes. */
class Lane {
    limit;
    used = 0;
    waiters = [];
    failure;
    constructor(limit) {
        this.limit = limit;
    }
    acquire(timeoutMs, signal) {
        if (this.failure)
            return Promise.reject(this.failure);
        if (signal?.aborted)
            return Promise.reject(new Error("request cancelled before write"));
        if (timeoutMs !== undefined && timeoutMs <= 0)
            return Promise.reject(new Error("request deadline elapsed waiting for a slot"));
        if (this.used < this.limit && this.waiters.length === 0) {
            this.used++;
            return Promise.resolve(this.releaser());
        }
        return new Promise((resolve, reject) => {
            let timer;
            const clean = () => {
                if (timer !== undefined)
                    clearTimeout(timer);
                signal?.removeEventListener("abort", abort);
            };
            const waiter = {
                grant: () => { clean(); resolve(this.releaser()); },
                fail: (error) => { clean(); reject(error); },
            };
            const abort = () => {
                const index = this.waiters.indexOf(waiter);
                if (index < 0)
                    return;
                this.waiters.splice(index, 1);
                waiter.fail(new Error("request cancelled before write"));
            };
            this.waiters.push(waiter);
            signal?.addEventListener("abort", abort, { once: true });
            if (timeoutMs !== undefined)
                timer = setTimeout(() => {
                    const index = this.waiters.indexOf(waiter);
                    if (index < 0)
                        return;
                    this.waiters.splice(index, 1);
                    waiter.fail(new Error("request deadline elapsed waiting for a slot"));
                }, timeoutMs);
        });
    }
    close(error) {
        this.failure = error;
        for (const waiter of this.waiters.splice(0))
            waiter.fail(error);
    }
    releaser() {
        let released = false;
        return () => {
            if (released)
                return;
            released = true;
            const waiter = this.waiters.shift();
            if (waiter)
                waiter.grant();
            else
                this.used--;
        };
    }
}
/** Negotiated route windows. Watches wait on their own lane before the total. */
export class RequestGate {
    total;
    watches;
    slots = new Set();
    closed = new AbortController();
    get signal() { return this.closed.signal; }
    constructor(requestWindow, watchWindow) {
        this.total = new Lane(requestWindow);
        if (watchWindow !== undefined)
            this.watches = new Lane(watchWindow);
    }
    async acquire(watch, timeoutMs, signal) {
        const deadline = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
        const watchRelease = watch && this.watches ? await this.watches.acquire(timeoutMs, signal) : undefined;
        try {
            const totalRelease = await this.total.acquire(deadline === undefined ? undefined : deadline - Date.now(), signal);
            const slot = {
                inFlight: false,
                release: () => {
                    if (!this.slots.delete(slot))
                        return;
                    totalRelease();
                    watchRelease?.();
                },
            };
            this.slots.add(slot);
            return slot;
        }
        catch (error) {
            watchRelease?.();
            throw error;
        }
    }
    close(error) {
        this.total.close(error);
        this.watches?.close(error);
        this.closed.abort(error);
        for (const slot of this.slots)
            slot.release();
    }
}
//# sourceMappingURL=request-gate.js.map