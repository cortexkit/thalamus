import { DEADLINE_MS } from "../transport.mjs";

// Keep real HTTP and body consumption, but expire a deadline only after the
// deliberately stalled request has reached the server, or the client has consumed
// the first chunk of a deliberately unfinished response body.
export function deadlineControl(t, partialPath) {
  const timers = new Map();
  const setTimeout = globalThis.setTimeout;
  const clearTimeout = globalThis.clearTimeout;
  const setMock = t.mock.method(globalThis, "setTimeout", (callback, delay, ...args) => {
    let timer;
    const fire = () => {
      timers.delete(timer);
      callback(...args);
    };
    timer = setTimeout(fire, delay);
    if (delay <= DEADLINE_MS) timers.set(timer, fire);
    return timer;
  });
  const clearMock = t.mock.method(globalThis, "clearTimeout", (timer) => {
    timers.delete(timer);
    return clearTimeout(timer);
  });
  let arrive;
  const ready = new Promise((resolve) => { arrive = resolve; });
  let fetchMock;
  if (partialPath) {
    const fetch = globalThis.fetch;
    fetchMock = t.mock.method(globalThis, "fetch", async (url, options) => {
      const response = await fetch(url, options);
      if (new URL(url).pathname !== partialPath) return response;
      const reader = response.body.getReader();
      const body = new ReadableStream({
        async pull(controller) {
          const chunk = await reader.read();
          if (chunk.done) controller.close();
          else {
            controller.enqueue(chunk.value);
            arrive();
          }
        },
        cancel(reason) { return reader.cancel(reason); },
      });
      return new Response(body, { status: response.status, headers: response.headers });
    });
  }
  return {
    ready,
    arrived() { if (!partialPath) arrive(); },
    expire() {
      if (!timers.size) throw new Error("the stalled request installed no deadline timer");
      for (const [timer, fire] of [...timers]) {
        clearTimeout(timer);
        fire();
      }
    },
    restore() {
      fetchMock?.mock.restore();
      setMock.mock.restore();
      clearMock.mock.restore();
    },
  };
}
