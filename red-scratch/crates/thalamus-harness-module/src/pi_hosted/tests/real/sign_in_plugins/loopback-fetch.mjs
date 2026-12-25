import { appendFileSync } from "node:fs";

// Let each plugin verify the official provider origin. Only the test transport
// sees a different destination, after the plugin built the request.
const fetchFromNetwork = globalThis.fetch;
const upstream = new URL(process.env.PI_TEST_UPSTREAM);
const trace = process.env.PI_TEST_FETCH_LOG;
appendFileSync(trace, "installed loopback transport\n");
globalThis.fetch = async (input, init) => {
  const url = new URL(input instanceof Request ? input.url : input);
  if (url.hostname !== "localhost" && url.hostname !== "127.0.0.1") {
    appendFileSync(trace, `${url.origin}${url.pathname}\n`);
  }
  if ((url.origin === "https://api.anthropic.com" && url.pathname === "/v1/messages") ||
      (url.origin === "https://api.deepseek.com" && url.pathname === "/v1/chat/completions") ||
      (url.origin === "https://generativelanguage.googleapis.com" && url.pathname.includes("/models/"))) {
    const target = new URL(url.pathname + url.search, upstream);
    const request = new Request(input, init);
    return fetchFromNetwork(target, {
      method: request.method, headers: request.headers, signal: request.signal,
      body: await request.arrayBuffer(), redirect: "error",
    });
  }
  if (url.origin === "https://chatgpt.com" && url.pathname === "/backend-api/wham/usage") {
    return fetchFromNetwork(new URL("/quota", upstream), init);
  }
  if (url.origin === upstream.origin || url.hostname === "127.0.0.1" || url.hostname === "localhost") {
    return fetchFromNetwork(input, init);
  }
  throw new Error(`The Pi sign-in test does not contact ${url.origin}`);
};
