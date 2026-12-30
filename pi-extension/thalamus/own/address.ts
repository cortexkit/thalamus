// Where a model's address leads. opencode2-plugin/thalamus/own and pi-extension/thalamus/own
// hold the same copy of this file, because each app loads its plugin's folder as it is.
import { isIP } from "node:net";

export type Address = "loopback" | "private" | "internet";

// A loopback address isn't a proof that the model runs on this computer: the program there can
// pass requests on.
export function addressOf(url: unknown): Address {
  if (typeof url !== "string" || !URL.canParse(url)) return "internet";
  const host = new URL(url).hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (host === "localhost" || host.endsWith(".localhost") || host === "::1" || /^127\./.test(host) && isIP(host) === 4) return "loopback";
  if (isIP(host) === 4 && /^(10\.|192\.168\.|169\.254\.|172\.(1[6-9]|2\d|3[01])\.|100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.)/.test(host)) return "private";
  if (isIP(host) === 6 && /^(f[cd]|fe[89ab])/.test(host)) return "private";
  return host.endsWith(".local") || host.endsWith(".internal") || (isIP(host) === 0 && !host.includes(".")) ? "private" : "internet";
}
