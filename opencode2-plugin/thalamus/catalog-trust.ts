// Whether the model list this program was started with may still be used for a request.
//
// Model Catalog keeps one small file that says whether its list is trusted. The module
// starts the program with the file's path and, when the program's model facts came from
// the list, the id of the trust period they were read in. A withdrawn list, or a list from
// another period, ends the request before anything is sent. Without a path there is no
// list to check, and nothing changes.
//
// The CortexKit sign-in plugins make the same check on the requests they send. This one
// covers every other provider. The rule is common-auth's `src/catalog-trust/index.ts`
// (0.74.0); the same file is in the Pi extension.
import { readFile } from "node:fs/promises";

export const TRUST_ENV = "CORTEXKIT_MODEL_FACTS_TRUST";
export const TRUST_ID_ENV = "CORTEXKIT_MODEL_FACTS_TRUST_ID";
const FORMAT = "cortexkit-catalog-trust/v1";
const STATES = ["verified", "first_release_pending", "withdrawn"];
const REUSE_MS = 1_000;
// Model Catalog may be replacing the file, so an unreadable one is read once more.
const RETRY_MS = 100;

type Trust = { state: string; id: string };
export type TrustRefusal = Error & { code: keyof typeof MESSAGES };

const MESSAGES = {
  catalog_withdrawn: "The model list this agent was started with is no longer trusted, so nothing was sent.",
  catalog_replaced: "The model list has changed since this agent was started, so nothing was sent.",
  catalog_unchecked: "The model list for this agent can't be checked, so nothing was sent.",
};

// OpenCode carries only an error's text on to its retry decision.
export const isTrustRefusal = (message: unknown) => typeof message === "string"
  && Object.values(MESSAGES).some((text) => message.includes(text));

function parse(text: string): Trust | undefined {
  const file = JSON.parse(text) as { format?: unknown; state?: unknown; id?: unknown } | null;
  return file?.format === FORMAT && STATES.includes(file.state as string) && typeof file.id === "string" && file.id
    ? { state: file.state as string, id: file.id } : undefined;
}

// Answers `undefined` when a request may go out, and the error that refuses it otherwise.
export type TrustCheck = () => Promise<TrustRefusal | undefined>;

// `undefined` when the program was given no list to check.
export function createTrustCheck({
  env = process.env, read = (path: string) => readFile(path, "utf8"), now = () => performance.now(),
  sleep = (ms: number): Promise<unknown> => new Promise((done) => setTimeout(done, ms)),
}: {
  env?: Readonly<Record<string, string | undefined>>; read?: (path: string) => Promise<string>;
  now?: () => number; sleep?: (ms: number) => Promise<unknown>;
} = {}): TrustCheck | undefined {
  const path = env[TRUST_ENV];
  const launch = env[TRUST_ID_ENV];
  if (!path?.trim()) return undefined;
  let last: { trust: Trust; at: number } | undefined;
  let reading: Promise<Trust | undefined> | undefined;
  // Only a readable verified file ends a withdrawal. A missing file doesn't.
  let withdrawn = false;

  const once = async () => {
    try {
      return parse(await read(path));
    } catch {
      return undefined;
    }
  };
  async function refresh() {
    let trust = await once();
    if (!trust && launch) {
      await sleep(RETRY_MS);
      trust = await once();
    }
    last = trust && { trust, at: now() };
    if (trust) withdrawn = trust.state === "withdrawn";
    return trust;
  }
  function refusal(trust: Trust | undefined): keyof typeof MESSAGES | undefined {
    if (trust ? trust.state === "withdrawn" : withdrawn) return "catalog_withdrawn";
    // Without an id the program runs on its own model tables, not on the list.
    if (!launch) return undefined;
    if (!trust) return "catalog_unchecked";
    return trust.state === "verified" && trust.id === launch ? undefined : "catalog_replaced";
  }
  return async () => {
    const trust = last && now() - last.at < REUSE_MS
      ? last.trust : await (reading ??= refresh().finally(() => { reading = undefined; }));
    const code = refusal(trust);
    return code && Object.assign(new Error(MESSAGES[code]), { code });
  };
}
