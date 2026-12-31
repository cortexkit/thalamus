// Opens the app's route to the module, with the published client of the CortexKit service
// (@cortexkit/subc-client). opencode2-plugin/thalamus/own and pi-extension/thalamus/own hold
// the same copy of this file, because each app loads its plugin's folder as it is.
import { randomUUID } from "node:crypto";
import type { Dial } from "./link.ts";

// The parts of the client that are used here.
type Handle = { onRequest(family: string, handler: (body: Uint8Array, ctx: { method: string; signal: AbortSignal }) => Promise<Uint8Array>): void };
type Connection = {
  routeOpen(target: { kind: "management_surface"; module_id: string }, identity: { harness: string; session: string; project_root: string },
    options: { reverseRequests: Pick<Handle, "onRequest">; consumerIdentity: null }): Promise<Handle>;
  request(handle: Handle, body: unknown, options: { timeoutMs: number }): Promise<unknown>;
  // Events of the service's list of modules. Only their end counts here: the client says in no
  // other way that its connection is lost while nothing is asked.
  catalogWatch(onEvent: (event: unknown) => void): { closed: Promise<unknown>; ended: Promise<{ kind: string }> };
  close(): void;
};
export type Client = {
  SubcClient: { connect(options: { connectionFile: string; onControlPush?: (push: { op: string }) => void }): Promise<Connection> };
  ReverseRequestRegistry: new () => Pick<Handle, "onRequest">;
};

export type ServiceOptions = {
  client: () => Promise<Client>;
  // Where the service that runs now left its connection file. It can move between two starts.
  connectionFile: () => Promise<string>;
  harness: "opencode2" | "pi";
  folder: string;
};

const MODULE = "thalamus-harness";
// The family of the module's own requests, `personal_app/<what>`.
const FAMILY = "personal_app";

// Codes that say a request didn't reach the module. The first is the client's own: the route
// ended before the request was written.
const NEVER_ARRIVED = new Set(["stale_route_handle", "unknown_channel", "stale_route_epoch", "module_reloading"]);

type ClientError = { code?: unknown; closeReason?: unknown; isRouteDead?: () => boolean };
export function serviceDial({ client, connectionFile, harness, folder }: ServiceOptions): Dial {
  // One name for this process and folder. The module tells two windows apart by it.
  const session = `own-app-${randomUUID()}`;
  return async (asked) => {
    const { SubcClient, ReverseRequestRegistry } = await client();
    let live = true, end = () => {};
    const over = new Promise<void>((resolve) => { end = resolve; });
    const connection: Connection = await SubcClient.connect({
      connectionFile: await connectionFile(),
      // The connection has one route, so this is about ours.
      onControlPush: ({ op }) => { if (op === "route.closed") close(); },
    });
    function close() {
      if (!live) return;
      live = false;
      connection.close();
      end();
    }
    try {
      const questions = new ReverseRequestRegistry();
      questions.onRequest(FAMILY, async (body, { method, signal }) => {
        const { params } = JSON.parse(Buffer.from(body).toString("utf8")) as { params?: unknown };
        const answer = await asked(method.slice(FAMILY.length + 1), params, signal);
        return Buffer.from(JSON.stringify(answer ?? {}));
      });
      const handle = await connection.routeOpen({ kind: "management_surface", module_id: MODULE },
        { harness, session, project_root: folder }, { reverseRequests: questions, consumerIdentity: null });
      const watch = connection.catalogWatch(() => {});
      watch.closed.catch(() => {});
      void watch.ended.then(({ kind }) => { if (kind === "connection_lost") close(); });
      return {
        get live() { return live; },
        over,
        close,
        async request(method, params, ms) {
          try {
            const answer = await connection.request(handle, { method, params }, { timeoutMs: ms });
            if (typeof answer !== "object" || answer === null || !("result" in answer)) {
              throw Object.assign(new Error("CortexKit returned an unreadable app reply."), { code: "invalid_response" });
            }
            return answer.result;
          } catch (error) {
            const { code, closeReason, isRouteDead } = (error ?? {}) as ClientError;
            const arrived = !NEVER_ARRIVED.has(code as string);
            // An error without a code is the socket's own.
            if (!arrived || typeof code !== "string" || closeReason !== undefined || isRouteDead?.call(error)) close();
            throw arrived ? error : Object.assign(error as Error, { unsent: true });
          }
        },
      };
    } catch (error) {
      connection.close();
      throw error;
    }
  };
}
