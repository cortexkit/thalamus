// How long a person's request waits for the module. opencode2-plugin/thalamus/own and
// pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
import { refusedHere } from "./link.ts";
import { cutShort, neverSent } from "./wire.ts";

// `first` is for a chat's first request in this process, when the module may have to read a
// long chat, `step` for the others, and `marker` for the summary of a compaction. Once the
// module let a request wait in vain, the next ones wait only `silent`, until it answers
// again: a person shouldn't pay the full wait at every step of a turn.
export type Waits = { step: number; first: number; silent: number; marker: number };
const PAUSE_MS = 500;
const WAITS: Waits = { step: 10_000, first: 20_000, silent: 1_000, marker: 20_000 };

export function createPatience(waits: Partial<Waits> = {}, now: () => number = () => performance.now()) {
  const limits = { ...WAITS, ...waits };
  let silent = false;
  return {
    // Runs `send` with the time it may take, and throws what it throws.
    async ask<Answer>(kind: Exclude<keyof Waits, "silent">, send: (ms: number) => Promise<Answer>): Promise<Answer> {
      const ms = silent ? limits.silent : limits[kind];
      const began = now();
      try {
        const answer = await send(ms);
        silent = false;
        return answer;
      } catch (error) {
        // A service that isn't running refuses at once, and costs the next request nothing.
        // Half the time is enough to tell the two apart: a timer can fire a little early, so
        // comparing with all of it would take some requests that ran out of time for refused.
        silent = now() - began >= ms / 2;
        throw error;
      }
    },
    // The summary of a compaction, which `send` only reads. It waits out a restart of the
    // service as well, because without it a model writes one, and that one stays in the chat.
    async summary<Answer>(send: (ms: number) => Promise<Answer>): Promise<Answer> {
      const until = now() + limits.marker;
      for (;;) {
        try {
          return await this.ask("marker", send);
        } catch (error) {
          const away = (neverSent(error) && !refusedHere(error)) || cutShort(error);
          if (!away || now() + PAUSE_MS >= until) throw error;
          await new Promise((resolve) => setTimeout(resolve, PAUSE_MS));
        }
      }
    },
  };
}
