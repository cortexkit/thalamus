// The plugins that this one takes the place of. Beside one that works there would be two
// programs that rewrite a chat's history, so then this one leaves everything alone.
import type { Context } from "../host.ts";
import type { Rpc } from "@opencode/plugin/rpc";
import { settingsTexts } from "./store.ts";
import type { Store } from "./store.ts";

// By the id that each gives itself, which is all that OpenCode knows of one that is named by path.
const PACKAGES: Readonly<Record<string, string>> = Object.freeze({
  "aft-opencode": "@cortexkit/aft-opencode", "opencode-magic-context": "@cortexkit/opencode-magic-context",
});
// An old plugin that leaves its work to this one says so here for as long as it is loaded:
// "<package>\n<folder>". OpenCode loads the plugins of every folder in one process, and a
// project can name an older version that still works.
const ASIDE = Symbol.for("cortexkit.steps-aside/v1");

// What the part that sees the chats has to say to the person. OpenCode shows a server plugin's
// words nowhere, so the window asks for them.
export const WORDS = {
  id: "cortexkit.thalamus-own",
  methods: { words: { input: { type: "object" }, output: { type: "object" } } },
  events: {},
} as const satisfies Rpc.PortableDefinition;
// `off` says why CortexKit does nothing in this folder. Each of `hints` is news to the person once.
export type Words = { off?: string; hints: string[] };

// The old plugin that works in this folder, and the settings file that names it, if one does.
export type Beside = { plugin: string; file?: string };

export const standsAside = ({ plugin, file }: Beside) => `An old CortexKit plugin (${plugin}) ${file === undefined ? "still runs" : `is still listed in ${file}`}, so the new one does nothing in this folder. Remove or update the old one, then restart OpenCode.`;

export async function besideOld(ctx: Pick<Context, "plugin">, folder: string, store: Store, env: NodeJS.ProcessEnv = process.env): Promise<Beside | undefined> {
  const { data } = await ctx.plugin.list();
  const working = data.flatMap(({ id, source, state }) => {
    const target = source.type === "package" ? source.target.replace(/(?<=.)@[^/]*$/, "") : undefined;
    const name = PACKAGES[id ?? ""] ?? Object.values(PACKAGES).find((known) => known === target);
    return state.status === "active" && name !== undefined ? [name] : [];
  });
  const aside = (globalThis as Record<symbol, unknown>)[ASIDE];
  for (const name of new Set(working)) {
    // One note is no proof for two of them, the person's own and the project's.
    if (aside instanceof Set && aside.has(`${name}\n${folder}`) && working.indexOf(name) === working.lastIndexOf(name)) continue;
    const short = name.slice(name.indexOf("/") + 1);
    const named = (await settingsTexts(folder, store, env).catch(() => [])).find(({ text }) => text.includes(short));
    return { plugin: name, ...(named === undefined ? {} : { file: named.file }) };
  }
  return undefined;
}
