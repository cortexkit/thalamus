import { ownLoader } from "./choose.ts";

type OpenCodeWindow = { setup(context: unknown): unknown };

const startWindow = ownLoader(import.meta.url, "opencode2", "OpenCode window", (plugin): plugin is OpenCodeWindow =>
  typeof (plugin as Partial<OpenCodeWindow> | undefined)?.setup === "function", true);

export default {
  id: "cortexkit.thalamus-own-window",
  setup: (context: unknown) => startWindow((plugin) => plugin.setup(context)),
};
