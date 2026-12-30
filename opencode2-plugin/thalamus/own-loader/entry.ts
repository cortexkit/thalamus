import { ownLoader } from "./choose.ts";

type OpenCodePlugin = { setup(context: unknown): unknown };

const startOpenCode = ownLoader(import.meta.url, "opencode2", "OpenCode", (plugin): plugin is OpenCodePlugin =>
  typeof (plugin as Partial<OpenCodePlugin> | undefined)?.setup === "function");

export default {
  id: "cortexkit.thalamus-own",
  setup: (context: unknown) => startOpenCode((plugin) => plugin.setup(context)),
};
