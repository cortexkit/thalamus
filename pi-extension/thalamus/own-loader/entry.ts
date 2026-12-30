import { ownLoader } from "./choose.ts";

type PiExtension = (pi: unknown) => void | Promise<void>;

const startPi = ownLoader(import.meta.url, "pi", "Pi", (plugin): plugin is PiExtension => typeof plugin === "function");

export default (pi: unknown) => startPi((plugin) => plugin(pi));
