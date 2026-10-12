import { setupV2 } from "./bridge-v2.mjs";

// OpenCode 2 entry. OpenCode 2 resolves `server.mjs` before the directory's
// `index.mjs`, which stays the OpenCode 1 entry, and its loader accepts only a
// default `{id, setup}` object. `setup` resolves to nothing: a returned value
// would be called as a cleanup function when the plugin unloads.
export default {
  id: "thalamus",
  async setup(ctx) {
    await setupV2(ctx);
  },
};
