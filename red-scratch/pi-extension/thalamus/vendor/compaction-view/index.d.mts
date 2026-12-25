// Types for the view library's loader (index.mjs), which stays JavaScript as the
// library's WebAssembly build ships it.

/** The loaded library: `call(functionName, input)` answers the operation's JSON reply. */
export type ViewLibrary = {
  /** An answer carries `ok`, `refused` or `error`, as the operation defines it. */
  call(functionName: string, input: unknown): unknown;
};

/** Load the module from `bytes`, or from `compaction_view.wasm` next to the loader. */
export function load(bytes?: Uint8Array): Promise<ViewLibrary>;
