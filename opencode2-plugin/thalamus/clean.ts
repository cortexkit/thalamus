// The view library's `clean_reply_for_plan`, which removes from a reply the numbers the model
// wrote into it itself. The library is loaded once for the process.
import type { Clean } from "./render.ts";
import { load } from "./vendor/compaction-view/index.mjs";

let library: ReturnType<typeof load> | undefined;
export async function libraryClean(): Promise<Clean> {
  library ??= load();
  const loaded = await library;
  // The library's rule goes by plan version: 6 is the first that keeps a reply's own section signs.
  return (text, keepsSigns) => {
    const answer = loaded.call("clean_reply_for_plan", { plan_version: keepsSigns ? 6 : 5, text }) as { ok?: { text: string } } | undefined;
    if (!answer?.ok) throw Object.assign(new Error("thalamus_clean_failed"), { code: "thalamus_clean_failed" });
    return answer.ok.text;
  };
}
