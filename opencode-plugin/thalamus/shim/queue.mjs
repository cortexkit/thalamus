import { createQueue as createNeutralQueue } from "./neutral/queue.mjs";
import { frozenDigest } from "./digest.mjs";
export * from "./neutral/queue.mjs";

export function createQueue(options) {
  return createNeutralQueue({ ...options, messageID: (message) => message.info.id, modelDigest: frozenDigest });
}
