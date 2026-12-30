import type { Context } from "../host.ts";

export type Notice = {
  session_id: string;
  message_id: string;
  text: string;
  label?: string;
  source: string;
  start: boolean;
};

export async function notice(session: Pick<Context["session"], "get" | "synthetic">, input: Notice) {
  const sessionID = input.session_id as Parameters<typeof session.get>[0]["sessionID"];
  try {
    const chat = await session.get({ sessionID });
    if (!chat) return { state: "gone" };
    // Committing a staged revert would delete a synthetic message admitted after it.
    if (chat.revert) return { state: "later" };
    type Input = Parameters<typeof session.synthetic>[0];
    await session.synthetic({
      sessionID,
      id: input.message_id as Input["id"],
      text: input.text,
      ...(input.label === undefined ? {} : { description: input.label }),
      metadata: { cortexkit: { id: input.message_id, source: input.source } },
      delivery: "steer",
      resume: input.start,
    });
    return { state: "in" };
  } catch (error) {
    // A missing session can also disappear between the two calls. Other failures
    // don't prove whether admission reached the inbox, so retries use the same ID.
    if ((error as { _tag?: unknown } | null)?._tag === "SessionNotFoundError") return { state: "gone" };
    throw error;
  }
}
