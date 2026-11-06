// Test-only Pi extension for test/live.py, loaded with `-e` before the bridge. It never runs in a
// module launch. When the newest user text carries a marker it makes the session manager's next
// getSessionId() call throw once, so the bridge's own code fails inside its fence (an unexpected
// exception, not a module reply), and the live test can show Pi still sent nothing:
// - SABOTAGE_CONTEXT arms it in `context`, before the bridge's context handler runs;
// - SABOTAGE_DISPATCH arms it in `before_provider_request`, before the bridge's dispatch fence.
import type { ExtensionAPI } from "../../host.ts";

// A message or content part as this fixture reads it: whatever Pi hands over, read
// field by field.
type Loose = { content?: unknown; type?: unknown; text?: unknown; role?: unknown } | null | undefined;
// The one session manager member this fixture replaces.
type Sabotaged = { getSessionId?: () => string };

function textOf(message: Loose) {
  const content = message?.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) return content.map((part: Loose) => (part?.type === "text" ? part.text : "")).join("");
  return "";
}

function newestUserText(messages: unknown) {
  const users = (Array.isArray(messages) ? messages : []).filter((message: Loose) => message?.role === "user");
  return users.length ? textOf(users.at(-1)) : "";
}

function armOnce(sessionManager: Sabotaged) {
  const own = Object.hasOwn(sessionManager, "getSessionId");
  const original = sessionManager.getSessionId;
  sessionManager.getSessionId = function sabotaged() {
    if (own) sessionManager.getSessionId = original;
    else delete sessionManager.getSessionId;
    throw new TypeError("SABOTAGED_SESSION_MANAGER");
  };
}

export default function sabotage(pi: ExtensionAPI) {
  pi.on("context", (event, ctx) => {
    if (newestUserText(event.messages).includes("SABOTAGE_CONTEXT")) armOnce(ctx.sessionManager as Sabotaged);
    return undefined;
  });
  pi.on("before_provider_request", (event, ctx) => {
    if (newestUserText((event.payload as { messages?: unknown } | undefined)?.messages).includes("SABOTAGE_DISPATCH")) {
      armOnce(ctx.sessionManager as Sabotaged);
    }
    return undefined;
  });
}
