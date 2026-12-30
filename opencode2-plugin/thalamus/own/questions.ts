// The permission questions of CortexKit's tools in a person's own OpenCode.
//
// Agent Foundational Toolkit asks before it reads, changes or runs something, as OpenCode's own tools do. It
// can't see OpenCode's rules, so it sends every question with the arguments that OpenCode's
// `permission.assert` takes, and OpenCode answers it: from the person's rules, or by asking
// the person. The plugin words nothing and decides nothing, with two exceptions that OpenCode
// can't express (`about` and `rules_only` below), and there it does what the plugin did that
// Agent Foundational Toolkit had for OpenCode.
import type { Context } from "../host.ts";
import { readRules, restrictsShell, ruleFor, rulesForReading } from "./rules.ts";
import type { RuleSets } from "./rules.ts";
import type { Answered } from "./running.ts";
import type { OwnAnswer, OwnQuestion, ReadRules } from "./wire.ts";

type Host = {
  readonly app?: { readonly version?: string };
  readonly agent: Pick<Context["agent"], "get">;
  readonly session: Pick<Context["session"], "get">;
  readonly permission: Pick<Context["permission"], "assert" | "list" | "reply" | "hook">;
};
type Assert = Parameters<Host["permission"]["assert"]>[0];

// The tool call a question belongs to, as OpenCode names it.
export type QuestionedCall = { readonly sessionID: string; readonly messageID: string; readonly id: string; readonly agent?: string };
const RULES_MS = 1_000;
// What a question carries for `withdraw`. OpenCode lists a question with its call, and a call can
// have a second question while the first is still being taken back.
const QUESTION = "cortexkit_question";
const LOOK_MS = 100, LOOKS = 20;

export function createQuestions(host: Host) {
  // The calls whose question must reach the person although a rule allows it, by call and
  // resource, while OpenCode decides about them.
  const insisted = new Map<string, number>();
  // The questions that aren't settled yet, and whether their call still waits for them.
  const asked = new Map<string, { wanted: boolean }>();
  const key = (call: { messageID?: string; id?: string }, resource: string) => `${call.messageID}\u0000${call.id}\u0000${resource}`;

  async function insisting<T>(call: QuestionedCall, resource: string, work: () => Promise<T>): Promise<T> {
    const name = key(call, resource);
    insisted.set(name, (insisted.get(name) ?? 0) + 1);
    try {
      return await work();
    } finally {
      const left = insisted.get(name)! - 1;
      if (left > 0) insisted.set(name, left);
      else insisted.delete(name);
    }
  }

  // The rules OpenCode publishes for this chat and its agent, or undefined when they can't be
  // read. OpenCode then decides as if we hadn't looked.
  async function rules(call: QuestionedCall): Promise<RuleSets | undefined> {
    const read = async () => {
      const session = await host.session.get({ sessionID: call.sessionID } as Parameters<Host["session"]["get"]>[0]);
      const directory = session?.location?.directory;
      const agentID = call.agent ?? session?.agent;
      if (session?.id !== call.sessionID || !directory || !agentID) return undefined;
      const workspace = (session.location as { workspaceID?: string }).workspaceID;
      const found = await host.agent.get({ agentID, location: { directory, ...(workspace ? { workspace } : {}) } } as Parameters<Host["agent"]["get"]>[0]);
      const place = found?.location as { directory?: string; workspaceID?: string } | undefined;
      if (found?.data?.id !== agentID || place?.directory !== directory || place?.workspaceID !== workspace) return undefined;
      const agent = readRules(found.data.permissions);
      const own = readRules((session as { permissions?: unknown }).permissions ?? []);
      return agent && own ? { agent, session: own } : undefined;
    };
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([read(), new Promise<undefined>((resolve) => { timer = setTimeout(resolve, RULES_MS, undefined); })]);
    } catch {
      return undefined;
    } finally {
      clearTimeout(timer);
    }
  }

  async function ask(question: OwnQuestion, call: QuestionedCall): Promise<Answered> {
    const state = { wanted: true };
    asked.set(question.id, state);
    try {
      return await put(question, call, state);
    } finally {
      asked.delete(question.id);
    }
  }

  async function put(question: OwnQuestion, call: QuestionedCall, state: { readonly wanted: boolean }): Promise<Answered> {
    const action = question.permission === "bash" ? "shell" : question.permission;
    // OpenCode's rules spell a file with slashes on every system.
    const resources = action === "read" ? question.patterns.map((path) => path.replaceAll("\\", "/")) : [...question.patterns];
    const [first = ""] = resources;
    let save = [...question.always];
    let metadata = question.metadata ?? {};
    let insist = false;

    // The person allowed everything outside the project in Agent Foundational Toolkit' own settings. Then
    // only a rule of theirs for that place counts, and no rule means yes.
    if (question.rules_only === true) {
      const sets = await rules(call);
      if (sets !== undefined) {
        const effects = resources.map((resource) => ruleFor(sets, action, resource)?.effect ?? "allow");
        if (effects.includes("deny")) return { answer: { outcome: "denied_by_rule" } };
        if (!effects.includes("ask")) return { answer: { outcome: "allowed" } };
      }
    }

    // A command that Agent Foundational Toolkit can't read fully comes as `*`, and text for a terminal as
    // `bash_write …`. A general "allow" matches both, although the person may have a rule
    // against what is inside. So the question reaches the person as soon as any rule
    // restricts shell commands.
    if (question.about === "unreadable_command" || question.about === "terminal_text") {
      const text = question.about === "terminal_text";
      // From 2.4.4 on OpenCode holds such a command against an organization's policy, which
      // no plugin can read. Before that, an unreadable command is always asked about.
      const guarded = atLeast(host.app?.version, 4, 4);
      const sets = text || guarded ? await rules(call) : undefined;
      const free = sets !== undefined && !restrictsShell(sets);
      if (text && free && !guarded) return { answer: { outcome: "allowed" } };
      if (text) {
        const rule = sets && ruleFor(sets, action, first);
        // A rule that the person wrote for text in terminals is an answer; one for `*` isn't.
        // OpenCode doesn't tell a saved answer from a rule, so saving is only offered when the
        // rules themselves ask.
        insist = !free && (sets === undefined || (rule?.effect === "allow" && !rule.resource.startsWith("bash_write")));
        if (insist || free) save = [];
      } else {
        insist = !(free && guarded);
      }
      // OpenCode's own check of an opaque command looks for a `reason`, whatever it says.
      if (free && guarded) metadata = { ...metadata, reason: typeof metadata.reason === "string" ? metadata.reason : "" };
    }

    if (!state.wanted) return { answer: { outcome: "cancelled" } };
    const assert = () => host.permission.assert({
      sessionID: call.sessionID, ...(call.agent ? { agent: call.agent } : {}), action, resources, save,
      metadata: { ...metadata, [QUESTION]: question.id },
      source: { type: "tool", messageID: call.messageID, id: call.id },
    } as Assert);
    try {
      await (insist ? insisting(call, first, assert) : assert());
      return { answer: { outcome: "allowed" } };
    } catch (error) {
      return { answer: refusal(error), error };
    }
  }

  return {
    ask,
    // Which files the chat's agent may read, for a tool that looks through many.
    async reading(call: QuestionedCall): Promise<ReadRules | undefined> { return rulesForReading(await rules(call)); },
    // The hook that OpenCode asks before it acts on its rules.
    evaluate(event: { readonly action: string; readonly resources: readonly string[]; readonly source?: { messageID?: string; id?: string }; effect: string }) {
      if (event.effect !== "allow" || event.action !== "shell" || event.resources.length !== 1 || !event.source) return;
      if (insisted.has(key(event.source, event.resources[0]!))) event.effect = "ask";
    },
    // Takes a question off the person's screen when the tool no longer waits for it: Agent
    // Foundational Toolkit took it back, or the person stopped the call. OpenCode can't cancel a
    // question of a plugin, only settle it, and a "reject" settles the questions of all other calls of the
    // same reply too. So it's settled with a yes for this one time, which is saved nowhere and
    // which nobody is there to act on (`ask`'s answer is dropped). That holds for this question
    // alone: a yes to the call's next one would let the tool run.
    async withdraw(question: string, call: QuestionedCall) {
      const state = asked.get(question);
      if (state === undefined) return;
      state.wanted = false;
      // OpenCode may still be on its way to showing it.
      for (let look = 0; look < LOOKS && asked.get(question) === state; look++) {
        const open = await host.permission.list({ sessionID: call.sessionID });
        const found = open.find(({ metadata, source }) => source?.messageID === call.messageID && source.id === call.id && metadata?.[QUESTION] === question);
        if (found !== undefined) {
          await host.permission.reply({ sessionID: call.sessionID, requestID: found.id, decision: "once" });
          return;
        }
        await new Promise((resolve) => setTimeout(resolve, LOOK_MS));
      }
    },
  };
}

export type Questions = ReturnType<typeof createQuestions>;

// What OpenCode's error says. A rule's no and a no with the person's words come as a tool
// error around the original one; a plain no and a stop come as they are. Anything else means
// that the question couldn't be put, which is a no as well.
function refusal(error: unknown): Omit<OwnAnswer, "question"> {
  const tag = (value: unknown) => (value as { _tag?: unknown } | null | undefined)?._tag;
  const inner = tag(error) === "Tool.Error" ? (error as { error?: unknown }).error : error;
  switch (tag(inner)) {
    case "Permission.BlockedError": return { outcome: "denied_by_rule" };
    case "Permission.CorrectedError": {
      const message = (error as { message?: unknown }).message;
      return typeof message === "string" && message !== "" ? { outcome: "rejected", message } : { outcome: "rejected" };
    }
    case "Permission.DeclinedError": return { outcome: "rejected" };
    case "Permission.CancelledError": return { outcome: "cancelled" };
    default: return { outcome: "unavailable" };
  }
}

// Whether OpenCode 2 is at least 2.`minor`.`patch`. A version that can't be read, such as a
// preview, counts as older: the stricter way.
function atLeast(version: string | undefined, minor: number, patch: number): boolean {
  const parsed = /^2\.(\d+)\.(\d+)(?:\+[\w.-]+)?$/.exec(version ?? "");
  return parsed !== null && (Number(parsed[1]) > minor || (Number(parsed[1]) === minor && Number(parsed[2]) >= patch));
}
