// OpenCode's permission rules as a plugin can read them, for the questions whose answer
// OpenCode can't give by itself (questions.ts). The matching is OpenCode's own
// (`src/util/wildcard.ts` and `permission.ts` in its core), taken over from the plugin that
// Agent Foundational Toolkit had for OpenCode.
import type { ReadRules } from "./wire.ts";

export type Rule = { readonly action: string; readonly resource: string; readonly effect: "allow" | "deny" | "ask" };
// The rules of the agent and those of the session. The session's come later, so they win.
export type RuleSets = { readonly agent: readonly Rule[]; readonly session: readonly Rule[] };

// `rows` as rules, or undefined when one of them isn't one: rules that can't be read in full
// must not pass for a set without that rule.
export function readRules(rows: unknown): Rule[] | undefined {
  if (!Array.isArray(rows)) return undefined;
  const rules: Rule[] = [];
  for (const row of rows) {
    const { action, resource, effect } = (row ?? {}) as Record<string, unknown>;
    if (typeof action !== "string" || typeof resource !== "string" || (effect !== "allow" && effect !== "deny" && effect !== "ask")) return undefined;
    rules.push({ action, resource, effect });
  }
  return rules;
}

export function matches(input: string, pattern: string, platform: NodeJS.Platform = process.platform): boolean {
  let escaped = pattern.replaceAll("\\", "/").replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
  // A pattern such as `git push *` also covers `git push` alone.
  if (escaped.endsWith(" .*")) escaped = `${escaped.slice(0, -3)}( .*)?`;
  return new RegExp(`^${escaped}$`, platform === "win32" ? "si" : "s").test(input.replaceAll("\\", "/"));
}

// Whether `pattern` matches every resource. Only `*` matches both: the empty string rules out a
// pattern with letters, and "x" one that ends in an optional ` *`.
function matchesAll(pattern: string): boolean {
  return matches("", pattern) && matches("x", pattern);
}

// The rule that decides about `resource`: the last one that matches.
export function ruleFor({ agent, session }: RuleSets, action: string, resource: string): Rule | undefined {
  return [...agent, ...session].findLast((rule) => matches(action, rule.action) && matches(resource, rule.resource));
}

// Whether any rule asks about or denies some shell command. OpenCode files these under
// `shell`; `bash` is the name from before version 2, which a configuration may still use.
export function restrictsShell({ agent, session }: RuleSets): boolean {
  return restricts(agent) || restricts(session);
}
function restricts(rules: readonly Rule[]): boolean {
  // The names under which a later rule allows every command, so an earlier one no longer counts.
  const allowed = new Set<string>();
  for (const { action, resource, effect } of [...rules].reverse()) {
    const shell = matches("shell", action);
    const bash = matches("bash", action);
    if (effect === "allow") {
      if (!matchesAll(resource)) continue;
      if (shell) allowed.add("shell");
      if (bash) allowed.add("bash");
    } else {
      const name = shell ? "shell" : bash ? "bash" : undefined;
      if (name !== undefined && !allowed.has(name)) return true;
    }
  }
  return false;
}

// The most that Agent Foundational Toolkit reads of the rules for reading.
const READ_RULES = 1_024;
const READ_RULES_BYTES = 256 * 1_024;

// What a tool that looks through many files is told about reading them, because it can't ask
// about each one: the rules of `sets` for reading, or undefined when they close no file. Rules
// that OpenCode doesn't show are `unknown`: the tool then searches everywhere, and its answer
// says so.
export function rulesForReading(sets: RuleSets | undefined): ReadRules | undefined {
  if (sets === undefined) return { version: 1, unknown: true };
  let rules: { resource: string; effect: Rule["effect"] }[] = [];
  for (const { action, resource, effect } of [...sets.agent, ...sets.session]) {
    if (!matches("read", action)) continue;
    if (effect === "ask" && matchesAll(resource)) {
      // "Ask about everything" is answered by the question about the search itself. Taken file by
      // file it would leave out every one, right after the person allowed the search. A file that
      // an earlier rule closes stays left out: nobody was asked about that one.
      const closed = rules.filter((rule) => rule.effect !== "allow" && !matchesAll(rule.resource));
      rules = [{ resource, effect: "allow" }, ...closed.map((rule) => ({ resource: rule.resource, effect }))];
    } else {
      rules.push({ resource, effect });
    }
  }
  if (rules.every(({ effect }) => effect === "allow")) return undefined;
  const all = { version: 1 as const, rules };
  return rules.length > READ_RULES || Buffer.byteLength(JSON.stringify(all)) > READ_RULES_BYTES ? { version: 1, unknown: true } : all;
}
