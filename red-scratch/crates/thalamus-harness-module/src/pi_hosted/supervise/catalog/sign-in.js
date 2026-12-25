import { writeFileSync } from "node:fs";

export default async function signIn(pi) {
  const observation = {
    extensions: process.argv.flatMap((arg, index) => arg === "-e" ? [process.argv[index + 1]] : []),
    hosted: process.env.CORTEXKIT_VAULT_HOST,
    relay_env_present: "THALAMUS_VAULT_RELAY" in process.env || "THALAMUS_VAULT_RELAY_TOKEN" in process.env,
    has_scoped_share: false,
  };
  const record = () => writeFileSync(process.env.CATALOG_TEST_OBSERVED, JSON.stringify(observation));
  record();
  const accessor = globalThis[Symbol.for("cortexkit.vault")];
  if (!accessor) return;
  const client = accessor("anthropic-auth");
  try {
    const { rows } = await client.listScoped();
    observation.has_scoped_share = rows.some(({ id }) => id === "oauth:anthropic") &&
      !rows.some(({ id }) => id === "chatgpt:openai");
    record();
    if (!observation.has_scoped_share) return;
  } finally {
    client.close();
  }

  pi.registerProvider("catalog-fixture", {
    baseUrl: "http://127.0.0.1:1",
    api: "openai-completions",
    apiKey: "fixture-not-a-secret",
    models: [{ id: process.env.CATALOG_TEST_MODEL, name: "Catalog fixture", reasoning: false,
      input: ["text"], cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 8192, maxTokens: 1024 }],
  });
  if (process.env.CATALOG_TEST_STALL) {
    // Never answers, however long the module waits. The timer keeps Pi running.
    pi.on("session_start", () => new Promise(() => setInterval(() => {}, 60_000)));
  }
}
