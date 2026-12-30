import type { TestContext } from "node:test";

// Pi discovers configured providers from process.env as well as the test's own registry.
// Keep the fixture's model list independent of the logins on the machine running it.
const providerEnv = /^(AWS_|ANTHROPIC_|GOOGLE_|GCLOUD_)|_API_KEY$|^(COPILOT_GITHUB_TOKEN|HF_TOKEN)$/i;

export function withoutProviderCredentials(t: TestContext): void {
  const saved = Object.entries(process.env).filter(([name]) => providerEnv.test(name));
  t.after(() => {
    for (const [name, value] of saved) {
      if (value !== undefined) process.env[name] = value;
    }
  });
  for (const [name] of saved) delete process.env[name];
}
