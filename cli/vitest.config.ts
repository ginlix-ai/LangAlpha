import { defineConfig } from "vitest/config";

// Under npx the CLI calls itself `npx langalpha`, so `npx vitest` would
// change the command names the tests expect.
export default defineConfig({ test: { env: { npm_command: "" } } });
