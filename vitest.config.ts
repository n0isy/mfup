import { defineConfig } from "vitest/config";
// tests/unit is the fast tier; tests/load skips itself unless MFUP_LOAD=1.
export default defineConfig({
  test: {
    include: ["tests/unit/**/*.test.ts", "tests/load/**/*.test.ts"],
    testTimeout: 5000,
    hookTimeout: 5000,
  },
});
