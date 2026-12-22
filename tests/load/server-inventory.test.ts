import { afterEach, expect, it } from "vitest";
import fs from "node:fs/promises";
import { Engine } from "../../packages/server/src/index.js";
import { acceptEmptyFiles, tempDir, testOptions } from "../support/server.js";

let base: string | undefined, engine: Engine | undefined;
afterEach(async () => {
  await engine?.close();
  if (base) await fs.rm(base, { recursive: true, force: true });
  engine = base = undefined;
});

it("handles a large persisted inventory without materializing all nodes or published paths", async (context) => {
  context.skip(
    process.env.MFUP_LOAD !== "1",
    "Expensive load test: 100000 accepted files and their publication; run with MFUP_LOAD=1 npm run test:load",
  );
  base = await tempDir("mfup3-inventory-");
  engine = new Engine(
    testOptions({
      baseDir: base,
      authorize: () => ({}),
      sweepIntervalMs: 0,
      limits: { maxParts: 32 },
    }),
  );
  const t = await acceptEmptyFiles(engine, 100000);
  const state = await engine.publish(t.id);
  expect(state.files).toBe(100000);
  expect(state.publishedCount).toBe(100000);
  expect(state.published).toHaveLength(256);
  expect(state.publishedNext).toBe("f000255");
  expect(engine.publishedPage(t.id, "f099990").files).toHaveLength(9);
}, 300000);
