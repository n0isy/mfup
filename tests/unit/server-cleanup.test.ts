import { afterEach, beforeEach, expect, it } from "vitest";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { Engine, type Options } from "../../packages/server/src/index.js";
import { ManualClock } from "../support/clock.js";
import {
  RunningServer,
  call,
  closeServers,
  send,
  tempDir,
  testOptions,
  ticket,
} from "../support/server.js";
import { FaultyFiles, ioError } from "../support/storage.js";

const DAY = 86_400_000;
const target = { targetDir: "test" };
let server: RunningServer,
  base: string,
  url: string,
  clock: ManualClock,
  files: FaultyFiles;
const options = (extra: Partial<Options> = {}): Options => ({
  baseDir: base,
  authorize: () => ({}),
  sweepIntervalMs: 0,
  limits: { partBytes: 1024, batchBytes: 8192, maxParts: 16 },
  onError: () => {},
  clock,
  ...extra,
});
beforeEach(async () => {
  base = await tempDir("mfup3-");
  clock = new ManualClock();
  files = new FaultyFiles();
  server = await RunningServer.open(options({ files }));
  url = server.url;
});
afterEach(async () => {
  await closeServers();
  await fs.rm(base, { recursive: true, force: true });
});

it("allows only one owner of a data directory", () => {
  expect(
    () =>
      new Engine({
        baseDir: base,
        authorize: () => ({}),
        sweepIntervalMs: 0,
      }),
  ).toThrow(/locked/);
});
it("keeps the range size consistent across restarts", async () => {
  await server.app.close();
  expect(
    () =>
      new Engine(
        testOptions({
          baseDir: base,
          authorize: () => ({}),
          sweepIntervalMs: 0,
          limits: { partBytes: 2048 },
        }),
      ),
  ).toThrow(/part_size_in_use/);
});
it("recovers a publication interrupted after its first rename", async () => {
  files.renameErrors.set(2, ioError("EIO", "injected move failure"));
  const t = await ticket(url, target);
  await send(url, t, [
    ["a", "aaa"],
    ["b", "bbb"],
  ]);
  await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 6 });
  await call(url, t, "/publish", {});
  await server.restart(options());
  expect((await server.engine.resume(t.id)).state).toBe("publishing");
  expect((await server.engine.publish(t.id)).published).toEqual(["a", "b"]);
  expect(await fs.readFile(path.join(base, "published/test/a"), "utf8")).toBe(
    "aaa",
  );
  expect(await fs.readFile(path.join(base, "published/test/b"), "utf8")).toBe(
    "bbb",
  );
});
it("runs committed hooks outside the lifecycle lock", async () => {
  await server.restart(
    options({
      onCommitted: async (event) => {
        await server.engine.publish(event.sessionId);
      },
    }),
  );
  const t = await ticket(url, target);
  await send(url, t, [["a", "aaa"]]);
  expect(
    (await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 3 })).status,
  ).toBe(200);
  expect((await call(url, t, "")).data.state).toBe("published");
});
it("resume refreshes expiry before an older candidate can be removed", async () => {
  const t = await ticket(url, target);
  await clock.advance(DAY + 1);
  await server.engine.resume(t.id);
  expect(await server.engine.sweep()).toBe(0);
  expect(server.engine.snapshot(t.id).epoch).toBe(2);
});
it("an active request is excluded from cleanup; cleanup wins after it ends", async () => {
  const t = await ticket(url, target);
  const batch = await server.engine.begin(t.id, 1, "pending", () => {});
  await clock.advance(DAY + 1);
  expect(await server.engine.sweep()).toBe(0);
  server.engine.end(batch);
  expect(await server.engine.sweep()).toBe(1);
  await expect(server.engine.resume(t.id)).rejects.toMatchObject({
    code: "not_found",
  });
});
it("two sweepers remove a session only once", async () => {
  await ticket(url, target);
  await clock.advance(DAY + 1);
  expect(
    (await Promise.all([server.engine.sweep(), server.engine.sweep()])).reduce(
      (a, b) => a + b,
      0,
    ),
  ).toBe(1);
});
