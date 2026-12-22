import { afterEach, beforeEach, expect, it } from "vitest";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { MfupSession } from "../../packages/client/src/index.js";
import { untilSnapshot } from "../support/client.js";
import { RunningServer, closeServers, tempDir } from "../support/server.js";

let base: string, url: string;
beforeEach(async () => {
  base = await tempDir("mfup3-");
  url = (
    await RunningServer.open({
      baseDir: base,
      authorize: () => ({}),
      sweepIntervalMs: 0,
      limits: { partBytes: 1024, batchBytes: 8192, maxParts: 16 },
    })
  ).url;
});
afterEach(async () => {
  await closeServers();
  await fs.rm(base, { recursive: true, force: true });
});

it("groups files, never exceeds six requests, resumes selected files", async () => {
  const files = Array.from(
    { length: 80 },
    (_, i) => new File(["data"], `f${i}`, { lastModified: 1 }),
  );
  const s = new MfupSession({
    serverUrl: url,
    targetDir: "test",
    batchDelayMs: 1,
  });
  await s.upload(files);
  expect(s.getSnapshot().maxActiveRequests).toBeLessThanOrEqual(6);
  expect(s.getSnapshot().batches).toBeLessThan(80);
  expect(s.getSnapshot().confirmedBytes).toBe(320);
  s.dispose();
  const resumed = new MfupSession({
    serverUrl: url,
    ticket: s.exportTicket(),
  });
  await resumed.upload(files);
  expect(resumed.getSnapshot().state).toBe("published");
  resumed.dispose();
});
it("sends independent ranges of a large file and preserves exact bytes", async () => {
  const bytes = new Uint8Array(16001).map((_, i) => i % 251);
  const s = new MfupSession({ serverUrl: url, targetDir: "test" });
  await s.upload([new File([bytes], "big", { lastModified: 1 })]);
  expect(
    new Uint8Array(await fs.readFile(path.join(base, "published/test/big"))),
  ).toEqual(bytes);
  s.dispose();
});
it("starts uploading before directory discovery ends", async () => {
  const s = new MfupSession({
    serverUrl: url,
    targetDir: "test",
    batchDelayMs: 0,
  });
  let uploadedBeforeEnd = false;
  async function* source() {
    yield {
      kind: "file" as const,
      path: "first",
      file: new File(["abc"], "first", { lastModified: 1 }),
    };
    await untilSnapshot(s, (snapshot) => snapshot.batches > 0);
    uploadedBeforeEnd = s.getSnapshot().batches > 0;
    yield { kind: "directory" as const, path: "empty" };
  }
  await s.upload(source());
  expect(uploadedBeforeEnd).toBe(true);
  expect(
    (await fs.stat(path.join(base, "published/test/empty"))).isDirectory(),
  ).toBe(true);
  s.dispose();
});
