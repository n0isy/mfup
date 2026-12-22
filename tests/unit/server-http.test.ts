import { afterEach, beforeEach, expect, it } from "vitest";
import { request as httpRequest } from "node:http";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { relativePath } from "../../packages/server/src/index.js";
import {
  RunningServer,
  call,
  closeServers,
  send,
  tempDir,
  ticket,
} from "../support/server.js";
import { FaultyFiles } from "../support/storage.js";

const target = { targetDir: "test" };
let server: RunningServer, base: string, url: string, files: FaultyFiles;
beforeEach(async () => {
  base = await tempDir("mfup3-");
  files = new FaultyFiles();
  server = await RunningServer.open({
    baseDir: base,
    authorize: () => ({}),
    sweepIntervalMs: 0,
    limits: { partBytes: 1024, batchBytes: 8192, maxParts: 16 },
    files,
  });
  url = server.url;
});
afterEach(async () => {
  await closeServers();
  await fs.rm(base, { recursive: true, force: true });
});

it("replaces unconfirmed bytes after a connection breaks inside a part", async () => {
  const t = await ticket(url, target);
  const written = files.written(server.engine.payload(t.id, "partial"));
  const manifest = JSON.stringify({
    files: [["partial", 2048, 1, 0, 1024]],
    dirs: [],
  });
  const req = httpRequest(`${url}/mfup/sessions/${t.id}/batches/broken`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${t.token}`,
      "X-MFUP-Epoch": "1",
      "Content-Type": "multipart/form-data; boundary=partial",
    },
  });
  req.on("error", () => {});
  req.write(
    `--partial\r\nContent-Disposition: form-data; name="manifest"\r\n\r\n${manifest}\r\n--partial\r\nContent-Disposition: form-data; name="0"; filename="partial"\r\nContent-Type: application/octet-stream\r\n\r\n` +
      "A".repeat(500),
  );
  await written;
  req.destroy();
  const resumed = await server.engine.resume(t.id);
  t.epoch = resumed.epoch;
  expect(server.engine.receipt(t.id, "broken")).toBeNull();
  expect(server.engine.resumePage(t.id).files[0].offsets).toEqual([]);
  expect(
    (await send(url, t, [["partial", "B".repeat(1024), 2048, 0]])).status,
  ).toBe(200);
  expect(
    (await send(url, t, [["partial", "C".repeat(1024), 2048, 1024]])).status,
  ).toBe(200);
  await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 2048 });
  expect((await call(url, t, "/publish", {})).status).toBe(200);
  expect(
    await fs.readFile(path.join(base, "published/test/partial"), "utf8"),
  ).toBe("B".repeat(1024) + "C".repeat(1024));
});
it("accepts exactly maxParts files including the manifest field", async () => {
  const t = await ticket(url, target);
  expect(
    (
      await send(
        url,
        t,
        Array.from({ length: 16 }, (_, i) => [`f${i}`, "x"]),
      )
    ).status,
  ).toBe(200);
});
it("rejects incompatible spelling of an implicit directory", async () => {
  const t = await ticket(url, target);
  expect(
    (
      await send(url, t, [
        ["Folder/a", "a"],
        ["folder/b", "b"],
      ])
    ).data.error,
  ).toBe("path_conflict");
});
it.each(["overwrite", "cancel"])(
  "handles a file at the parent directory using %s",
  async (choice) => {
    await fs.mkdir(path.join(base, "published/test"), { recursive: true });
    await fs.writeFile(path.join(base, "published/test/folder"), "old");
    const t = await ticket(url, target);
    expect((await send(url, t, [["folder/child", "new"]])).status).toBe(200);
    const q = (await call(url, t, "")).data.asks[0];
    expect(q.id).toBe("overwrite");
    await call(url, t, "/answers", { id: q.id, choice });
    if (choice === "cancel") {
      expect((await call(url, t, "")).data.state).toBe("cancelled");
      expect(
        await fs.readFile(path.join(base, "published/test/folder"), "utf8"),
      ).toBe("old");
      return;
    }
    await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 3 });
    const result = await call(url, t, "/publish", {});
    expect(result.status).toBe(200);
    expect(
      await fs.readFile(
        path.join(base, "published/test", "folder/child"),
        "utf8",
      ),
    ).toBe("new");
  },
);
it("serializes concurrent publication to the same target", async () => {
  const a = await ticket(url, target),
    b = await ticket(url, target);
  await send(url, a, [["same", "aaa"]]);
  await send(url, b, [["same", "bbb"]]);
  await call(url, a, "/commit", { files: 1, dirs: 0, bytes: 3 });
  await call(url, b, "/commit", { files: 1, dirs: 0, bytes: 3 });
  const results = await Promise.all([
    call(url, a, "/publish", {}),
    call(url, b, "/publish", {}),
  ]);
  expect(results.map((r) => r.status).sort()).toEqual([200, 409]);
});
it("rejects missing and malformed manifests without creating a receipt", async () => {
  const t = await ticket(url, target);
  const form = new FormData();
  form.append("0", new Blob(["a"]), "a");
  const response = await fetch(
    `${url}/mfup/sessions/${t.id}/batches/no-manifest`,
    {
      method: "POST",
      headers: { Authorization: `Bearer ${t.token}`, "X-MFUP-Epoch": "1" },
      body: form,
    },
  );
  expect(response.status).toBe(400);
  expect((await call(url, t, "/batches/no-manifest")).status).toBe(404);
});
it("stores multiple files in a request and publishes idempotently", async () => {
  const t = await ticket(url, target);
  const sent = await send(url, t, [
    ["a.txt", "abc"],
    ["folder/b.txt", "def"],
  ]);
  expect(sent.status).toBe(200);
  expect(sent.data.parts).toBe(2);
  expect(
    (await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 6 })).status,
  ).toBe(200);
  expect((await call(url, t, "/publish", {})).data.published).toEqual([
    "a.txt",
    "folder/b.txt",
  ]);
  expect((await call(url, t, "/publish", {})).status).toBe(200);
  expect(
    await fs.readFile(path.join(base, "published/test/folder/b.txt"), "utf8"),
  ).toBe("def");
});
it("returns a receipt for a lost response without receiving data again", async () => {
  const t = await ticket(url, target),
    sent = await send(url, t, [["a", "abc"]]);
  expect((await call(url, t, "/batches/" + sent.id)).data).toEqual(sent.data);
  const duplicate = await send(url, t, [["a", "xyz"]], sent.id);
  expect(duplicate.status).toBe(200);
  expect(await fs.readFile(server.engine.payload(t.id, "a"), "utf8")).toBe(
    "abc",
  );
});
it("rejects a different manifest using the same batch id", async () => {
  const t = await ticket(url, target),
    sent = await send(url, t, [["a", "abc"]]);
  expect((await send(url, t, [["b", "abc"]], sent.id)).status).toBe(409);
});
it("rejects bytes not declared by the manifest and does not acknowledge them", async () => {
  const t = await ticket(url, target),
    form = new FormData();
  form.append(
    "manifest",
    JSON.stringify({ files: [["a", 3, 1, 0, 3]], dirs: [] }),
  );
  form.append("0", new Blob(["longer"]), "a");
  const response = await fetch(`${url}/mfup/sessions/${t.id}/batches/x`, {
    method: "POST",
    headers: { Authorization: `Bearer ${t.token}`, "X-MFUP-Epoch": "1" },
    body: form,
  });
  expect(response.status).toBe(400);
  expect((await call(url, t, "/files")).data.files[0].offsets).toEqual([]);
  expect((await send(url, t, [["a", "abc"]])).status).toBe(200);
});
it("does not permit commit before all ranges arrive", async () => {
  const t = await ticket(url, target);
  await send(url, t, [["a", "x".repeat(1024), 2048]]);
  expect(
    (await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 2048 })).data
      .error,
  ).toBe("incomplete");
});
it("rejects old epochs after resume and paginates confirmed offsets", async () => {
  const t = await ticket(url, target);
  await send(url, t, [
    ["a", "abc"],
    ["b", "def"],
  ]);
  const resumed = await call(url, t, "/resume", {});
  expect(resumed.data.epoch).toBe(2);
  expect((await send(url, t, [["c", "new"]])).data.error).toBe("stale_epoch");
  const page = (await call(url, t, "/files?limit=1")).data;
  expect(page.files[0].offsets).toEqual([0]);
  expect(page.next).toBe("a");
});
it("keeps questions separate from ongoing uploads", async () => {
  await fs.mkdir(path.join(base, "published/test"), { recursive: true });
  await fs.writeFile(path.join(base, "published/test/a"), "old");
  const t = await ticket(url, target);
  await send(url, t, [["a", "new"]]);
  const q = (await call(url, t, "")).data.asks[0];
  expect(q.answer).toBeNull();
  expect((await send(url, t, [["b", "other"]])).status).toBe(200);
  await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 8 });
  expect((await call(url, t, "/publish", {})).data.error).toBe(
    "answers_required",
  );
  await call(url, t, "/properties", { overwrite: true });
  await call(url, t, "/publish", {});
  expect(await fs.readFile(path.join(base, "published/test/a"), "utf8")).toBe(
    "new",
  );
  expect(await fs.readFile(path.join(base, "published/test/b"), "utf8")).toBe(
    "other",
  );
});
it("rejects another session token", async () => {
  const a = await ticket(url, target),
    b = await ticket(url, target);
  expect((await call(url, { ...a, token: b.token }, "")).status).toBe(403);
});
it("retains cancel state and accepts no more payload", async () => {
  const t = await ticket(url, target);
  await send(url, t, [["a", "abc"]]);
  await call(url, t, "/cancel", {});
  expect((await call(url, t, "")).data.state).toBe("cancelled");
  expect((await send(url, t, [["b", "x"]])).status).toBe(409);
});
it.each(["../a", "/a", "a\\b", "CON", "a/..", "x.", "a:b", "a\0b"])(
  "portable paths reject %j",
  (value) => expect(() => relativePath(value)).toThrow(),
);
