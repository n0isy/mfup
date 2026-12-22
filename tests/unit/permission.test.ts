import { beforeEach, afterEach, expect, it } from "vitest";
import { request as requestHTTP } from "node:http";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { type Options } from "../../packages/server/src/index.js";
import { MfupSession } from "../../packages/client/src/index.js";
import { DEFAULT_RETRY_MAX_DELAY_MS } from "../../packages/client/src/retry.js";
import { ManualClock } from "../support/clock.js";
import {
  RunningServer,
  call,
  closeServers,
  send,
  snapshotMatching,
  tempDir,
  ticket,
} from "../support/server.js";
import { FaultyFiles, QuotaDatabase, ioError } from "../support/storage.js";

const target = { targetDir: "test" };
const approved = { ...target, overwrite: true };
let server: RunningServer,
  base: string,
  url: string,
  files: FaultyFiles,
  quota: QuotaDatabase;
const defaults = (extra: Partial<Options> = {}): Options => ({
  baseDir: base,
  authorize: () => ({}),
  sweepIntervalMs: 0,
  onError: () => {},
  maxMetaBytes: 65536,
  files,
  openDatabase: quota.open,
  ...extra,
});
beforeEach(async () => {
  base = await tempDir("mfup-permission-");
  files = new FaultyFiles();
  quota = new QuotaDatabase();
  server = await RunningServer.open(defaults());
  url = server.url;
});
afterEach(async () => {
  await closeServers();
  await fsp.rm(base, { recursive: true, force: true });
});
async function seed() {
  await fsp.mkdir(path.join(base, "published/test"), { recursive: true });
  for (const name of ["a", "later"])
    await fsp.writeFile(path.join(base, "published/test", name), "old");
}
it.each(["during", "after"])(
  "one approval covers the whole session: %s upload",
  async (phase) => {
    await seed();
    const t = await ticket(url, target);
    await send(url, t, [["a", "new"]]);
    expect((await call(url, t)).data).toMatchObject({
      overwrite: false,
      overwriteRequired: true,
      asks: [{ id: "overwrite" }],
    });
    if (phase === "during") {
      expect(
        (await call(url, t, "/properties", { overwrite: true })).status,
      ).toBe(200);
      expect(
        await fsp.readFile(path.join(base, "published/test/a"), "utf8"),
      ).toBe("old");
    }
    await send(url, t, [
      ["later", "new"],
      ["unique", "new"],
    ]);
    await call(url, t, "/commit", { files: 3, dirs: 0, bytes: 9 });
    if (phase === "after") {
      expect((await call(url, t, "/publish", {})).data.error).toBe(
        "answers_required",
      );
      expect(
        await fsp.readFile(path.join(base, "published/test/a"), "utf8"),
      ).toBe("old");
      await call(url, t, "/properties", { overwrite: true });
    }
    expect((await call(url, t)).data).toMatchObject({
      overwrite: true,
      overwriteRequired: false,
      asks: [],
    });
    expect(
      (await call(url, t, "/properties", { overwrite: true })).status,
    ).toBe(200);
    expect(
      (await call(url, t, "/properties", { overwrite: false })).status,
    ).toBe(409);
    const resumed = await call(url, t, "/resume", {});
    expect(resumed.data.overwrite).toBe(true);
    expect((await call(url, t, "/publish", {})).status).toBe(200);
    expect(
      await fsp.readFile(path.join(base, "published/test/later"), "utf8"),
    ).toBe("new");
  },
);
it.each(["during", "after"])(
  "cancel preserves every destination: %s upload",
  async (phase) => {
    await seed();
    const t = await ticket(url, target);
    await send(url, t, [
      ["a", "new"],
      ["unique", "new"],
    ]);
    if (phase === "after")
      await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 6 });
    expect((await call(url, t, "/cancel", {})).data).toMatchObject({
      state: "cancelled",
      asks: [],
      overwriteRequired: false,
    });
    expect((await call(url, t, "/cancel", {})).status).toBe(200);
    expect(
      (await call(url, t, "/properties", { overwrite: true })).status,
    ).toBe(409);
    expect((await call(url, t, "/publish", {})).status).toBe(409);
    expect(
      await fsp.readFile(path.join(base, "published/test/a"), "utf8"),
    ).toBe("old");
    expect(fs.existsSync(path.join(base, "published/test/unique"))).toBe(false);
    expect(fs.existsSync(server.engine.staging(t.id))).toBe(false);
  },
);
it.each([false, true])(
  "accepts approval during a long POST and suppresses later conflicts; mapping=%s",
  async (mapped) => {
    if (mapped)
      await server.restart(defaults({ mapFile: (request) => request.path }));
    await seed();
    const t = await ticket(url, target);
    const manifest = JSON.stringify({
      files: [["a", 4096, 1, 0, 4096]],
      dirs: [],
    });
    const request = requestHTTP(`${url}/mfup/sessions/${t.id}/batches/long`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${t.token}`,
        "X-MFUP-Epoch": "1",
        "Content-Type": "multipart/form-data; boundary=part",
      },
    });
    const response = new Promise<number>((resolve, reject) => {
      request.on("error", reject);
      request.on("response", (res) => {
        res.resume();
        res.on("end", () => resolve(res.statusCode!));
      });
    });
    request.write(
      `--part\r\nContent-Disposition: form-data; name="manifest"\r\n\r\n${manifest}\r\n--part\r\nContent-Disposition: form-data; name="0"; filename="a"\r\n\r\n` +
        "x".repeat(512),
    );
    await snapshotMatching(server.engine, t.id, (s) => s.overwriteRequired);
    await call(url, t, "/properties", { overwrite: true });
    request.end("x".repeat(3584) + "\r\n--part--\r\n");
    expect(await response).toBe(200);
    await send(url, t, [["later", "new"]]);
    expect(server.engine.snapshot(t.id).asks).toEqual([]);
    await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 4099 });
    expect((await call(url, t, "/publish", {})).status).toBe(200);
  },
);
it("pre-approved upload never asks and a late cancel reports published", async () => {
  await seed();
  const t = await ticket(url, approved);
  await send(url, t, [["a", "new"]]);
  expect((await call(url, t)).data.asks).toEqual([]);
  await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 3 });
  await call(url, t, "/publish", {});
  expect((await call(url, t, "/cancel", {})).data.state).toBe("published");
});
it("maps a real SQLite allocation failure to 507 and rolls back session creation", async () => {
  quota.freeze();
  const r = await fetch(url + "/mfup/sessions", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ protocol: "MFUP/3", meta: "m".repeat(32768) }),
  });
  expect(r.status).toBe(507);
  expect(await r.json()).toMatchObject({
    error: "storage_full",
    retryable: false,
    phase: "create",
  });
  expect(await fsp.readdir(path.join(base, "staging"))).toEqual([]);
  quota.release();
  expect((await ticket(url, target)).id).toBeTruthy();
});
it("keeps EIO distinct from malformed multipart and releases the request slot", async () => {
  const t = await ticket(url, target);
  files.writeError = ioError("EIO", "test disk failure");
  let failed: Awaited<ReturnType<typeof send>>;
  try {
    failed = await send(url, t, [["a", "abc"]]);
  } finally {
    files.writeError = undefined;
  }
  expect(failed).toMatchObject({
    status: 503,
    data: { error: "storage_unavailable", retryable: false, phase: "upload" },
  });
  expect((await call(url, t, "/batches/" + failed.id)).status).toBe(404);
  expect((await call(url, t)).data.error.code).toBe("storage_unavailable");
  t.epoch = (await call(url, t, "/resume", {})).data.epoch;
  expect((await send(url, t, [["a", "abc"]])).status).toBe(200);
});
it("does not announce cancellation when the server response is lost", async () => {
  const s = new MfupSession({
    serverUrl: url,
    fetch: async (input, init) => {
      if (String(input).endsWith("/cancel")) throw new TypeError("offline");
      return fetch(input, init);
    },
  });
  try {
    await s.connect();
    await expect(s.cancel()).rejects.toMatchObject({ code: "network_error" });
    expect(s.getSnapshot().state).toBe("failed");
    expect(server.engine.snapshot(s.exportTicket().id).state).toBe(
      "uploading",
    );
  } finally {
    s.dispose();
  }
});
it("keeps only the first storage error and does not automatically retry its body", async () => {
  const clock = new ManualClock();
  let posts = 0;
  const s = new MfupSession({
    serverUrl: url,
    batchDelayMs: 0,
    clock,
    fetch: async (input, init) => {
      if (String(input).includes("/batches/") && init?.method === "POST") {
        posts++;
        return new Response(
          JSON.stringify({
            error: "storage_full",
            message: "storage_full",
            retryable: false,
            phase: "upload",
          }),
          { status: 507, headers: { "Content-Type": "application/json" } },
        );
      }
      return fetch(input, init);
    },
  });
  try {
    await expect(s.upload([new File(["data"], "a")])).rejects.toMatchObject({
      code: "storage_full",
    });
    expect(posts).toBe(1);
    await clock.advance(DEFAULT_RETRY_MAX_DELAY_MS + 1);
    expect(posts).toBe(1);
    expect(s.getSnapshot().errorInfo?.code).toBe("storage_full");
  } finally {
    s.dispose();
  }
});
it("recovers a real SQLite full error after file moves without repeating upload", async () => {
  const t = await ticket(url, approved);
  const names: [string, string][] = Array.from({ length: 80 }, (_, i) => [
    `f${i}-` + "x".repeat(180),
    "v",
  ]);
  expect((await send(url, t, names)).status).toBe(200);
  await call(url, t, "/commit", { files: 80, dirs: 0, bytes: 80 });
  quota.connection!.exec(
    "CREATE TABLE allocation_probe(value BLOB); CREATE TRIGGER publication_allocation BEFORE UPDATE OF state ON sessions WHEN NEW.state='published' BEGIN INSERT INTO allocation_probe VALUES(zeroblob(1048576)); END",
  );
  quota.freeze();
  const failed = await call(url, t, "/publish", {});
  expect(failed.status).toBe(507);
  expect(failed.data.error).toBe("storage_full");
  expect(
    await fsp.readFile(path.join(base, "published/test", names[0][0]), "utf8"),
  ).toBe("v");
  quota.release();
  const resumed = await call(url, t, "/resume", {});
  expect(resumed.data.state).toBe("publishing");
  expect((await call(url, t, "/publish", {})).data.published).toHaveLength(80);
  expect((await call(url, t)).data.error).toBeNull();
});
it("cancel during a committed callback prevents its later automatic publish", async () => {
  let entered!: () => void, release!: () => void;
  const ready = new Promise<void>((r) => (entered = r)),
    gate = new Promise<void>((r) => (release = r));
  await server.restart(
    defaults({
      onCommitted: async () => {
        entered();
        await gate;
        return true;
      },
    }),
  );
  const t = await ticket(url, target);
  const committed = call(url, t, "/commit", { files: 0, dirs: 0, bytes: 0 });
  await ready;
  try {
    expect((await call(url, t, "/cancel", {})).data.state).toBe("cancelled");
  } finally {
    release();
    await committed;
  }
  expect((await call(url, t)).data.state).toBe("cancelled");
});
it("approval remains effective after restarting the backend", async () => {
  await seed();
  const t = await ticket(url, target);
  await send(url, t, [["a", "new"]]);
  await call(url, t, "/properties", { overwrite: true });
  await server.restart({
    baseDir: base,
    authorize: () => ({}),
    sweepIntervalMs: 0,
  });
  t.epoch = (await call(url, t, "/resume", {})).data.epoch;
  await send(url, t, [["later", "new"]]);
  expect((await call(url, t)).data.asks).toEqual([]);
  await call(url, t, "/commit", { files: 2, dirs: 0, bytes: 6 });
  expect((await call(url, t, "/publish", {})).status).toBe(200);
});
it("reports a missing staged file instead of treating the old destination as published", async () => {
  await seed();
  const t = await ticket(url, approved);
  await send(url, t, [["a", "new"]]);
  await call(url, t, "/commit", { files: 1, dirs: 0, bytes: 3 });
  await fsp.unlink(server.engine.payload(t.id, "a"));
  const result = await call(url, t, "/publish", {});
  expect(result.status).toBe(503);
  expect(result.data.error).toBe("storage_unavailable");
  expect((await call(url, t)).data.state).toBe("committed");
  expect(await fsp.readFile(path.join(base, "published/test/a"), "utf8")).toBe(
    "old",
  );
});
it("concurrent cancellation during a long POST drains it before cleanup", async () => {
  await seed();
  const t = await ticket(url, target);
  const manifest = JSON.stringify({
    files: [["a", 4096, 1, 0, 4096]],
    dirs: [],
  });
  const req = requestHTTP(`${url}/mfup/sessions/${t.id}/batches/cancel-long`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${t.token}`,
      "X-MFUP-Epoch": "1",
      "Content-Type": "multipart/form-data; boundary=part",
    },
  });
  const ended = new Promise<void>((resolve) => {
    req.on("error", () => resolve());
    req.on("response", (res) => {
      res.resume();
      res.on("end", resolve);
    });
  });
  req.write(
    `--part\r\nContent-Disposition: form-data; name="manifest"\r\n\r\n${manifest}\r\n--part\r\nContent-Disposition: form-data; name="0"; filename="a"\r\n\r\n` +
      "x".repeat(512),
  );
  await snapshotMatching(server.engine, t.id, (s) => s.overwriteRequired);
  const responses = await Promise.all([
    call(url, t, "/cancel", {}),
    call(url, t, "/cancel", {}),
  ]);
  expect(responses.map((r) => r.data.state)).toEqual([
    "cancelled",
    "cancelled",
  ]);
  await ended;
  expect(fs.existsSync(server.engine.staging(t.id))).toBe(false);
  expect((await call(url, t, "/batches/cancel-long")).status).toBe(404);
  expect(await fsp.readFile(path.join(base, "published/test/a"), "utf8")).toBe(
    "old",
  );
});
it("checks the durable receipt after a network error instead of repeating the body", async () => {
  let posts = 0;
  const s = new MfupSession({
    serverUrl: url,
    fetch: async (input, init) => {
      const response = await fetch(input, init);
      if (
        String(input).includes("/batches/") &&
        init?.method === "POST" &&
        ++posts === 1
      )
        throw new TypeError("response lost");
      return response;
    },
  });
  try {
    await s.upload([new File(["retained"], "a")]);
    expect(posts).toBe(1);
    expect(s.getSnapshot().state).toBe("published");
  } finally {
    s.dispose();
  }
});
it("preserves SQLite FULL while accepting early mapping metadata and retries the retained stream", async () => {
  await server.restart(
    defaults({
      mapFile: ({ path: name }) =>
        "d".repeat(180) + "/" + "e".repeat(180) + "/" + name,
    }),
  );
  const session = new MfupSession({ serverUrl: url, autoPublish: false });
  try {
    await session.connect();
    quota.freeze();
    await expect(
      session.upload(
        Array.from({ length: 80 }, (_, i) => new File(["v"], `f${i}`)),
      ),
    ).rejects.toMatchObject({ code: "storage_full" });
    quota.release();
    await session.retry();
    expect([
      ...server.engine.listStaged(session.exportTicket().id),
    ]).toHaveLength(80);
    await session.publish();
  } finally {
    session.dispose();
  }
});

it("does not demote server publication when an older commit response arrives", async () => {
  await server.restart(defaults({ clientPublish: false }));
  const s = new MfupSession({
    serverUrl: url,
    fetch: async (input, init) => {
      const response = await fetch(input, init);
      if (String(input).endsWith("/commit")) {
        await server.engine.publish(s.exportTicket().id);
        await s.refresh();
      }
      return response;
    },
  });
  try {
    await s.upload([new File(["a"], "a")]);
    expect(s.getSnapshot().state).toBe("published");
    expect(s.getSnapshot().errorInfo).toBeNull();
  } finally {
    s.dispose();
  }
});
it("ignores an older failure snapshot after confirmed cancellation", async () => {
  let release!: (r: Response) => void,
    holding = false;
  const s = new MfupSession({
    serverUrl: url,
    fetch: async (input, init) => {
      if (holding && (!init?.method || init.method === "GET"))
        return new Promise<Response>((r) => (release = r));
      return fetch(input, init);
    },
  });
  try {
    await s.connect();
    const old = {
      ...server.engine.snapshot(s.exportTicket().id),
      error: {
        code: "storage_full",
        status: 507,
        phase: "upload",
        retryable: false,
      },
    };
    holding = true;
    const pending = s.refresh();
    await s.cancel();
    release(
      new Response(JSON.stringify(old), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    await pending;
    expect(s.getSnapshot().state).toBe("cancelled");
    expect(s.getSnapshot().errorInfo).toBeNull();
  } finally {
    s.dispose();
  }
});
