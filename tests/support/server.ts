import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import {
  createMfup,
  type Engine,
  type MfupServer,
  type Options,
  type Part,
} from "../../packages/server/src/index.js";
import { openTestDatabase } from "./storage.js";

export function tempDir(prefix = "mfup-test-") {
  return fs.mkdtemp(path.join(os.tmpdir(), prefix));
}

/** Server options for tests: the given options over a test database opener. */
export function testOptions(options: Options): Options {
  return { openDatabase: openTestDatabase, ...options };
}

/** An MFUP server on an ephemeral local port; restart() keeps the address. */
export class RunningServer {
  app: MfupServer;
  private detach: () => void;
  private constructor(
    readonly server: Server,
    app: MfupServer,
    readonly origin: string,
    readonly url: string,
  ) {
    this.app = app;
    this.detach = app.attach(server);
  }
  static async open(options: Options) {
    const app = createMfup(testOptions(options));
    let running: RunningServer | undefined;
    const server = createServer(async (req, res) => {
      if (!(await running!.app.handle(req, res))) {
        res.writeHead(404);
        res.end();
      }
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );
    const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    running = new RunningServer(
      server,
      app,
      origin,
      origin + (options.prefix ?? ""),
    );
    servers.add(running);
    return running;
  }
  get engine(): Engine {
    return this.app.engine;
  }
  /** Close the engine and open a new one with these options behind the same address. */
  async restart(options: Options) {
    this.detach();
    await this.app.close();
    this.app = createMfup(testOptions(options));
    this.detach = this.app.attach(this.server);
  }
  async close() {
    if (!servers.delete(this)) return;
    this.detach();
    await this.app.close();
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

const servers = new Set<RunningServer>();

export async function closeServers() {
  for (const server of [...servers]) await server.close();
}

export interface Ticket {
  id: string;
  token: string;
  epoch: number;
}

export function createSession(
  url: string,
  fields: Record<string, unknown> = {},
  query = "",
) {
  return fetch(url + "/mfup/sessions" + query, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ protocol: "MFUP/3", ...fields }),
  });
}

export async function ticket(
  url: string,
  fields: Record<string, unknown> = {},
): Promise<Ticket> {
  return (await createSession(url, fields)).json();
}

/** GET the session resource without data, POST JSON with it. */
export async function call(
  url: string,
  t: Ticket,
  action = "",
  data?: unknown,
): Promise<{ status: number; data: any }> {
  const r = await fetch(`${url}/mfup/sessions/${t.id}${action}`, {
    method: data === undefined ? "GET" : "POST",
    headers: {
      Authorization: `Bearer ${t.token}`,
      "Content-Type": "application/json",
    },
    body: data === undefined ? undefined : JSON.stringify(data),
  });
  return { status: r.status, data: await r.json() };
}

/** Send [name, content, fileSize?, offset?] ranges as one basket at the ticket epoch. */
export async function send(
  url: string,
  t: Ticket,
  files: [string, string, number?, number?][],
  id: string = crypto.randomUUID(),
) {
  const form = new FormData();
  form.append(
    "manifest",
    JSON.stringify({
      files: files.map(([name, content, size, offset]) => [
        name,
        size ?? content.length,
        1,
        offset ?? 0,
        content.length,
      ]),
      dirs: [],
    }),
  );
  files.forEach(([name, content], i) =>
    form.append(String(i), new Blob([content]), name),
  );
  const response = await fetch(`${url}/mfup/sessions/${t.id}/batches/${id}`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${t.token}`,
      "X-MFUP-Epoch": String(t.epoch),
    },
    body: form,
  });
  return { status: response.status, data: await response.json(), id };
}

type Snapshot = ReturnType<Engine["snapshot"]>;

/** Resolve on the first published session snapshot that matches. */
export function snapshotMatching(
  engine: Engine,
  id: string,
  predicate: (state: Snapshot) => boolean,
) {
  return new Promise<Snapshot>((resolve) => {
    let matched: Snapshot | undefined;
    const stop = engine.subscribe(id, (state) => {
      if (!matched && predicate(state as Snapshot)) {
        matched = state as Snapshot;
        queueMicrotask(() => {
          stop();
          resolve(matched!);
        });
      }
    });
  });
}

/** Accept and commit `count` empty files f000000... through the engine contract. */
export async function acceptEmptyFiles(engine: Engine, count: number) {
  const t = await engine.create({ protocol: "MFUP/3" }, {});
  const size = engine.limits.maxParts;
  for (let start = 0, n = 0; start < count; start += size, n++) {
    const files = Array.from(
      { length: Math.min(size, count - start) },
      (_, i): Part => [`f${String(start + i).padStart(6, "0")}`, 0, 1, 0, 0],
    );
    const batch = await engine.begin(t.id, t.epoch, `b${n}`, () => {});
    try {
      await engine.prepare(batch, { files, dirs: [] });
      await engine.complete(batch);
    } finally {
      engine.end(batch);
    }
  }
  await engine.commit(t.id, { files: count, dirs: 0, bytes: 0 });
  return t;
}
