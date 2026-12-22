import {
  MfupSession,
  type Entry,
  type Receipt,
  type SessionOptions,
  type UploadTransport,
} from "../../packages/client/src/index.js";
import { DEFAULT_RETRY_MAX_DELAY_MS } from "../../packages/client/src/retry.js";
import { ManualClock } from "./clock.js";

export const testLimits = {
  concurrency: 6,
  maxParts: 128,
  partBytes: 1024,
  batchBytes: 4096,
};

/** In-memory MFUP endpoint for client suites: accepts every basket and publishes on request. */
export function endpoint() {
  let epoch = 1,
    bytes = 0,
    state = "uploading";
  const snapshot = () => ({
    id: "test",
    epoch,
    state,
    confirmedBytes: bytes,
    asks: [],
    published: [],
    processing: "none",
    clientPublish: true,
  });
  return async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.endsWith("/sessions"))
      return Response.json({
        id: "test",
        token: "token",
        epoch,
        limits: testLimits,
      });
    if (url.endsWith("/resume")) {
      epoch++;
      return Response.json({ ...snapshot(), limits: testLimits });
    }
    if (url.endsWith("/status")) {
      const data = JSON.parse(String(init?.body));
      return Response.json({
        received: data.files.map(() => false),
        confirmedBytes: bytes,
      });
    }
    if (url.includes("/batches/")) {
      if (init?.method !== "POST")
        return Response.json({ error: "not_found" }, { status: 404 });
      const files = manifestOf(init.body as FormData).files;
      const size = files.reduce((n: number, p: number[]) => n + p[4], 0);
      bytes += size;
      return Response.json({
        id: url.split("/").at(-1),
        parts: files.length,
        bytes: size,
        confirmedBytes: bytes,
      });
    }
    if (url.endsWith("/commit")) state = "committed";
    if (url.endsWith("/publish")) state = "published";
    if (url.endsWith("/cancel")) state = "cancelled";
    return Response.json(snapshot());
  };
}

export function manifestOf(body: FormData) {
  return JSON.parse(String(body.get("manifest")));
}

export interface PendingUpload {
  url: string;
  body: FormData;
  /** Report the sent fraction of this request body. */
  progress(fraction: number): void;
  /** Let the endpoint store the basket and keep its receipt for finish(). */
  accept(): Promise<void>;
  /** Deliver the stored receipt to the session. */
  finish(): void;
}

/** Data POST transport whose progress and responses the test releases explicitly. */
export class ManualUploads {
  readonly requests: PendingUpload[] = [];
  constructor(private server: ReturnType<typeof endpoint>) {}
  readonly transport: UploadTransport = (url, body, _headers, signal, progress) =>
    new Promise<Receipt>((resolve, reject) => {
      let receipt: Receipt | undefined;
      signal.addEventListener(
        "abort",
        () => reject(new DOMException("Upload aborted", "AbortError")),
        { once: true },
      );
      this.requests.push({
        url,
        body,
        progress,
        accept: async () => {
          receipt = await (
            await this.server(url, { method: "POST", body })
          ).json();
        },
        finish: () => resolve(receipt!),
      });
    });
}

function generated(count: number, content: string, counter: { produced: number; accepted: number; maximum: number }) {
  return (async function* (): AsyncGenerator<Entry> {
    for (let i = 0; i < count; i++) {
      counter.produced++;
      counter.maximum = Math.max(
        counter.maximum,
        counter.produced - counter.accepted,
      );
      yield {
        path: `f${i}`,
        kind: "file",
        file: new File(content ? [content] : [], `f${i}`, { lastModified: 1 }),
      };
    }
  })();
}

/** Upload a generated stream of empty files that the consumer never retains. */
export async function streamWithoutRetainedList(
  count: number,
  options: SessionOptions = {},
) {
  const clock = new ManualClock();
  const server = endpoint();
  const counter = { produced: 0, accepted: 0, maximum: 0 };
  const s = new MfupSession({
    serverUrl: "http://test",
    batchDelayMs: 0,
    clock,
    webSocket: null,
    ...options,
    fetch: async (input, init) => {
      if (String(input).includes("/batches/") && init?.method === "POST")
        counter.accepted += manifestOf(init.body as FormData).files.length;
      return server(input, init);
    },
  });
  try {
    await clock.settle(s.upload(generated(count, "", counter)));
    return counter;
  } finally {
    s.dispose();
  }
}

/**
 * Exhaust retries while offline, keep time running past the longest backoff,
 * then retry without a source once the connection returns.
 */
export async function retainedStreamAfterExhaustion(
  count: number,
  options: SessionOptions = {},
) {
  const clock = new ManualClock();
  const server = endpoint();
  const counter = { produced: 0, accepted: 0, maximum: 0 };
  let offline = true,
    requests = 0;
  const s = new MfupSession({
    serverUrl: "http://test",
    retries: 0,
    batchDelayMs: 0,
    clock,
    webSocket: null,
    ...options,
    fetch: async (input, init) => {
      if (String(input).includes("/batches/") && init?.method === "POST") {
        requests++;
        if (offline) throw new TypeError("offline");
        counter.accepted += manifestOf(init.body as FormData).files.length;
      }
      return server(input, init);
    },
  });
  try {
    const failure = await clock
      .settle(s.upload(generated(count, "x", counter)))
      .then(
        () => null,
        (error) => error,
      );
    const held = counter.produced;
    await clock.advance(DEFAULT_RETRY_MAX_DELAY_MS + 1);
    const heldAfterBackoff = counter.produced;
    offline = false;
    await clock.settle(s.retry());
    return {
      ...counter,
      failure,
      held,
      heldAfterBackoff,
      requests,
      snapshot: s.getSnapshot(),
    };
  } finally {
    s.dispose();
  }
}

/** Resolve once the session publishes a snapshot that matches. */
export function untilSnapshot(
  session: MfupSession,
  predicate: (snapshot: ReturnType<MfupSession["getSnapshot"]>) => boolean,
) {
  return new Promise<void>((resolve) => {
    const check = () => {
      if (!predicate(session.getSnapshot())) return;
      stop();
      resolve();
    };
    const stop = session.subscribe(check);
    check();
  });
}
