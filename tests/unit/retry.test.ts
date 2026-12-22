import { expect, it } from "vitest";
import { MfupSession } from "../../packages/client/src/index.js";
import { retryDelay } from "../../packages/client/src/retry.js";
import { ManualClock } from "../support/clock.js";
import {
  endpoint,
  retainedStreamAfterExhaustion,
  streamWithoutRetainedList,
  testLimits,
} from "../support/client.js";

it.each([undefined, 1000])(
  "keeps %s retries alive for almost ten hours, including failed receipt probes",
  async (retries) => {
    const clock = new ManualClock();
    const server = endpoint(),
      attempts: number[] = [];
    let probes = 0;
    const s = new MfupSession({
      serverUrl: "http://test",
      retries,
      clock,
      webSocket: null,
      fetch: async (input, init) => {
        if (String(input).includes("/batches/")) {
          if (init?.method === "POST") attempts.push(clock.now());
          else probes++;
          throw new TypeError("offline");
        }
        return server(input, init);
      },
    });
    try {
      const result = s.upload([new File(["x"], "a")]).catch((e) => e);
      expect((await clock.settle(result)).code).toBe("network_error");
      expect(attempts).toHaveLength(1001);
      expect(probes).toBe(1001);
      expect(attempts.at(-1)! - attempts[0]).toBe(35_847_000);
      expect(s.getSnapshot().state).toBe("failed");
    } finally {
      s.dispose();
    }
  },
);

it("bounds very large budgets and validates retry options", () => {
  expect(retryDelay(1000, {})).toBe(36000);
  expect(retryDelay(Number.MAX_SAFE_INTEGER, {})).toBe(36000);
  for (const value of [-1, NaN, Infinity, 1.5])
    expect(() => new MfupSession({ retries: value })).toThrow();
  expect(retryDelay(0, { retryDelayMs: 50, retryMaxDelayMs: 100 })).toBe(50);
  expect(retryDelay(100, { retryDelayMs: 50, retryMaxDelayMs: 100 })).toBe(100);
});

it("retains its bounded stream after exhaustion and retries without a source argument", async () => {
  const result = await retainedStreamAfterExhaustion(40, { maxReady: 16 });
  expect(result.failure).toMatchObject({ code: "network_error" });
  expect(result.heldAfterBackoff).toBe(result.held);
  expect(result.held).toBeLessThanOrEqual(16);
  expect(result.accepted).toBe(40);
  expect(result.maximum).toBeLessThanOrEqual(16);
  expect(result.requests).toBeLessThan(40);
  expect(result.snapshot).toMatchObject({
    state: "published",
    confirmedBytes: 40,
    discovered: 40,
  });
});

it("streams files within maxReady while the consumer supplies no retained list", async () => {
  const result = await streamWithoutRetainedList(40, { maxReady: 16 });
  expect(result.accepted).toBe(40);
  expect(result.maximum).toBeLessThanOrEqual(16);
});

it("cancels immediately during the maximum backoff delay", async () => {
  const clock = new ManualClock();
  const server = endpoint();
  let posts = 0;
  const s = new MfupSession({
    serverUrl: "http://test",
    retryDelayMs: 36000,
    clock,
    webSocket: null,
    fetch: async (input, init) => {
      if (String(input).includes("/batches/") && init?.method === "POST") {
        posts++;
        throw new TypeError("offline");
      }
      return server(input, init);
    },
  });
  const result = s.upload([new File(["x"], "a")]).catch((e) => e);
  await clock.advance(100);
  expect(posts).toBe(1);
  await s.cancel();
  expect((await result).code).toBe("cancelled");
  expect(posts).toBe(1);
  s.dispose();
});

it("charges offline range-status probes to the same finite retry budget", async () => {
  const clock = new ManualClock();
  const server = endpoint();
  let probes = 0;
  const s = new MfupSession({
    serverUrl: "http://test",
    ticket: { id: "test", token: "token", epoch: 1, limits: testLimits },
    retries: 2,
    clock,
    webSocket: null,
    fetch: async (input, init) => {
      if (String(input).endsWith("/status")) {
        probes++;
        throw new TypeError("offline");
      }
      return server(input, init);
    },
  });
  const result = s.upload([new File(["x"], "a")]).catch((e) => e);
  expect((await clock.settle(result)).code).toBe("network_error");
  expect(probes).toBe(3);
  s.dispose();
});
