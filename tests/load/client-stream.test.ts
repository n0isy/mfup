import { expect, it } from "vitest";
import {
  retainedStreamAfterExhaustion,
  streamWithoutRetainedList,
} from "../support/client.js";

const skip = process.env.MFUP_LOAD !== "1";
const reason = (what: string) =>
  `Expensive load test: ${what}; run with MFUP_LOAD=1 npm run test:load`;

it("retains its stream after exhaustion and retries without a source argument", async (context) => {
  context.skip(skip, reason("20000 generated files"));
  const result = await retainedStreamAfterExhaustion(20000);
  expect(result.failure).toMatchObject({ code: "network_error" });
  expect(result.heldAfterBackoff).toBe(result.held);
  expect(result.held).toBeLessThanOrEqual(10000);
  expect(result.accepted).toBe(20000);
  expect(result.maximum).toBeLessThanOrEqual(10000);
  expect(result.requests).toBeLessThan(1000);
  expect(result.snapshot).toMatchObject({
    state: "published",
    confirmedBytes: 20000,
    discovered: 20000,
  });
}, 60000);

it("streams one million files while the consumer supplies no retained list", async (context) => {
  context.skip(skip, reason("1000000 generated files"));
  const result = await streamWithoutRetainedList(1000000);
  expect(result.accepted).toBe(1000000);
  expect(result.maximum).toBeLessThanOrEqual(10000);
}, 300000);
