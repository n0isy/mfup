import { expect, it } from "vitest";
import { MfupSession } from "../../packages/client/src/index.js";
import { ManualClock } from "../support/clock.js";
import { ManualUploads, endpoint } from "../support/client.js";

it("does not count active upload payload twice when snapshots precede out-of-order receipts", async () => {
  const clock = new ManualClock();
  const server = endpoint();
  const uploads = new ManualUploads(server);
  const requests = uploads.requests;
  const s = new MfupSession({
    serverUrl: "http://test",
    trackUploadProgress: true,
    uploadTransport: uploads.transport,
    fetch: server,
    clock,
    webSocket: null,
  });
  const pending = s.upload([
    new File([new Uint8Array(3072)], "a", { lastModified: 1 }),
  ]);
  try {
    await clock.advance(10);
    expect(requests).toHaveLength(3);
    requests[0].progress(1);
    requests[1].progress(1);
    requests[2].progress(0.5);
    await requests[0].accept();
    await requests[1].accept();
    await s.refresh();
    expect(s.getSnapshot()).toMatchObject({
      confirmedBytes: 2048,
      sentBytes: 2560,
      totalBytes: 3072,
    });
    requests[1].finish();
    await clock.advance(1);
    requests[0].finish();
    await clock.advance(1);
    expect(s.getSnapshot().sentBytes).toBe(2560);
    requests[2].progress(1);
    await requests[2].accept();
    requests[2].finish();
    await clock.settle(pending);
    expect(s.getSnapshot()).toMatchObject({
      confirmedBytes: 3072,
      sentBytes: 3072,
      state: "published",
    });
  } finally {
    s.dispose();
  }
});
