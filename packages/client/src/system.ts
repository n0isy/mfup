import type { Receipt } from "./types.js";

/** Time source and timers used for backoff, deadlines and throttling. */
export interface Clock {
  now(): number;
  setTimeout(callback: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}

export const systemClock: Clock = {
  now: () => Date.now(),
  setTimeout: (callback, ms) => setTimeout(callback, ms),
  clearTimeout: (handle) =>
    clearTimeout(handle as ReturnType<typeof setTimeout> | undefined),
};

/** The part of a WebSocket used by the control channel. */
export interface WebSocketLike {
  onopen: ((event: any) => void) | null;
  onmessage: ((event: any) => void) | null;
  onclose: ((event: any) => void) | null;
  onerror: ((event: any) => void) | null;
  send(data: string): void;
  close(): void;
}

export type WebSocketFactory = (url: string) => WebSocketLike;

/** The global WebSocket, when the runtime provides one. */
export function defaultWebSocket(): WebSocketFactory | null {
  return typeof WebSocket === "undefined"
    ? null
    : (url) => new WebSocket(url);
}

/** Sends one multipart data request and reports the sent fraction of its body. */
export type UploadTransport = (
  url: string,
  body: FormData,
  headers: Record<string, string>,
  signal: AbortSignal,
  progress: (fraction: number) => void,
) => Promise<Receipt>;
