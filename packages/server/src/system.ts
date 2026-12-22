import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import type { Writable } from "node:stream";

/** Time source and timers for expiry, sweeping and connection deadlines. */
export interface Clock {
  now(): number;
  setTimeout(callback: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
  setInterval(callback: () => void, ms: number): unknown;
  clearInterval(handle: unknown): void;
}

type Timer = ReturnType<typeof setTimeout> | undefined;
export const systemClock: Clock = {
  now: () => Date.now(),
  setTimeout: (callback, ms) => setTimeout(callback, ms),
  clearTimeout: (handle) => clearTimeout(handle as Timer),
  setInterval: (callback, ms) => setInterval(callback, ms),
  clearInterval: (handle) => clearInterval(handle as Timer),
};

/** Staged payload operations: creation, part writes and publication moves. */
export interface FileOps {
  /** Create an empty payload file; fails when the file already exists. */
  createFile(file: string): void;
  /** Write received part bytes into an existing payload at a byte offset. */
  openWriter(file: string, offset: number): Writable;
  /** Move a staged payload to its destination on the same filesystem. */
  rename(from: string, to: string): Promise<void>;
}

export const nodeFiles: FileOps = {
  createFile(file) {
    fs.closeSync(fs.openSync(file, "wx"));
  },
  openWriter: (file, offset) =>
    fs.createWriteStream(file, {
      flags: "r+",
      start: offset,
      highWaterMark: 256 * 1024,
    }),
  rename: (from, to) => fsp.rename(from, to),
};

/** Opens the metadata database file. */
export type OpenDatabase = (file: string) => DatabaseSync;

export const openSqlite: OpenDatabase = (file) => new DatabaseSync(file);
