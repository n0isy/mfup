import { DatabaseSync } from "node:sqlite";
import { Writable } from "node:stream";
import {
  nodeFiles,
  type FileOps,
} from "../../packages/server/src/index.js";

export function ioError(code: string, message = "injected storage failure") {
  return Object.assign(new Error(message), { code });
}

/**
 * Local payload files with failures a test arms: part writes, the n-th move.
 * written(file) resolves after the first part bytes reach that file.
 */
export class FaultyFiles implements FileOps {
  writeError?: Error;
  readonly renameErrors = new Map<number, Error>();
  private renames = 0;
  private writes = new Map<string, () => void>();
  createFile(file: string) {
    nodeFiles.createFile(file);
  }
  openWriter(file: string, offset: number): Writable {
    const error = this.writeError;
    if (error)
      return new Writable({
        write(_chunk, _encoding, done) {
          done(error);
        },
      });
    const inner = nodeFiles.openWriter(file, offset);
    const written = () => {
      this.writes.get(file)?.();
      this.writes.delete(file);
    };
    const outer = new Writable({
      highWaterMark: 256 * 1024,
      write(chunk, encoding, done) {
        inner.write(chunk, encoding, (failure) => {
          if (!failure) written();
          done(failure ?? null);
        });
      },
      final(done) {
        inner.once("close", () => done());
        inner.end();
      },
      destroy(failure, done) {
        if (inner.closed) return done(failure);
        inner.once("close", () => done(failure));
        inner.destroy();
      },
    });
    inner.on("error", (failure) => outer.destroy(failure));
    return outer;
  }
  written(file: string) {
    return new Promise<void>((resolve) => this.writes.set(file, resolve));
  }
  async rename(from: string, to: string) {
    const error = this.renameErrors.get(++this.renames);
    if (error) throw error;
    await nodeFiles.rename(from, to);
  }
}

/** Opens the engine's real SQLite connection and lets the test cap its page count. */
export class QuotaDatabase {
  connection?: DatabaseSync;
  open = (file: string) => (this.connection = new DatabaseSync(file));
  freeze() {
    const db = this.connection!;
    const pages = (db.prepare("PRAGMA page_count").get() as { page_count: number })
      .page_count;
    db.exec(`PRAGMA max_page_count=${pages}`);
  }
  release() {
    this.connection!.exec("PRAGMA max_page_count=100000");
  }
}
