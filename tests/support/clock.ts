interface Timer {
  due: number;
  callback: () => void;
  every?: number;
}

/** Let promise chains and already queued I/O callbacks run without moving the clock. */
export async function flush(turns = 3) {
  for (let i = 0; i < turns; i++)
    await new Promise<void>((resolve) => setImmediate(resolve));
}

/**
 * Time machine for the client and server clocks. Time moves only through
 * advance() or settle(); timers due at the current time run on the next turn.
 */
export class ManualClock {
  private time: number;
  private timers = new Map<number, Timer>();
  private ids = 0;
  constructor(start = 0) {
    this.time = start;
  }
  now = () => this.time;
  setTimeout = (callback: () => void, ms: number) => this.add(callback, ms);
  setInterval = (callback: () => void, ms: number) =>
    this.add(callback, ms, Math.max(1, ms));
  clearTimeout = (handle: unknown) => {
    this.timers.delete(handle as number);
  };
  clearInterval = this.clearTimeout;
  private add(callback: () => void, ms: number, every?: number) {
    const id = ++this.ids;
    const due = this.time + Math.max(0, Number(ms) || 0);
    this.timers.set(id, { due, callback, every });
    if (due <= this.time) setImmediate(() => this.runDue());
    return id;
  }
  private next(limit = Infinity) {
    let found: [number, Timer] | undefined;
    for (const entry of this.timers)
      if (entry[1].due <= limit && (!found || entry[1].due < found[1].due))
        found = entry;
    return found;
  }
  private fire([id, timer]: [number, Timer]) {
    this.time = Math.max(this.time, timer.due);
    if (timer.every) timer.due += timer.every;
    else this.timers.delete(id);
    timer.callback();
  }
  private runDue() {
    for (let entry = this.next(this.time); entry; entry = this.next(this.time))
      this.fire(entry);
  }
  /** Move time forward, running every timer that falls due on the way. */
  async advance(ms: number) {
    const target = this.time + ms;
    await flush();
    for (let entry = this.next(target); entry; entry = this.next(target)) {
      this.fire(entry);
      await flush();
    }
    this.time = target;
    await flush();
  }
  /**
   * Run timers in due order until the promise settles. Only for code whose I/O
   * is simulated: time jumps to the next timer whenever nothing else is pending.
   */
  async settle<T>(promise: Promise<T>): Promise<T> {
    let settled = false;
    const observed = promise.then(
      () => (settled = true),
      () => (settled = true),
    );
    void observed;
    for (;;) {
      await flush();
      if (settled) return promise;
      let entry = this.next();
      if (!entry) {
        await flush(20);
        if (settled) return promise;
        entry = this.next();
      }
      if (!entry)
        throw new Error("The promise is pending and no timer is scheduled");
      this.fire(entry);
    }
  }
}
