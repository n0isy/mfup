"""Shared helpers for the MFUP server suites: HTTP calls, a controllable clock and storage faults."""

from __future__ import annotations

import asyncio
import json
import threading

from mfup_core import LocalFiles, connect_sqlite


def create(client, prefix="", query="", **fields):
    """POST a session creation request and return the response."""
    return client.post(prefix + "/mfup/sessions" + query, json=dict(protocol="MFUP/3", **fields))


def ticket(client, prefix="", **fields):
    return create(client, prefix, **fields).json()


def auth(t):
    return {"Authorization": "Bearer " + t["token"]}


def batch_headers(t):
    return {**auth(t), "X-MFUP-Epoch": str(t["epoch"])}


def call(client, t, action="", data=None, prefix=""):
    """GET the session resource without data, POST JSON with it."""
    url = prefix + "/mfup/sessions/" + t["id"] + action
    if data is None:
        return client.get(url, headers=auth(t))
    return client.post(url, headers=auth(t), json=data)


def send(client, t, files, bid="batch", prefix=""):
    """Send whole files [(name, bytes)] as one basket at the ticket epoch."""
    manifest = dict(files=[[name, len(body), 1, 0, len(body)] for name, body in files], dirs=[])
    parts = [("manifest", (None, json.dumps(manifest)))]
    parts += [(str(i), (name, body)) for i, (name, body) in enumerate(files)]
    return client.post(
        prefix + "/mfup/sessions/" + t["id"] + "/batches/" + bid,
        headers=batch_headers(t),
        files=parts,
    )


def upload(client, t, files, bid="first", prefix=""):
    """Send one basket and commit it; return the commit response or the rejected basket."""
    sent = send(client, t, files, bid, prefix)
    if sent.status_code != 200:
        return sent
    totals = dict(files=len(files), dirs=0, bytes=sum(len(body) for _, body in files))
    return call(client, t, "/commit", totals, prefix)


async def accept_empty_files(engine, count):
    """Accept and commit `count` empty files f000000... through the engine contract."""
    t = await engine.create(dict(protocol="MFUP/3"), {})
    size = engine.limits["maxParts"]
    for n, start in enumerate(range(0, count, size)):
        files = [[f"f{i:06}", 0, 1, 0, 0] for i in range(start, min(count, start + size))]
        batch = await engine.begin(t["id"], t["epoch"], f"b{n}", lambda: None)
        try:
            await engine.prepare(batch, dict(files=files, dirs=[]))
            await engine.complete(batch)
        finally:
            engine.end(batch)
    await engine.commit(t["id"], dict(files=count, dirs=0, bytes=0))
    return t


class ManualClock:
    """Engine clock that moves only when a test advances it."""

    def __init__(self, now_ms=0):
        self.now = now_ms
        self._sleepers = []
        self._lock = threading.Lock()

    def now_ms(self):
        return self.now

    def advance(self, ms):
        with self._lock:
            self.now += ms
            due = [s for s in self._sleepers if s[0] <= self.now]
            self._sleepers = [s for s in self._sleepers if s[0] > self.now]
        for _, loop, future in due:
            try:
                loop.call_soon_threadsafe(_wake, future)
            except RuntimeError:
                pass

    async def sleep(self, seconds):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        with self._lock:
            deadline = self.now + int(seconds * 1000)
            if deadline > self.now:
                self._sleepers.append((deadline, loop, future))
            else:
                future.set_result(None)
        await future


def _wake(future):
    if not future.done():
        future.set_result(None)


class FaultyFiles(LocalFiles):
    """Local payload files with failures a test arms: on creation or on the n-th move."""

    def __init__(self):
        self.create_error = None
        self.replace_errors = {}
        self.replaced = 0

    def create(self, path):
        if self.create_error is not None:
            raise self.create_error
        super().create(path)

    def replace(self, source, destination):
        self.replaced += 1
        error = self.replace_errors.get(self.replaced)
        if error is not None:
            raise error
        super().replace(source, destination)


class QuotaDatabase:
    """Opens the engine's real SQLite connection and lets the test cap its page count."""

    def __init__(self):
        self.connection = None

    def connect(self, path):
        self.connection = connect_sqlite(path)
        return self.connection

    def freeze(self):
        pages = self.connection.execute("PRAGMA page_count").fetchone()[0]
        self.connection.execute(f"PRAGMA max_page_count={pages}")

    def release(self):
        self.connection.execute("PRAGMA max_page_count=100000")
