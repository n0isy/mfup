"""External boundaries of the engine: clock, staged payload files and the metadata database."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from pathlib import Path
from typing import BinaryIO


class SystemClock:
    """Wall-clock milliseconds and asyncio sleeps."""

    def now_ms(self) -> int:
        return int(time.time() * 1000)

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class LocalFiles:
    """Staged payload creation, part writes and publication moves on the local filesystem."""

    def create(self, path: Path) -> None:
        path.touch(exist_ok=False)

    def open_writer(self, path: Path, offset: int) -> BinaryIO:
        output = open(path, "r+b")
        try:
            output.seek(offset)
        except BaseException:
            output.close()
            raise
        return output

    def replace(self, source: Path, destination: Path) -> None:
        source.replace(destination)


def connect_sqlite(path) -> sqlite3.Connection:
    """Open the metadata database in autocommit mode, shared by the event loop and its threads."""
    return sqlite3.connect(path, isolation_level=None, check_same_thread=False)
