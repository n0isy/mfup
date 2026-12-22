import importlib.util
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

source = Path(__file__).resolve().parents[2] / "scripts/retry-command.py"
spec = importlib.util.spec_from_file_location("retry_command", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class Clock:
    """Monotonic time that advances only through sleeps and simulated command time."""

    def __init__(self):
        self.now = 0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock():
    return Clock()


def retry(clock, command, run):
    return module.retry(command, run=run, monotonic=clock.monotonic, sleep=clock.sleep)


@pytest.mark.parametrize("exits", [[0], [1, 1, 0]])
def test_installation_stops_as_soon_as_it_succeeds(clock, exits):
    command = ["installer", "package==3.1.0", "literal;argument"]
    calls = []

    def run(args, *, check, timeout):
        assert args == command and check is False
        calls.append(timeout)
        clock.now += 1
        return SimpleNamespace(returncode=exits[len(calls) - 1])

    assert retry(clock, command, run) == 0
    assert len(calls) == len(exits)
    assert clock.sleeps == [10] * (len(exits) - 1)


def test_failed_attempts_and_waits_share_one_deadline(clock):
    budgets = []

    def run(args, *, check, timeout):
        budgets.append(timeout)
        clock.now += 15
        return SimpleNamespace(returncode=7)

    assert retry(clock, ["installer"], run) == 7
    assert clock.now == 120
    assert budgets == [120, 95, 70, 45, 20]
    assert clock.sleeps == [10, 10, 10, 10, 5]


def test_a_stalled_installation_cannot_exceed_the_deadline(clock):
    def run(args, *, check, timeout):
        assert timeout == 120
        raise subprocess.TimeoutExpired(args, timeout)

    assert retry(clock, ["installer"], run) == 124
    assert clock.sleeps == []
