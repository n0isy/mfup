import pytest
from fastapi.testclient import TestClient
from support import FaultyFiles, ManualClock, QuotaDatabase


@pytest.fixture
def client(app):
    with TestClient(app) as client:
        yield client


@pytest.fixture
def clock():
    return ManualClock()


@pytest.fixture
def files():
    return FaultyFiles()


@pytest.fixture
def quota():
    return QuotaDatabase()
