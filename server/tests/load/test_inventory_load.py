import os

import pytest
from mfup_core import Engine
from support import accept_empty_files

pytestmark = [
    pytest.mark.load,
    pytest.mark.skipif(
        os.environ.get("MFUP_LOAD") != "1",
        reason="Expensive load test: 100000 accepted files and their publication; "
        'run with MFUP_LOAD=1 python -m pytest -m load',
    ),
]


@pytest.mark.asyncio
async def test_large_inventory_and_published_pages_stay_bounded(tmp_path):
    engine = Engine(tmp_path, lambda r: {}, limits=dict(maxParts=32))
    try:
        t = await accept_empty_files(engine, 100000)
        state = await engine.publish(t["id"])
        assert state["files"] == state["publishedCount"] == 100000
        assert len(state["published"]) == 256
        assert state["publishedNext"] == "f000255"
        assert len(engine.published_page(t["id"], "f099990")["files"]) == 9
    finally:
        await engine.close()
