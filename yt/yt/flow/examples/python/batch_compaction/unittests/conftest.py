import pytest

from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema
from yt.yt.flow.examples.python.batch_compaction.__main__ import compact_events


@pytest.fixture
def harness():
    return ComputationHarness(
        compact_events,
        mode="batch",
        streams={
            "events": schema(word="string", count="int64"),
            "compacted": schema(word="string", count="int64"),
        },
        key_schema=schema(word="string"),
    )
