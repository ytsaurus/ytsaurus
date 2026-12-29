from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema
from yt.yt.flow.examples.python.noop.__main__ import read_message


def test_emits_nothing():
    harness = ComputationHarness(
        read_message,
        streams={"random": schema(key="string", data="string")},
        source=True,
        mode="row",
    )
    msg = harness.build_message("random", key="k", data="d")

    r = harness.process([msg])
    assert r.messages == []
