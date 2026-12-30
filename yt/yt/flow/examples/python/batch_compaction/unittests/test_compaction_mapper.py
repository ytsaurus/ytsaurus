import pytest

from yt.yt.flow.examples.python.batch_compaction.__main__ import write_total
from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema


def build_events(harness, spec):
    """Build messages from (word, count) pairs, preserving order."""
    return [
        harness.build_message("events", key=harness.build_key(word=word), word=word, count=count)
        for word, count in spec
    ]


def test_merges_same_word_within_batch(harness):
    msgs = build_events(harness, [("foo", 1), ("bar", 2), ("foo", 3)])

    r = harness.process(msgs)
    got = {m.payload["word"]: m.payload["count"] for m in r.messages}
    assert got == {"foo": 4, "bar": 2}


def test_each_group_carries_its_own_lineage(harness):
    msgs = build_events(harness, [("foo", 1), ("bar", 2), ("foo", 3)])

    r = harness.process(msgs)
    parents_by_word = {tr.messages[0].payload["word"]: tr.parent_ids for tr in r.transform_results}
    assert parents_by_word["foo"] == [msgs[0].message_id, msgs[2].message_id]
    assert parents_by_word["bar"] == [msgs[1].message_id]


def test_grouping_is_deterministic(harness):
    msgs = build_events(harness, [("b", 1), ("a", 2), ("b", 3), ("c", 4)])

    def run():
        r = harness.process(msgs)
        return [(tr.parent_ids, [m.payload["word"] for m in tr.messages]) for tr in r.transform_results]

    assert run() == run()


@pytest.mark.parametrize("counts", [[0], [5, -5]])
def test_writer_persists_initial_zero_total(harness, counts):
    compacted = harness.process(build_events(harness, [("word", count) for count in counts])).messages[0]
    writer = ComputationHarness(
        write_total,
        mode="row",
        streams={"compacted": schema(word="string", count="int64")},
        key_schema=schema(word="string"),
        internal_states={"total-state"},
    )
    key = writer.build_key(word="word")
    message = writer.build_message("compacted", key=key, **compacted.payload.as_mapping())
    result = writer.process([message])

    assert result.internal_state("total-state", key) == {"word": "word", "count": 0}
    assert result._ctx.internal_states["total-state"].has_modified()
