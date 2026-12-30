# [BEGIN count_test]
import pytest

from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema
from yt.yt.flow.examples.python.word_count.__main__ import word_count_mapper


@pytest.fixture
def harness():
    return ComputationHarness(
        word_count_mapper,
        streams={"words": schema(word="string")},
        key_schema=schema(word="string"),
        internal_states={"word-state"},
        mode="row",
    )


def test_single_word_increments_count(harness):
    key = harness.build_key(word="hello")
    msg = harness.build_message("words", key=key, word="hello")

    result = harness.process([msg])
    state = result.internal_state("word-state", key)
    assert state["word"] == "hello"
    assert state["count"] == 1


# [END count_test]


def test_repeated_words_accumulate(harness):
    key = harness.build_key(word="hello")
    msgs = [harness.build_message("words", key=key, word="hello") for _ in range(3)]

    r = harness.process(msgs)
    assert r.internal_state("word-state", key)["count"] == 3


def test_different_words_have_separate_state(harness):
    k1 = harness.build_key(word="foo")
    k2 = harness.build_key(word="bar")
    msgs = [
        harness.build_message("words", key=k1, word="foo"),
        harness.build_message("words", key=k2, word="bar"),
        harness.build_message("words", key=k1, word="foo"),
    ]

    r = harness.process(msgs)
    assert r.internal_state("word-state", k1)["count"] == 2
    assert r.internal_state("word-state", k2)["count"] == 1
