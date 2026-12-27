package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/flow"
	"go.ytsaurus.tech/yt/go/flow/flowtest"
)

// [BEGIN unit_test]

func newHarness(t *testing.T) *flowtest.Harness {
	return flowtest.New(t, flow.NewRowComputation("counter", &wordCounter{}), flowtest.Options{
		Streams: map[string]flow.Schema{
			"words":         flowtest.Schema("word:string"),
			skippedStreamID: flowtest.Schema("word:string", "length:int64"),
		},
		KeySchema: flowtest.Schema("hash:uint64", "word:string"),
		// The state schema holds only the non-key columns: that is the row shape the
		// state manager hands the computation.
		ExternalStates: map[string]flow.Schema{
			countsStateName: flowtest.Schema("count:int64"),
		},
		Parameters: map[string]any{
			"stop_words":      []string{"flow", "to"},
			"min_word_length": 4,
		},
	})
}

func wordKey(h *flowtest.Harness, word string) flow.Payload {
	// The live pipeline keys by farm_hash(word); any deterministic stand-in works offline
	// because the word itself is part of the key.
	return h.Key(flowtest.Row{"hash": uint64(len(word)), "word": word})
}

func TestStopWordIsDroppedEntirely(t *testing.T) {
	h := newHarness(t)

	r := h.Process(
		h.KeyedMessage("words", wordKey(h, "flow"), flowtest.Row{"word": "flow"}),
		h.KeyedMessage("words", wordKey(h, "to"), flowtest.Row{"word": "to"}),
	)

	require.Empty(t, r.Messages())
	require.False(t, r.ExternalStateWritten(countsStateName))
}

func TestShortWordIsSkippedNotCounted(t *testing.T) {
	h := newHarness(t)
	key := wordKey(h, "is")

	r := h.Process(h.KeyedMessage("words", key, flowtest.Row{"word": "is"}))

	skipped := r.MessagesOn(skippedStreamID)
	require.Len(t, skipped, 1)
	length, err := skipped[0].Payload.Int64("length")
	require.NoError(t, err)
	require.EqualValues(t, 2, length)
	require.False(t, r.ExternalStateWritten(countsStateName))
}

func TestCountingStartsAtOne(t *testing.T) {
	h := newHarness(t)
	key := wordKey(h, "hello")

	r := h.Process(h.KeyedMessage("words", key, flowtest.Row{"word": "hello"}))

	require.Empty(t, r.Messages())
	require.Equal(t, flowtest.Row{"count": int64(1)}, r.ExternalStateRow(countsStateName, key))
}

func TestCountingToleratesNullCount(t *testing.T) {
	h := newHarness(t)
	key := wordKey(h, "hello")
	h.PutExternalState(countsStateName, key, flowtest.Row{})

	r := h.Process(h.KeyedMessage("words", key, flowtest.Row{"word": "hello"}))

	count := r.ExternalStateRow(countsStateName, key)["count"]
	require.EqualValues(t, 1, count)
}

func TestCountingAccumulatesOverPriorState(t *testing.T) {
	h := newHarness(t)
	key := wordKey(h, "hello")
	h.PutExternalState(countsStateName, key, flowtest.Row{"count": 41})

	r := h.Process(h.KeyedMessage("words", key, flowtest.Row{"word": "hello"}))

	count := r.ExternalStateRow(countsStateName, key)["count"]
	require.EqualValues(t, 42, count)
}

// [END unit_test]
