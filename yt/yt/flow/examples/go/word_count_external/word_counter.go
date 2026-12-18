package main

import (
	"context"
	"slices"

	"go.ytsaurus.tech/yt/go/flow"
)

const (
	countsStateName = "/counts"
	skippedStreamID = "skipped"
)

// [BEGIN word_counter]

type skippedMessage struct {
	flow.YSONMessage
	Word   string `yson:"word"`
	Length int64  `yson:"length"`
}

type countState struct {
	Count int64 `yson:"count"`
}

// wordCounter counts word occurrences in the owned external state "/counts", backed by a
// sorted dynamic table declared in the spec's external_state_managers. Words from the
// stop_words parameter are dropped entirely; of the rest, words shorter than
// min_word_length are not counted and go to the "skipped" stream instead, whose sync sink
// writes them into a sorted dynamic table within the same epoch transaction that commits
// the counts.
type wordCounter struct{}

var _ flow.RowFunction = (*wordCounter)(nil)

func (*wordCounter) OnMessage(
	ctx context.Context,
	rt flow.Runtime,
	msg flow.ExtendedMessage,
	out flow.OutputCollector,
) error {
	var input wordMessage
	if err := msg.ConvertTo(&input); err != nil {
		return err
	}

	var stopWords []string
	if rt.Parameters().Has("stop_words") {
		if err := rt.Parameters().Get("stop_words", &stopWords); err != nil {
			return err
		}
	}
	if slices.Contains(stopWords, input.Word) {
		return nil
	}

	var minWordLength int64
	if rt.Parameters().Has("min_word_length") {
		if err := rt.Parameters().Get("min_word_length", &minWordLength); err != nil {
			return err
		}
	}
	if int64(len(input.Word)) < minWordLength {
		skipped := flow.NewYSONMessage[skippedMessage](skippedStreamID)
		skipped.Word = input.Word
		skipped.Length = int64(len(input.Word))
		encoded, err := flow.ConvertFrom(rt, skipped)
		if err != nil {
			return err
		}
		out.AddMessage(encoded)
		return nil
	}

	state, err := flow.OpenExternalState(rt, countsStateName, msg)
	if err != nil {
		return err
	}
	var counter countState
	if _, err := state.ConvertTo(&counter); err != nil {
		return err
	}
	counter.Count++
	return state.ConvertFrom(&counter)
}

// [END word_counter]
