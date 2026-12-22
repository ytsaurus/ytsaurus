package main

import (
	"fmt"
	"os"

	"go.ytsaurus.tech/yt/go/flow"
)

type wordMessage struct {
	flow.YSONMessage
	Word string `yson:"word"`
}

func main() {
	pipeline := flow.NewPipeline()
	pipeline.AddStreams(
		flow.NewYSONStream[wordMessage]("words"),
		flow.NewYSONStream[skippedMessage](skippedStreamID),
	)
	pipeline.Add(flow.NewRowComputation("counter", &wordCounter{}))

	if err := pipeline.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "word_count_external: %v\n", err)
		os.Exit(1)
	}
}
