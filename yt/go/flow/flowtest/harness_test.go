package flowtest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/flow"
	"go.ytsaurus.tech/yt/go/schema"
)

type fatalTB struct {
	testing.TB

	failure string
}

type fatalPanic struct{}

func (tb *fatalTB) Helper() {}

func (tb *fatalTB) Fatalf(format string, args ...any) {
	tb.failure = fmt.Sprintf(format, args...)
	panic(fatalPanic{})
}

func failure(t *testing.T, fn func(tb testing.TB)) (reported string) {
	t.Helper()

	tb := &fatalTB{}
	defer func() {
		recovered := recover()
		if _, ok := recovered.(fatalPanic); !ok {
			if recovered != nil {
				panic(recovered)
			}
			t.Fatalf("expected the harness to fail the test, it did not")
		}
		reported = tb.failure
	}()

	fn(tb)
	return ""
}

var (
	wordSchema  = Schema("word:string")
	countSchema = Schema("word:string", "count:int64")
)

func TestExternalStateTimestamps(t *testing.T) {
	computation := flow.NewRowComputation("timestamps", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, _ flow.OutputCollector) error {
			state, err := flow.OpenExternalState(rt, "/state", msg)
			require.NoError(t, err)
			seconds, err := state.GetTimestamp()
			require.NoError(t, err)
			require.Equal(t, uint64(5), seconds)
			joined, err := flow.OpenJoinedExternalState(rt, "/joined", msg)
			require.NoError(t, err)
			joinedSeconds, err := joined.GetTimestamp()
			require.NoError(t, err)
			require.Zero(t, joinedSeconds)
			return state.SetTimestamp(seconds + 1)
		}))

	h := New(t, computation, Options{
		Streams:                       map[string]flow.Schema{"words": wordSchema},
		KeySchema:                     wordSchema,
		ExternalStates:                map[string]flow.Schema{"/state": Schema("ts:int64")},
		JoinedExternalStates:          map[string]flow.Schema{"/joined": Schema("last:uint64")},
		ExternalStateTimestamps:       map[string]flow.StateTimestamp{"/state": {Column: "ts", UnitsPerSecond: 1000}},
		JoinedExternalStateTimestamps: map[string]flow.StateTimestamp{"/joined": {Column: "last", UnitsPerSecond: 1}},
	})
	key := h.Key(Row{"word": "one"})
	h.PutExternalState("/state", key, Row{"ts": int64(5999)})
	response := h.Process(h.KeyedMessage("words", key, Row{"word": "one"}))
	require.Equal(t, Row{"ts": int64(6000)}, response.ExternalStateRow("/state", key))
}

type counter struct{}

type counterState struct {
	Word  string `yson:"word"`
	Count int64  `yson:"count"`
}

func (counter) OnMessage(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, out flow.OutputCollector) error {
	word, err := msg.Payload.String("word")
	if err != nil {
		return err
	}

	state, err := flow.OpenYSONState[counterState](rt, "words", msg)
	if err != nil {
		return err
	}
	fresh := state.Empty()
	stored := state.Value()
	if fresh {
		stored.Word = word
	}
	stored.Count++

	b, err := rt.MessageBuilder("counts")
	if err != nil {
		return err
	}
	count, err := b.Set("word", word).Set("count", stored.Count).Finish()
	if err != nil {
		return err
	}
	out.AddMessage(count)

	return nil
}

func counterHarness(tb testing.TB) *Harness {
	return New(tb, flow.NewRowComputation("counter", counter{}), Options{
		Streams: map[string]flow.Schema{
			"words":  wordSchema,
			"counts": countSchema,
		},
		KeySchema:      wordSchema,
		InternalStates: []string{"words"},
	})
}

func TestHarnessRunsARowComputationPerMessage(t *testing.T) {
	h := counterHarness(t)
	key := h.Key(Row{"word": "hello"})

	r := h.Process(
		h.KeyedMessage("words", key, Row{"word": "hello"}),
		h.KeyedMessage("words", key, Row{"word": "hello"}),
	)

	require.Len(t, r.Groups(), 2)
	require.Equal(t, []Row{
		{"word": "hello", "count": int64(1)},
		{"word": "hello", "count": int64(2)},
	}, r.Rows())
	require.Equal(t, []bool{true, true}, r.Distribute())
}

func TestHarnessAttributesOutputToItsInput(t *testing.T) {
	h := counterHarness(t)
	key := h.Key(Row{"word": "hello"})
	msg := h.KeyedMessage("words", key, Row{"word": "hello"})

	r := h.Process(msg)

	require.Len(t, r.Groups(), 1)
	require.Equal(t, []string{msg.ID}, r.Groups()[0].ParentIDs)
}

func TestHarnessKeepsStateOfDifferentKeysApart(t *testing.T) {
	h := counterHarness(t)
	foo := h.Key(Row{"word": "foo"})
	bar := h.Key(Row{"word": "bar"})

	r := h.Process(
		h.KeyedMessage("words", foo, Row{"word": "foo"}),
		h.KeyedMessage("words", bar, Row{"word": "bar"}),
		h.KeyedMessage("words", foo, Row{"word": "foo"}),
	)

	var state counterState
	require.True(t, r.InternalStateYSON("words", foo, &state))
	require.Equal(t, counterState{Word: "foo", Count: 2}, state)

	require.True(t, r.InternalStateYSON("words", bar, &state))
	require.Equal(t, counterState{Word: "bar", Count: 1}, state)

	require.Equal(t, 2, r.InternalStateLen("words"))
	require.True(t, r.InternalStateWritten("words"))
}

func TestHarnessReadsPrepopulatedInternalState(t *testing.T) {
	h := counterHarness(t)
	key := h.Key(Row{"word": "hello"})
	h.PutInternalStateYSON("words", key, counterState{Word: "hello", Count: 41})

	r := h.Process(h.KeyedMessage("words", key, Row{"word": "hello"}))

	var state counterState
	require.True(t, r.InternalStateYSON("words", key, &state))
	require.Equal(t, int64(42), state.Count)
}

func TestHarnessCarriesStateFromOneRunToTheNext(t *testing.T) {
	h := counterHarness(t)
	key := h.Key(Row{"word": "hello"})

	var last *Response
	for range 3 {
		last = h.Process(h.KeyedMessage("words", key, Row{"word": "hello"}))
	}

	var state counterState
	require.True(t, last.InternalStateYSON("words", key, &state))
	require.Equal(t, int64(3), state.Count)
}

func TestHarnessKeysAreCompared(t *testing.T) {
	h := counterHarness(t)
	h.PutInternalStateYSON("words", h.Key(Row{"word": "hello"}), counterState{Count: 7})

	r := h.Process(h.KeyedMessage("words", h.Key(Row{"word": "hello"}), Row{"word": "hello"}))

	var state counterState
	require.True(t, r.InternalStateYSON("words", h.Key(Row{"word": "hello"}), &state))
	require.Equal(t, int64(8), state.Count)
}

type eraser struct {
	counter
}

func (eraser) OnTimer(_ context.Context, rt flow.Runtime, timer flow.Timer, _ flow.OutputCollector) error {
	state, err := flow.OpenRawState(rt, "words", timer)
	if err != nil {
		return err
	}
	return state.Clear()
}

func TestHarnessReportsClearedInternalState(t *testing.T) {
	h := New(t, flow.NewRowComputation("eraser", eraser{}), Options{
		Streams:        map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema:      wordSchema,
		InternalStates: []string{"words"},
	})
	key := h.Key(Row{"word": "hello"})
	other := h.Key(Row{"word": "world"})
	h.PutInternalStateYSON("words", key, counterState{Count: 1})
	h.PutInternalStateYSON("words", other, counterState{Count: 2})
	h.PutInternalStateYSON("words", other, counterState{Count: 7})

	r := h.Process(h.Timer(key, 100))

	_, ok := r.InternalStateRaw("words", key)
	require.False(t, ok)
	require.True(t, r.InternalStateReset("words", key))

	hello := h.KeyedMessage("words", key, Row{"word": "hello"})
	world := h.KeyedMessage("words", other, Row{"word": "world"})
	require.Equal(t, []Row{
		{"word": "hello", "count": int64(1)},
		{"word": "world", "count": int64(8)},
	}, h.Process(hello, world).Rows())
	require.Equal(t, []Row{
		{"word": "world", "count": int64(9)},
		{"word": "hello", "count": int64(2)},
	}, h.Process(world, hello).Rows())
}

type timerRecorder struct {
	counter

	fired []flow.Timer
}

func (r *timerRecorder) OnTimer(_ context.Context, _ flow.Runtime, timer flow.Timer, _ flow.OutputCollector) error {
	r.fired = append(r.fired, timer)
	return nil
}

func TestHarnessDeliversATimerOfANamedStream(t *testing.T) {
	recorder := &timerRecorder{}
	h := New(t, flow.NewRowComputation("recorder", recorder), Options{
		Streams:   map[string]flow.Schema{"words": wordSchema},
		KeySchema: wordSchema,
	})
	key := h.Key(Row{"word": "hello"})

	unnamed := h.Timer(key, 100)
	named := h.Timer(key, 200)
	named.StreamID = "hourly"

	h.Process(unnamed, named)

	require.Len(t, recorder.fired, 2)
	require.Empty(t, recorder.fired[0].StreamID)
	require.Equal(t, uint64(100), recorder.fired[0].TriggerTimestamp)
	require.Equal(t, "hourly", recorder.fired[1].StreamID)
	require.Equal(t, key, recorder.fired[1].Key)
}

type visitTimer struct {
	counter
}

func (visitTimer) OnVisit(_ context.Context, _ flow.Runtime, _ flow.Visit, out flow.OutputCollector) error {
	out.AddTimer(flow.TimerRequest{TriggerTimestamp: 500})
	return nil
}

func TestHarnessDeliversVisitsAndCollectsTimers(t *testing.T) {
	h := New(t, flow.NewRowComputation("visitor", visitTimer{}), Options{
		Streams:        map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema:      wordSchema,
		InternalStates: []string{"words"},
	})

	r := h.Process(h.Visit(h.Key(Row{"word": "hello"})))

	require.Empty(t, r.Messages())
	require.Equal(t, []flow.TimerRequest{{TriggerTimestamp: 500}}, r.Timers())
}

type batchSummer struct{}

func (batchSummer) OnMessages(_ context.Context, rt flow.Runtime, msgs []flow.ExtendedMessage, out flow.OutputCollector) error {
	b, err := rt.MessageBuilder("counts")
	if err != nil {
		return err
	}
	msg, err := b.Set("word", "batch").Set("count", int64(len(msgs))).Finish()
	if err != nil {
		return err
	}
	out.AddMessage(msg)
	return nil
}

func TestHarnessRunsABatchComputationOnce(t *testing.T) {
	h := New(t, flow.NewBatchComputation("summer", batchSummer{}), Options{
		Streams:   map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema: wordSchema,
	})
	key := h.Key(Row{"word": "hello"})

	r := h.Process(
		h.KeyedMessage("words", key, Row{"word": "a"}),
		h.KeyedMessage("words", key, Row{"word": "b"}),
	)

	require.Len(t, r.Groups(), 1)
	require.Equal(t, []Row{{"word": "batch", "count": int64(2)}}, r.Rows())
}

func swiftMapHarness(tb testing.TB, parameters map[string]any) *Harness {
	return New(tb, flow.NewBatchComputation("summer", batchSummer{}), Options{
		Streams:    map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema:  wordSchema,
		Parameters: parameters,
		SwiftMap:   true,
	})
}

func TestHarnessRejectsAMergedGroupUnderSwiftMapHostingWithoutTheFlag(t *testing.T) {
	h := swiftMapHarness(t, nil)
	key := h.Key(Row{"word": "hello"})

	err := h.ProcessError(
		h.KeyedMessage("words", key, Row{"word": "a"}),
		h.KeyedMessage("words", key, Row{"word": "b"}),
	)

	require.ErrorContains(t, err, "allow_batching_with_relaxed_guarantees")
}

func TestHarnessAllowsAMergedGroupWhenBatchingIsAllowed(t *testing.T) {
	h := swiftMapHarness(t, map[string]any{"allow_batching_with_relaxed_guarantees": true})
	key := h.Key(Row{"word": "hello"})

	r := h.Process(
		h.KeyedMessage("words", key, Row{"word": "a"}),
		h.KeyedMessage("words", key, Row{"word": "b"}),
	)

	require.Len(t, r.Groups(), 1)
	require.Equal(t, []Row{{"word": "batch", "count": int64(2)}}, r.Rows())
}

func TestHarnessAllowsASingleParentGroupUnderSwiftMapHosting(t *testing.T) {
	h := swiftMapHarness(t, nil)
	key := h.Key(Row{"word": "hello"})

	r := h.Process(h.KeyedMessage("words", key, Row{"word": "a"}))

	require.Len(t, r.Groups(), 1)
}

func TestHarnessRejectsTimersUnderSwiftMapHosting(t *testing.T) {
	h := swiftMapHarness(t, nil)

	err := h.ProcessError(h.Timer(h.Key(Row{"word": "hello"}), 100))

	require.ErrorContains(t, err, "only messages")
}

type orphanOutput struct{}

func (orphanOutput) OnMessages(_ context.Context, rt flow.Runtime, _ []flow.ExtendedMessage, out flow.OutputCollector) error {
	b, err := rt.MessageBuilder("counts")
	if err != nil {
		return err
	}
	msg, err := b.Set("word", "orphan").Finish()
	if err != nil {
		return err
	}
	out.WithParentIDs().AddMessage(msg)
	return nil
}

func TestHarnessRejectsAParentlessGroupUnderSwiftMapHosting(t *testing.T) {
	h := New(t, flow.NewBatchComputation("orphan", orphanOutput{}), Options{
		Streams:   map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema: wordSchema,
		SwiftMap:  true,
	})

	err := h.ProcessError(h.Message("words", Row{"word": "hello"}))

	require.ErrorContains(t, err, "at least one parent")
}

type timerEmitter struct{}

func (timerEmitter) OnMessage(context.Context, flow.Runtime, flow.ExtendedMessage, flow.OutputCollector) error {
	return nil
}

func (timerEmitter) OnTimer(_ context.Context, rt flow.Runtime, _ flow.Timer, out flow.OutputCollector) error {
	b, err := rt.MessageBuilder("counts")
	if err != nil {
		return err
	}
	msg, err := b.Set("word", "tick").Finish()
	if err != nil {
		return err
	}
	out.AddMessage(msg)
	return nil
}

func TestHarnessExemptsTimerParentGroupsOutsideSwiftMapHosting(t *testing.T) {
	h := New(t, flow.NewRowComputation("ticker", timerEmitter{}), Options{
		Streams:   map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
		KeySchema: wordSchema,
	})
	timer := h.Timer(h.Key(Row{"word": "hello"}), 100)

	r := h.Process(timer)

	require.Len(t, r.Groups(), 1)
	require.Equal(t, []string{timer.ID}, r.Groups()[0].ParentIDs)
}

type filter struct {
	keep string
}

func (f filter) OnMessage(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, out flow.OutputCollector) error {
	word, err := msg.Payload.String("word")
	if err != nil {
		return err
	}
	b, err := rt.MessageBuilder("counts")
	if err != nil {
		return err
	}
	passed, err := b.Set("word", word).Finish()
	if err != nil {
		return err
	}
	if word == f.keep {
		out.AddMessage(passed)
	} else {
		out.AddUndistributedMessage(passed)
	}
	return nil
}

func TestHarnessReportsDistributeFlags(t *testing.T) {
	h := New(t, flow.NewRowSourceComputation("filter", filter{keep: "yes"}), Options{
		Streams: map[string]flow.Schema{"words": wordSchema, "counts": countSchema},
	})

	r := h.Process(
		h.Message("words", Row{"word": "yes"}),
		h.Message("words", Row{"word": "no"}),
	)

	require.Equal(t, []bool{true, false}, r.Distribute())
}

func TestHarnessReadsParametersAndWatermarks(t *testing.T) {
	var (
		static, dynamic int
		watermark       uint64
		systemWatermark uint64
		minWatermark    uint64
	)
	computation := flow.NewRowComputation("params", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, _ flow.ExtendedMessage, _ flow.OutputCollector) error {
			if err := rt.Parameters().Get("window", &static); err != nil {
				return err
			}
			if err := rt.DynamicParameters().Get("window", &dynamic); err != nil {
				return err
			}
			watermark, _ = rt.Watermark("words")
			systemWatermark, _ = rt.SystemWatermark("words")
			minWatermark = rt.MinWatermark()
			return nil
		}))

	h := New(t, computation, Options{
		Streams:           map[string]flow.Schema{"words": wordSchema},
		Parameters:        map[string]any{"window": 100},
		DynamicParameters: map[string]any{"window": 200},
	})
	h.SetWatermark("words", 42)
	h.SetSystemWatermark("words", 43)

	h.Process(h.Message("words", Row{"word": "hello"}))

	require.Equal(t, 100, static)
	require.Equal(t, 200, dynamic)
	require.Equal(t, uint64(42), watermark)
	require.Equal(t, uint64(43), systemWatermark)
	require.Equal(t, uint64(42), minWatermark)
}

func TestHarnessTakesMinWatermarkOverInputStreams(t *testing.T) {
	var minWatermark uint64
	computation := flow.NewRowComputation("min", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, _ flow.ExtendedMessage, _ flow.OutputCollector) error {
			minWatermark = rt.MinWatermark()
			return nil
		}))

	h := New(t, computation, Options{
		Streams:      map[string]flow.Schema{"words": wordSchema, "timers": wordSchema},
		InputStreams: []string{"words"},
	})
	h.SetWatermark("words", 42)
	h.SetWatermark("timers", 7)

	h.Process(h.Message("words", Row{"word": "hello"}))

	require.Equal(t, uint64(42), minWatermark)
}

func TestHarnessMinWatermarkIsInfiniteWithoutInputStreams(t *testing.T) {
	var minWatermark uint64
	computation := flow.NewRowSourceComputation("source", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, _ flow.ExtendedMessage, _ flow.OutputCollector) error {
			minWatermark = rt.MinWatermark()
			return nil
		}))

	h := New(t, computation, Options{
		Streams:      map[string]flow.Schema{"words": wordSchema},
		InputStreams: []string{},
	})
	h.SetWatermark("words", 42)

	h.Process(h.Message("words", Row{"word": "hello"}))

	require.Equal(t, uint64(math.MaxUint64), minWatermark)
}

func TestHarnessRejectsUnknownInputStream(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		New(tb, flow.NewRowComputation("failing", failing{}), Options{
			Streams:      map[string]flow.Schema{"words": wordSchema},
			InputStreams: []string{"clicks"},
		})
	})
	require.Contains(t, reported, `input stream "clicks" is not in Streams`)
}

type stubResource struct{}

func (stubResource) Load(context.Context, *flow.ResourceContext) error { return nil }

func TestHarnessHandsResourcesToUserCode(t *testing.T) {
	view := stubResource{}
	var observed flow.Resource
	var missingErr error
	computation := flow.NewRowComputation("reader", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, _ flow.ExtendedMessage, _ flow.OutputCollector) error {
			var err error
			if observed, err = rt.GetResource("view"); err != nil {
				return err
			}
			_, missingErr = rt.GetResource("absent")
			return nil
		}))

	h := New(t, computation, Options{
		Streams:   map[string]flow.Schema{"words": wordSchema},
		Resources: map[string]flow.Resource{"view": view},
	})

	h.Process(h.Message("words", Row{"word": "hello"}))

	require.Equal(t, view, observed)
	require.ErrorIs(t, missingErr, flow.ErrResourceNotAvailable)
}

func TestUseResourceTypesTheLookup(t *testing.T) {
	type dictionary interface {
		flow.Resource
		Lookup(string) string
	}
	var typed stubResource
	var typedErr, wrongTypeErr, interfaceErr, missingErr error
	computation := flow.NewRowComputation("reader", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, _ flow.ExtendedMessage, _ flow.OutputCollector) error {
			typed, typedErr = flow.UseResource[stubResource](rt, "view")
			_, wrongTypeErr = flow.UseResource[*otherResource](rt, "view")
			_, interfaceErr = flow.UseResource[dictionary](rt, "view")
			_, missingErr = flow.UseResource[stubResource](rt, "absent")
			return nil
		}))

	h := New(t, computation, Options{
		Streams:   map[string]flow.Schema{"words": wordSchema},
		Resources: map[string]flow.Resource{"view": stubResource{}},
	})

	h.Process(h.Message("words", Row{"word": "hello"}))

	require.NoError(t, typedErr)
	require.Equal(t, stubResource{}, typed)
	// A wrong binding names the alias and both types instead of panicking.
	require.ErrorContains(t, wrongTypeErr, `"view"`)
	require.ErrorContains(t, wrongTypeErr, "stubResource")
	require.ErrorContains(t, wrongTypeErr, "want *flowtest.otherResource")
	require.ErrorContains(t, interfaceErr, "want flowtest.dictionary")
	require.ErrorIs(t, missingErr, flow.ErrResourceNotAvailable)
}

type otherResource struct{ stubResource }

type failing struct{}

func (failing) OnMessage(context.Context, flow.Runtime, flow.ExtendedMessage, flow.OutputCollector) error {
	return fmt.Errorf("payload is not what it should be")
}

func TestHarnessReturnsTheErrorAComputationFailedWith(t *testing.T) {
	h := New(t, flow.NewRowComputation("failing", failing{}), Options{
		Streams: map[string]flow.Schema{"words": wordSchema},
	})

	err := h.ProcessError(h.Message("words", Row{"word": "hello"}))
	require.ErrorContains(t, err, "payload is not what it should be")
}

func TestHarnessFailsTheTestOnAFailedComputation(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		h := New(tb, flow.NewRowComputation("failing", failing{}), Options{
			Streams: map[string]flow.Schema{"words": wordSchema},
		})
		h.Process(h.Message("words", Row{"word": "hello"}))
	})
	require.Contains(t, reported, "payload is not what it should be")
}

func TestHarnessFailsWhenAComputationDoesNot(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		h := counterHarness(tb)
		key := h.Key(Row{"word": "hello"})
		_ = h.ProcessError(h.KeyedMessage("words", key, Row{"word": "hello"}))
	})
	require.Contains(t, reported, "without an error")
}

type undeclaredOutput struct{}

func (undeclaredOutput) OnMessage(_ context.Context, _ flow.Runtime, _ flow.ExtendedMessage, out flow.OutputCollector) error {
	out.AddMessage(flow.Message{Meta: flow.Meta{StreamID: "elsewhere"}})
	return nil
}

func TestHarnessRefusesOutputOnAnUndeclaredStream(t *testing.T) {
	h := New(t, flow.NewRowComputation("stray", undeclaredOutput{}), Options{
		Streams: map[string]flow.Schema{"words": wordSchema},
	})

	err := h.ProcessError(h.Message("words", Row{"word": "hello"}))
	require.ErrorIs(t, err, flow.ErrUnknownStream)
}

type blanker struct{}

func (blanker) OnMessage(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, _ flow.OutputCollector) error {
	state, err := flow.OpenRawState(rt, "words", msg)
	if err != nil {
		return err
	}
	return state.Set(nil)
}

func TestHarnessClearsAStateWrittenAsEmptyBytes(t *testing.T) {
	h := New(t, flow.NewRowComputation("blanker", blanker{}), Options{
		Streams:        map[string]flow.Schema{"words": wordSchema},
		KeySchema:      wordSchema,
		InternalStates: []string{"words"},
	})

	key := h.Key(Row{"word": "hello"})
	h.PutInternalState("words", key, []byte("stored"))

	response := h.Process(h.KeyedMessage("words", key, Row{"word": "hello"}))
	require.True(t, response.InternalStateReset("words", key))

	_, ok := response.InternalStateRaw("words", key)
	require.False(t, ok)
}

func TestHarnessFailsOnAnUnknownStream(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		counterHarness(tb).Message("nowhere", Row{"word": "hello"})
	})
	require.Contains(t, reported, `unknown stream "nowhere"`)
}

func TestHarnessFailsOnAnUnknownColumn(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		counterHarness(tb).Message("words", Row{"nonesuch": "hello"})
	})
	require.Contains(t, reported, "column not found")
}

func TestHarnessFailsOnAnUndeclaredState(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		h := counterHarness(tb)
		h.PutInternalState("nonesuch", h.Key(Row{"word": "hello"}), []byte("x"))
	})
	require.Contains(t, reported, "undeclared state")
}

func TestHarnessFailsOnAnUnknownWatermarkStream(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		counterHarness(tb).SetWatermark("nowhere", 1)
	})
	require.Contains(t, reported, `unknown stream "nowhere"`)
}

func TestHarnessFailsOnAnUnknownSystemWatermarkStream(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		counterHarness(tb).SetSystemWatermark("nowhere", 1)
	})
	require.Contains(t, reported, `unknown stream "nowhere"`)
}

func TestHarnessFailsOnAnInputThatIsNeitherMessageTimerNorVisit(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		counterHarness(tb).Process(strayInput{})
	})
	require.Contains(t, reported, "want a message, a timer or a visit")
}

type strayInput struct{}

func (strayInput) PartitionKey() flow.Payload { return flow.Payload{} }

func TestSchemaBuildsColumnsInOrder(t *testing.T) {
	s := Schema("word:string", "count:int64", "ratio:double")

	require.Equal(t, 3, s.Len())
	name, ok := s.ColumnName(1)
	require.True(t, ok)
	require.Equal(t, "count", name)

	id, ok := s.FindColumn("ratio")
	require.True(t, ok)
	require.Equal(t, 2, id)
}

func TestSchemaResolvesTypeNamesThroughTheSchemaPackage(t *testing.T) {
	columns := Schema("flag:bool", "blob:yson", "id:uuid").Table().Columns

	require.Equal(t, schema.TypeBoolean, columns[0].Type)
	require.Equal(t, schema.TypeAny, columns[1].Type)
	require.Equal(t, schema.Type("uuid"), columns[2].Type)
}

func TestSchemaPanicsOnAMalformedColumn(t *testing.T) {
	require.PanicsWithValue(t, `flowtest: column "word" is not spelled name:type`, func() {
		Schema("word")
	})
}

func TestSchemaPanicsOnAnUnknownType(t *testing.T) {
	require.PanicsWithValue(t, `flowtest: column "word:varchar": unknown type "varchar"`, func() {
		Schema("word:varchar")
	})
}

type wordRow struct {
	Word  string `yson:"word"`
	Count int64  `yson:"count"`
}

func TestSchemaOfTakesColumnsFromTheStructTags(t *testing.T) {
	columns := SchemaOf(wordRow{}).Table().Columns

	require.Len(t, columns, 2)
	require.Equal(t, "word", columns[0].Name)
	require.Equal(t, schema.TypeString, columns[0].Type)
	require.Equal(t, "count", columns[1].Name)
	require.Equal(t, schema.TypeInt64, columns[1].Type)
}

func TestSchemaOfRoundTripsTheStructItWasBuiltFrom(t *testing.T) {
	written := wordRow{Word: "hello", Count: 2}

	p, err := flow.NewPayloadBuilder(SchemaOf(wordRow{})).SetStruct(written).Finish()
	require.NoError(t, err)

	var read wordRow
	require.NoError(t, p.ConvertTo(&read))
	require.Equal(t, written, read)
}

func TestSchemaOfPanicsOnAValueThatIsNotAStruct(t *testing.T) {
	require.Panics(t, func() { SchemaOf(42) })
}

func TestToRowDecodesEveryValueKind(t *testing.T) {
	s := Schema("text:string", "n:int64", "u:uint64", "ratio:double", "flag:boolean", "blob:any")
	p, err := flow.NewPayloadBuilder(s).
		Set("text", "hello").
		Set("n", int64(-1)).
		Set("u", uint64(2)).
		Set("ratio", 0.5).
		Set("flag", true).
		Set("blob", map[string]any{"a": int64(1)}).
		Finish()
	require.NoError(t, err)

	row := ToRow(p)

	require.Equal(t, "hello", row["text"])
	require.Equal(t, int64(-1), row["n"])
	require.Equal(t, uint64(2), row["u"])
	require.InDelta(t, 0.5, row["ratio"], 1e-9)
	require.Equal(t, true, row["flag"])
	require.IsType(t, []byte(nil), row["blob"])
}

func TestToRowSkipsNullCells(t *testing.T) {
	p, err := flow.NewPayloadBuilder(countSchema).Set("word", "hello").Finish()
	require.NoError(t, err)

	require.Equal(t, Row{"word": "hello"}, ToRow(p))
}

type labeler struct{}

func (l labeler) OnMessage(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, out flow.OutputCollector) error {
	word, err := msg.Payload.String("word")
	if err != nil {
		return err
	}
	return l.label(rt, msg, word, out)
}

func (l labeler) OnTimer(_ context.Context, rt flow.Runtime, timer flow.Timer, out flow.OutputCollector) error {
	word, err := timer.Key.String("word")
	if err != nil {
		return err
	}
	return l.label(rt, timer, word, out)
}

func (l labeler) OnVisit(_ context.Context, rt flow.Runtime, visit flow.Visit, out flow.OutputCollector) error {
	word, err := visit.Key.String("word")
	if err != nil {
		return err
	}
	return l.label(rt, visit, word, out)
}

func (labeler) label(rt flow.Runtime, input flow.Input, word string, out flow.OutputCollector) error {
	label, err := joinedString(rt, "/word-metadata", input, "label")
	if err != nil {
		return err
	}
	plan, err := joinedString(rt, "/plan", input, "plan")
	if err != nil {
		return err
	}

	b, err := rt.MessageBuilder("labeled")
	if err != nil {
		return err
	}
	labeled, err := b.Set("word", word).Set("label", label).Set("plan", plan).Finish()
	if err != nil {
		return err
	}
	out.AddMessage(labeled)
	return nil
}

// joinedString returns the column of the row a joined state holds for an input, and "<none>"
// where it holds none — including where the run read no row of that state at all.
func joinedString(rt flow.Runtime, name string, input flow.Input, column string) (string, error) {
	joined, err := flow.OpenJoinedExternalState(rt, name, input)
	if errors.Is(err, flow.ErrStateNotRead) {
		return "<none>", nil
	}
	if err != nil {
		return "", err
	}

	row, ok := joined.Get()
	if !ok {
		return "<none>", nil
	}
	return row.String(column)
}

// The joiners of tests/companion/all_states_cpp: "/word-metadata" is keyed on a hash of the join
// column, and that hash is an expression no companion can evaluate. "/plan" declares no override
// and is addressed by the computation's own key.
func labelerHarnessKeyedBy(tb testing.TB, keySchema flow.Schema) *Harness {
	return New(tb, flow.NewRowComputation("labeler", labeler{}), Options{
		Streams: map[string]flow.Schema{
			"words":   Schema("word:string", "count:int64"),
			"labeled": Schema("word:string", "label:string", "plan:string"),
		},
		KeySchema: keySchema,
		JoinedExternalStates: map[string]flow.Schema{
			"/word-metadata": Schema("label:string"),
			"/plan":          Schema("plan:string"),
		},
		JoinerKeySchemas: map[string]flow.Schema{
			"/word-metadata": JoinerKeySchema(
				"hash uint64 required expression farm_hash(word)",
				"word string required",
			),
		},
	})
}

// Grouping by "count" leaves the override key out of reach of the input's own key.
func labelerHarness(tb testing.TB) *Harness {
	return labelerHarnessKeyedBy(tb, Schema("count:int64"))
}

func labelerMessage(h *Harness, word string, count int64) flow.ExtendedMessage {
	return h.KeyedMessage("words", h.Key(Row{"count": count}), Row{"word": word, "count": count})
}

func TestHarnessDeduplicatesKeysAfterProjection(t *testing.T) {
	h := labelerHarness(t)
	first := labelerMessage(h, "z", 2)
	second := labelerMessage(h, "a", 2)
	third := labelerMessage(h, "z", 1)
	timer := h.Timer(h.Key(Row{"count": 4}), 100)
	visit := h.Visit(h.Key(Row{"count": 3}))
	batch := flow.Batch{
		Messages: []flow.ExtendedMessage{first, second, third},
		Timers:   []flow.Timer{timer},
		Visits:   []flow.Visit{visit, visit},
	}

	keys := h.batchKeys(batch, nil)
	require.Equal(t, []flow.Payload{first.Key, third.Key, timer.Key, visit.Key}, keys)

	override, ok := h.job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	var rows []Row
	for _, key := range h.batchKeys(batch, &override) {
		rows = append(rows, ToRow(key))
	}
	require.Equal(t, []Row{{"word": "z"}, {"word": "a"}, {"count": int64(3)}}, rows)
}

func TestHarnessResolvesAJoinedStateByItsKeySchemaOverride(t *testing.T) {
	h := labelerHarness(t)
	h.PutJoinedExternalState("/word-metadata", h.JoinerKey("/word-metadata", Row{"word": "hello"}), Row{"label": "greeting"})
	h.PutJoinedExternalState("/plan", h.Key(Row{"count": int64(3)}), Row{"plan": "gold"})

	r := h.Process(labelerMessage(h, "hello", 3))

	require.Equal(t, []Row{{"word": "hello", "label": "greeting", "plan": "gold"}}, r.Rows())
}

func TestHarnessMatchesCompositeJoinKeysAcrossEncodings(t *testing.T) {
	const name = "/profiles"
	ids := flow.NewSchema(schema.Schema{Columns: []schema.Column{
		{Name: "ids", ComplexType: schema.List{Item: schema.TypeInt64}},
	}})
	computation := flow.NewRowComputation("lookup", flow.RowFunc(
		func(_ context.Context, rt flow.Runtime, msg flow.ExtendedMessage, _ flow.OutputCollector) error {
			label, err := joinedString(rt, name, msg, "label")
			require.NoError(t, err)
			require.Equal(t, "hit", label)
			return nil
		}))
	h := New(t, computation, Options{
		Streams:              map[string]flow.Schema{"in": ids},
		KeySchema:            Schema("bucket:int64"),
		JoinedExternalStates: map[string]flow.Schema{name: Schema("label:string")},
		JoinerKeySchemas:     map[string]flow.Schema{name: ids},
	})
	key := h.JoinerKey(name, Row{"ids": []byte("[1;]")})
	h.PutJoinedExternalState(name, key, Row{"label": "hit"})
	group := h.Key(Row{"bucket": int64(1)})
	result := h.Process(
		h.KeyedMessage("in", group, Row{"ids": []int64{1}}),
		h.KeyedMessage("in", group, Row{"ids": []byte("[1;]")}),
	)
	require.Equal(t, Row{"label": "hit"}, result.JoinedExternalStateRow(name, key))
}

func TestHarnessIgnoresTheExpressionColumnOfAKeySchemaOverride(t *testing.T) {
	h := labelerHarness(t)
	// The worker fills the hash in; a message it is not resolvable from still addresses the state.
	key := h.JoinerKey("/word-metadata", Row{"hash": uint64(42), "word": "hello"})
	h.PutJoinedExternalState("/word-metadata", key, Row{"label": "greeting"})
	h.PutJoinedExternalState("/plan", h.Key(Row{"count": int64(3)}), Row{"plan": "gold"})

	r := h.Process(labelerMessage(h, "hello", 3))

	require.Equal(t, []Row{{"word": "hello", "label": "greeting", "plan": "gold"}}, r.Rows())
	require.Equal(t, Row{"label": "greeting"}, r.JoinedExternalStateRow("/word-metadata", key))
}

func TestHarnessMissesAJoinedStateTheOverrideKeyDoesNotName(t *testing.T) {
	h := labelerHarness(t)
	h.PutJoinedExternalState("/word-metadata", h.JoinerKey("/word-metadata", Row{"word": "hello"}), Row{"label": "greeting"})
	h.PutJoinedExternalState("/plan", h.Key(Row{"count": int64(3)}), Row{"plan": "gold"})
	h.PutJoinedExternalState("/plan", h.Key(Row{"count": int64(5)}), Row{"plan": "silver"})

	r := h.Process(labelerMessage(h, "hello", 3), labelerMessage(h, "bye", 5))

	// "bye" shares no override key with the stored state; its own key still resolves "/plan".
	require.Equal(t, []Row{
		{"word": "hello", "label": "greeting", "plan": "gold"},
		{"word": "bye", "label": "<none>", "plan": "silver"},
	}, r.Rows())
}

func TestHarnessResolvesAJoinerWithoutAnOverrideByTheInputKey(t *testing.T) {
	h := labelerHarness(t)
	h.PutJoinedExternalState("/word-metadata", h.JoinerKey("/word-metadata", Row{"word": "hello"}), Row{"label": "greeting"})
	h.PutJoinedExternalState("/plan", h.Key(Row{"count": int64(3)}), Row{"plan": "gold"})

	// Same word, another key: "/plan" misses where "/word-metadata" still hits.
	r := h.Process(labelerMessage(h, "hello", 3), labelerMessage(h, "hello", 7))

	require.Equal(t, []Row{
		{"word": "hello", "label": "greeting", "plan": "gold"},
		{"word": "hello", "label": "greeting", "plan": "<none>"},
	}, r.Rows())
}

func TestHarnessResolvesAnOverrideForATimerFromItsKey(t *testing.T) {
	// Grouping by "word" is what brings the override key within reach of an input with no payload;
	// the extra "count" column keeps the input's own key a layout of its own.
	h := labelerHarnessKeyedBy(t, Schema("word:string", "count:int64"))
	h.PutJoinedExternalState("/word-metadata", h.JoinerKey("/word-metadata", Row{"word": "hello"}), Row{"label": "greeting"})
	key := h.Key(Row{"word": "hello", "count": int64(3)})

	r := h.Process(h.Timer(key, 100))

	require.Equal(t, []Row{
		{"word": "hello", "label": "greeting", "plan": "<none>"},
	}, r.Rows())
}

// A visit already carries the bucket key, which the worker inserts verbatim rather than projecting
// onto the override, so the harness must not project it either. The spec rejects a key-visitor
// stream feeding an override joiner, so this cannot arise in production; the test pins the parity.
func TestHarnessDoesNotProjectAVisitOntoAnOverride(t *testing.T) {
	h := labelerHarnessKeyedBy(t, Schema("word:string", "count:int64"))
	h.PutJoinedExternalState("/word-metadata", h.JoinerKey("/word-metadata", Row{"word": "hello"}), Row{"label": "greeting"})

	r := h.Process(h.Visit(h.Key(Row{"word": "hello", "count": int64(3)})))

	require.Equal(t, []Row{
		{"word": "hello", "label": "<none>", "plan": "<none>"},
	}, r.Rows())
}

func TestSameColumns(t *testing.T) {
	s := Schema("one:string", "two:string")
	require.True(t, sameColumns(Schema(), Schema()))
	require.True(t, sameColumns(s, Schema("one:int64", "two:string")))
	require.False(t, sameColumns(s, Schema("two:string", "one:string")))
	require.False(t, sameColumns(s, Schema("one:string", "three:string")))
	require.False(t, sameColumns(s, Schema("one:string")))
}

func BenchmarkSameColumns(b *testing.B) {
	columns := make([]string, 64)
	for i := range columns {
		columns[i] = fmt.Sprintf("column%d:string", i)
	}
	left, right := Schema(columns...), Schema(columns...)

	b.ReportAllocs()
	for b.Loop() {
		sameColumns(left, right)
	}
}

func TestHarnessRefusesAJoinedStateKeyedByTheComputationKey(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		h := labelerHarness(tb)
		h.PutJoinedExternalState("/word-metadata", h.Key(Row{"count": int64(3)}), Row{"label": "greeting"})
	})
	require.Contains(t, reported, "build the key with JoinerKey")
}

// A computation key of the same arity as the override would pass an arity-only guard and be
// rebound positionally, indexing the state under a column the caller never named.
func TestHarnessRefusesAJoinedStateKeyedByASameArityComputationKey(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		h := labelerHarnessKeyedBy(tb, Schema("id:uint64", "name:string"))
		h.PutJoinedExternalState(
			"/word-metadata",
			h.Key(Row{"id": uint64(7), "name": "hello"}),
			Row{"label": "greeting"},
		)
	})
	require.Contains(t, reported, "build the key with JoinerKey")
}

func TestHarnessRefusesAnOverrideOfComputedColumnsOnly(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		New(tb, flow.NewRowComputation("labeler", labeler{}), Options{
			Streams:              map[string]flow.Schema{"words": Schema("word:string")},
			KeySchema:            Schema("count:int64"),
			JoinedExternalStates: map[string]flow.Schema{"/word-metadata": Schema("label:string")},
			JoinerKeySchemas: map[string]flow.Schema{
				"/word-metadata": JoinerKeySchema("hash uint64 expression farm_hash(word)"),
			},
		})
	})
	require.Contains(t, reported, "no column an expression does not compute")
}

func TestHarnessRefusesAJoinerKeyOfAStateWithoutAnOverride(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		labelerHarness(tb).JoinerKey("/plan", Row{"count": int64(3)})
	})
	require.Contains(t, reported, `"/plan" declares no key schema override`)
}

func TestHarnessRefusesAnOverrideOfAnUndeclaredJoinedState(t *testing.T) {
	reported := failure(t, func(tb testing.TB) {
		New(tb, flow.NewRowComputation("labeler", labeler{}), Options{
			Streams:          map[string]flow.Schema{"words": Schema("word:string")},
			KeySchema:        Schema("count:int64"),
			JoinerKeySchemas: map[string]flow.Schema{"/word-metadata": JoinerKeySchema("word string")},
		})
	})
	require.Contains(t, reported, `undeclared joined external state "/word-metadata"`)
}

func TestJoinerKeySchemaParsesColumnModifiers(t *testing.T) {
	columns := JoinerKeySchema(
		"hash uint64 required expression farm_hash(word, 1)",
		"word string required",
		"tag string",
	).Columns()

	require.Equal(t, []schema.Column{
		{Name: "hash", Type: schema.TypeUint64, Required: true, Expression: "farm_hash(word, 1)"},
		{Name: "word", Type: schema.TypeBytes, Required: true},
		{Name: "tag", Type: schema.TypeBytes},
	}, columns)
}

func TestJoinerKeySchemaPanicsOnAnUnparsableColumn(t *testing.T) {
	require.Panics(t, func() { JoinerKeySchema("word") })
	require.Panics(t, func() { JoinerKeySchema("word string sorted") })
	require.Panics(t, func() { JoinerKeySchema("word string expression") })
}
