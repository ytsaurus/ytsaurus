package flow

import (
	"context"
	"iter"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/yson"
)

type windowState struct {
	Count int64  `yson:"count"`
	Label string `yson:"label"`
}

func testRuntime(t *testing.T) *RequestRuntime {
	t.Helper()
	return NewRequestRuntime(testJob(t))
}

func keyedInput(t *testing.T, region string) ExtendedMessage {
	t.Helper()
	return ExtendedMessage{Key: stateKey(t, 1, region)}
}

func modifiedStateNames[T StateValue[T]](holders iter.Seq[*StatesHolder[T]]) []string {
	var names []string
	for holder := range holders {
		names = append(names, holder.Name())
	}
	return names
}

func TestRuntimeExposesJobConfiguration(t *testing.T) {
	r := testRuntime(t)

	var windowSize int
	require.NoError(t, r.Parameters().Get("window_size", &windowSize))
	require.Equal(t, 100, windowSize)

	require.NoError(t, r.DynamicParameters().Get("window_size", &windowSize))
	require.Equal(t, 200, windowSize)

	require.Equal(t, 2, r.KeySchema().Len())
	name, ok := r.KeySchema().ColumnName(1)
	require.True(t, ok)
	require.Equal(t, "user_id", name)

	stream, ok := r.StreamSpecs().Stream("clicks")
	require.True(t, ok)
	require.Equal(t, "clicks", stream.ID)
}

func TestRuntimeMessageBuilderIsTypedByItsStream(t *testing.T) {
	r := testRuntime(t)

	b, err := r.MessageBuilder("clicks")
	require.NoError(t, err)

	msg, err := b.Set("url", "https://ya.ru").Finish()
	require.NoError(t, err)
	require.Equal(t, "clicks", msg.StreamID)
	url, err := msg.Payload.String("url")
	require.NoError(t, err)
	require.Equal(t, "https://ya.ru", url)

	_, err = b.Set("url", "https://ya.ru").Set("referer", "x").Finish()
	require.ErrorIs(t, err, ErrColumnNotFound)
}

func TestRuntimeRejectsUnknownOutputStream(t *testing.T) {
	r := testRuntime(t)

	_, err := r.MessageBuilder("shows")
	require.ErrorIs(t, err, ErrUnknownStream)
}

func TestRuntimeStreamSpecsOverrideReplacesJobStreams(t *testing.T) {
	r := testRuntime(t)

	r.SetStreamSpecs(NewStreamSpecs(
		map[string]int64{"ingest": 42},
		[]Stream{NewStream("ingest", streamSchema("raw"))},
	))

	specID, ok := r.StreamSpecs().SpecID("ingest")
	require.True(t, ok)
	require.Equal(t, int64(42), specID)

	b, err := r.MessageBuilder("ingest")
	require.NoError(t, err)
	_, err = b.Set("raw", "payload").Finish()
	require.NoError(t, err)

	_, err = r.MessageBuilder("clicks")
	require.ErrorIs(t, err, ErrUnknownStream)
}

func TestRuntimeWatermarks(t *testing.T) {
	r := testRuntime(t)

	r.SetWatermark("clicks", 300)
	r.SetWatermark("shows", 100)
	r.SetWatermark("timers", 200)

	watermark, ok := r.Watermark("shows")
	require.True(t, ok)
	require.Equal(t, uint64(100), watermark)

	_, ok = r.Watermark("absent")
	require.False(t, ok)

	require.Equal(t, uint64(100), r.MinWatermark())

	r.SetWatermark("shows", 0)
	watermark, ok = r.Watermark("shows")
	require.True(t, ok)
	require.Zero(t, watermark)
}

func TestRuntimeSystemWatermarks(t *testing.T) {
	r := testRuntime(t)

	r.SetWatermark("clicks", 300)
	r.SetSystemWatermark("clicks", 310)

	watermark, ok := r.SystemWatermark("clicks")
	require.True(t, ok)
	require.Equal(t, uint64(310), watermark)

	// The system watermark leaves the event ones intact.
	watermark, ok = r.Watermark("clicks")
	require.True(t, ok)
	require.Equal(t, uint64(300), watermark)
	require.Equal(t, uint64(300), r.MinWatermark())

	_, ok = r.SystemWatermark("absent")
	require.False(t, ok)

	r.SetSystemWatermark("clicks", 0)
	watermark, ok = r.SystemWatermark("clicks")
	require.True(t, ok)
	require.Zero(t, watermark)
}

func TestRuntimeMinWatermarkIsZeroWithoutWatermarks(t *testing.T) {
	require.Zero(t, testRuntime(t).MinWatermark())
}

func TestRuntimeMinWatermarkCoversOnlyInputStreams(t *testing.T) {
	r := NewRequestRuntime(inputStreamsJob(t, `["clicks"; "shows"]`))

	r.SetWatermark("clicks", 300)
	r.SetWatermark("shows", 200)
	// A timer stream watermark stays out of the minimum.
	r.SetWatermark("timers", 100)

	require.Equal(t, uint64(200), r.MinWatermark())
}

func TestRuntimeMinWatermarkCountsMissingInputWatermarkAsZero(t *testing.T) {
	r := NewRequestRuntime(inputStreamsJob(t, `["clicks"; "shows"]`))

	r.SetWatermark("clicks", 300)

	require.Zero(t, r.MinWatermark())
}

func TestRuntimeMinWatermarkIsInfiniteWithoutInputStreams(t *testing.T) {
	r := NewRequestRuntime(inputStreamsJob(t, `[]`))

	r.SetWatermark("source", 300)

	require.Equal(t, uint64(math.MaxUint64), r.MinWatermark())
}

func TestRuntimeRejectsUndeclaredInternalState(t *testing.T) {
	r := testRuntime(t)

	_, err := r.InternalState("unlisted")
	require.ErrorIs(t, err, ErrUnknownState)

	_, err = OpenRawState(r, "unlisted", keyedInput(t, "ru"))
	require.ErrorIs(t, err, ErrUnknownState)

	require.ErrorIs(t, r.LoadInternalState("unlisted", stateKey(t, 1, "ru"), InternalState{}), ErrUnknownState)
}

func TestRuntimeRejectsMalformedExternalStateName(t *testing.T) {
	r := testRuntime(t)

	for _, name := range []string{"state", "/", "/state/", "//state"} {
		_, err := r.ExternalState(name)
		require.ErrorIsf(t, err, ErrInvalidStateName, "name %q", name)
	}

	_, err := r.ExternalState("/unlisted")
	require.ErrorIs(t, err, ErrUnknownState)
}

func TestRuntimeSeparatesOwnedAndJoinedStates(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	_, err := OpenExternalState(r, "/joined", input)
	require.ErrorIs(t, err, ErrUnknownState)

	_, err = OpenJoinedExternalState(r, "/state", input)
	require.ErrorIs(t, err, ErrUnknownState)
}

func TestRawStateAccessorLifecycle(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenRawState(r, "counters", input)
	require.NoError(t, err)

	_, ok := state.Get()
	require.False(t, ok)
	require.Equal(t, []byte("fallback"), state.Or([]byte("fallback")))

	require.NoError(t, state.Set([]byte("written")))
	data, ok := state.Get()
	require.True(t, ok)
	require.Equal(t, []byte("written"), data)
	require.Equal(t, []byte("written"), state.Or([]byte("fallback")))

	require.NoError(t, state.Clear())
	_, ok = state.Get()
	require.False(t, ok)
	require.Equal(t, []byte("fallback"), state.Or([]byte("fallback")))

	require.Equal(t, []string{"counters"}, modifiedStateNames(r.ModifiedInternalStates()))
	_, values := collectStates(r.internal["counters"].Modified())
	require.Equal(t, []InternalState{{Reset: true}}, values)
}

func TestRawStateAccessorClearsOnEmptyValue(t *testing.T) {
	r := testRuntime(t)
	state, err := OpenRawState(r, "counters", keyedInput(t, "ru"))
	require.NoError(t, err)
	require.NoError(t, state.Set(nil))

	_, ok := state.Get()
	require.False(t, ok)
	_, values := collectStates(r.internal["counters"].Modified())
	require.Equal(t, []InternalState{{Reset: true}}, values)
}

func TestRawStateAccessorOwnsStoredBytes(t *testing.T) {
	state, err := OpenRawState(testRuntime(t), "counters", keyedInput(t, "ru"))
	require.NoError(t, err)

	data := []byte("stored")
	require.NoError(t, state.Set(data))
	data[0] = 'X'

	read, ok := state.Get()
	require.True(t, ok)
	require.Equal(t, []byte("stored"), read)

	read[0] = 'Y'
	read, ok = state.Get()
	require.True(t, ok)
	require.Equal(t, []byte("stored"), read)
}

func TestRawStateAccessorReadsRequestState(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: []byte("loaded")}))

	state, err := OpenRawState(r, "counters", input)
	require.NoError(t, err)

	data, ok := state.Get()
	require.True(t, ok)
	require.Equal(t, []byte("loaded"), data)

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestStateAccessorsAreKeyedByTheirInput(t *testing.T) {
	r := testRuntime(t)

	message := keyedInput(t, "ru")
	timer := Timer{Key: stateKey(t, 1, "tr")}

	messageState, err := OpenRawState(r, "counters", message)
	require.NoError(t, err)
	require.NoError(t, messageState.Set([]byte("ru")))

	timerState, err := OpenRawState(r, "counters", timer)
	require.NoError(t, err)

	_, ok := timerState.Get()
	require.False(t, ok)

	require.NoError(t, timerState.Set([]byte("tr")))
	data, ok := messageState.Get()
	require.True(t, ok)
	require.Equal(t, []byte("ru"), data)

	keys, _ := collectStates(r.internal["counters"].Modified())
	require.Equal(t, []string{"ru", "tr"}, regions(t, keys))
}

func binaryYSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := yson.MarshalFormat(value, yson.FormatBinary)
	require.NoError(t, err)
	return data
}

func loadWindow(t *testing.T, r *RequestRuntime, input ExtendedMessage, value windowState) {
	t.Helper()
	require.NoError(t, r.LoadInternalState("windows", input.Key, InternalState{Data: binaryYSON(t, value)}))
}

func storedWindow(t *testing.T, r *RequestRuntime, input ExtendedMessage) (windowState, bool) {
	t.Helper()
	raw, err := OpenRawState(r, "windows", input)
	require.NoError(t, err)
	data, ok := raw.Get()
	if !ok {
		return windowState{}, false
	}
	var stored windowState
	require.NoError(t, yson.Unmarshal(data, &stored))
	return stored, true
}

func TestYSONStateLifecycle(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.True(t, state.Empty())

	value := state.Value()
	value.Count = 7
	value.Label = "open"

	same, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.Same(t, state, same)
	require.Equal(t, windowState{Count: 7, Label: "open"}, *same.Value())

	require.NoError(t, r.flushTrackedStates())

	state, err = OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.False(t, state.Empty())
	require.Equal(t, windowState{Count: 7, Label: "open"}, *state.Value())

	state.Clear()
	require.NoError(t, r.flushTrackedStates())

	_, ok := storedWindow(t, r, input)
	require.False(t, ok)
}

func TestYSONStateMutationIsWrittenBack(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 1, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	value, ok := state.Get()
	require.True(t, ok)
	value.Count++

	require.NoError(t, r.flushTrackedStates())

	stored, ok := storedWindow(t, r, input)
	require.True(t, ok)
	require.Equal(t, windowState{Count: 2, Label: "open"}, stored)
}

func TestYSONStateGetDoesNotCreateAbsentValue(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	_, ok := state.Get()
	require.False(t, ok)
	require.NoError(t, r.flushTrackedStates())

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestYSONStateUnreadValueIsNotReEncoded(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadInternalState(
		"windows",
		input.Key,
		InternalState{Data: []byte(`{count=7;label="open"}`)},
	))

	_, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.NoError(t, r.flushTrackedStates())

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestYSONStateValueWritesTheDefault(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.Zero(t, *state.Value())
	require.NoError(t, r.flushTrackedStates())

	stored, ok := storedWindow(t, r, input)
	require.True(t, ok)
	require.Zero(t, stored)
}

func TestYSONStateReadDoesNotRewritePresentValue(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 7, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	require.Equal(t, windowState{Count: 7, Label: "open"}, *state.Value())
	require.NoError(t, r.flushTrackedStates())

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestYSONStateIdenticalValueWritesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 7, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	*state.Value() = windowState{Count: 7, Label: "open"}
	require.NoError(t, r.flushTrackedStates())

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestYSONStateKeysAreTrackedIndependently(t *testing.T) {
	r := testRuntime(t)
	ru := keyedInput(t, "ru")
	tr := keyedInput(t, "tr")
	loadWindow(t, r, ru, windowState{Count: 1})
	loadWindow(t, r, tr, windowState{Count: 1})

	state, err := OpenYSONState[windowState](r, "windows", ru)
	require.NoError(t, err)
	state.Value().Count = 5

	other, err := OpenYSONState[windowState](r, "windows", tr)
	require.NoError(t, err)
	require.Equal(t, int64(1), other.Value().Count)

	require.NoError(t, r.flushTrackedStates())

	keys, _ := collectStates(r.internal["windows"].Modified())
	require.Equal(t, []string{"ru"}, regions(t, keys))
}

func TestYSONStateClearEmitsResetAndValueRevivesState(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 7, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	state.Clear()
	require.True(t, state.Empty())
	require.NoError(t, r.flushTrackedStates())

	stored, ok := r.internal["windows"].Get(input.Key)
	require.True(t, ok)
	require.True(t, stored.Reset)

	state, err = OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	state.Value().Count = 5
	require.NoError(t, r.flushTrackedStates())

	revived, ok := storedWindow(t, r, input)
	require.True(t, ok)
	require.Equal(t, windowState{Count: 5}, revived)
}

func TestYSONStateValueRevivesClearedStateWithinRequest(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 7, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	state.Clear()
	state.Value().Count = 5
	require.NoError(t, r.flushTrackedStates())

	stored, ok := storedWindow(t, r, input)
	require.True(t, ok)
	require.Equal(t, windowState{Count: 5}, stored)
}

func TestYSONStateClearOfAbsentStateEmitsNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	state.Clear()
	require.NoError(t, r.flushTrackedStates())

	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestReadOnlyYSONStateWritesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 7, Label: "open"})

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	readOnly := state.ReadOnly()
	require.False(t, readOnly.Empty())

	value, ok := readOnly.Get()
	require.True(t, ok)
	require.Same(t, readOnly.Value(), value)
	value.Count = 42

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestReadOnlyYSONStateDoesNotCreateAbsentValue(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)
	readOnly := state.ReadOnly()
	require.True(t, readOnly.Empty())
	require.Zero(t, *readOnly.Value())

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
	require.True(t, state.Empty())
}

func TestOpenYSONStateReportsDecodeFailure(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadInternalState("windows", input.Key, InternalState{Data: []byte("}{")}))

	_, err := OpenYSONState[windowState](r, "windows", input)
	require.Error(t, err)
}

func TestOpenYSONStateRejectsAnotherGoType(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	_, err := OpenYSONState[windowState](r, "windows", input)
	require.NoError(t, err)

	_, err = OpenProtoState[companion.TWatermark](r, "windows", input)
	require.ErrorContains(t, err, "another Go type")

	_, err = OpenYSONState[externalStateValue](r, "windows", input)
	require.ErrorContains(t, err, "another Go type")
}

func TestYSONStateIsNotFlushedAfterHandlerFailure(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	computation := NewRowComputation("failing", RowFunc(func(
		_ context.Context,
		rt Runtime,
		msg ExtendedMessage,
		_ OutputCollector,
	) error {
		state, err := OpenYSONState[windowState](rt, "windows", msg)
		if err != nil {
			return err
		}
		state.Value().Count++
		return xerrors.New("failed")
	}))

	_, err := computation.Process(context.Background(), r, Batch{Messages: []ExtendedMessage{input}})
	require.Error(t, err)

	_, ok := storedWindow(t, r, input)
	require.False(t, ok)
}

func TestInternalStateMutationReachesResponse(t *testing.T) {
	r := testRuntime(t)
	ru := keyedInput(t, "ru")
	tr := keyedInput(t, "tr")
	loadWindow(t, r, ru, windowState{Count: 1, Label: "open"})
	loadWindow(t, r, tr, windowState{Count: 4, Label: "open"})

	computation := NewRowComputation("counter", RowFunc(func(
		_ context.Context,
		rt Runtime,
		msg ExtendedMessage,
		_ OutputCollector,
	) error {
		state, err := OpenYSONState[windowState](rt, "windows", msg)
		if err != nil {
			return err
		}
		state.Value().Count++
		return nil
	}))

	results, err := computation.Process(context.Background(), r, Batch{Messages: []ExtendedMessage{ru, ru}})
	require.NoError(t, err)

	data, err := ResponseDataToProto(r, results)
	require.NoError(t, err)
	require.Len(t, data.GetInternalStates(), 1)

	state := data.GetInternalStates()[0]
	require.Equal(t, "windows", state.GetName())
	require.Len(t, state.GetStateItems(), 1)

	var stored windowState
	require.NoError(t, yson.Unmarshal(state.GetStateItems()[0].GetState(), &stored))
	require.Equal(t, windowState{Count: 3, Label: "open"}, stored)
}

func TestInternalStateReadReachesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWindow(t, r, input, windowState{Count: 1, Label: "open"})

	computation := NewRowComputation("counter", RowFunc(func(
		_ context.Context,
		rt Runtime,
		msg ExtendedMessage,
		_ OutputCollector,
	) error {
		state, err := OpenYSONState[windowState](rt, "windows", msg)
		if err != nil {
			return err
		}
		_, ok := state.ReadOnly().Get()
		require.True(t, ok)
		return nil
	}))

	results, err := computation.Process(context.Background(), r, Batch{Messages: []ExtendedMessage{input}})
	require.NoError(t, err)

	data, err := ResponseDataToProto(r, results)
	require.NoError(t, err)
	require.Empty(t, data.GetInternalStates())
}

func loadWatermark(t *testing.T, r *RequestRuntime, input ExtendedMessage, value *companion.TWatermark) {
	t.Helper()
	data, err := proto.Marshal(value)
	require.NoError(t, err)
	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: data}))
}

func storedCounter(t *testing.T, r *RequestRuntime, input ExtendedMessage, dst proto.Message) bool {
	t.Helper()
	raw, err := OpenRawState(r, "counters", input)
	require.NoError(t, err)
	data, ok := raw.Get()
	if !ok {
		return false
	}
	require.NoError(t, proto.Unmarshal(data, dst))
	return true
}

func TestProtoStateLifecycle(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	require.True(t, state.Empty())

	_, ok := state.Get()
	require.False(t, ok)

	require.NoError(t, state.Set(&companion.TWatermark{
		StreamId:  ptr("clicks"),
		Watermark: ptr(uint64(42)),
	}))

	stored, ok := state.Get()
	require.True(t, ok)
	require.Equal(t, "clicks", stored.GetStreamId())
	require.Equal(t, uint64(42), stored.GetWatermark())

	require.NoError(t, r.flushTrackedStates())
	written := &companion.TWatermark{}
	require.True(t, storedCounter(t, r, input, written))
	require.Equal(t, uint64(42), written.GetWatermark())

	state, err = OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	state.Clear()
	require.True(t, state.Empty())
	require.NoError(t, r.flushTrackedStates())

	require.False(t, storedCounter(t, r, input, &companion.TWatermark{}))
}

func TestProtoStateMutationIsWrittenBack(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	value, ok := state.Get()
	require.True(t, ok)
	value.Watermark = ptr(uint64(2))

	require.NoError(t, r.flushTrackedStates())

	stored := &companion.TWatermark{}
	require.True(t, storedCounter(t, r, input, stored))
	require.Equal(t, uint64(2), stored.GetWatermark())
}

func TestProtoStateSameKeyGivesTheSameMessage(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	value, ok := state.Get()
	require.True(t, ok)

	same, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	require.Same(t, state, same)
	other, ok := same.Get()
	require.True(t, ok)
	require.Same(t, value, other)
}

func TestProtoStateReadWritesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	_, ok := state.Get()
	require.True(t, ok)

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestProtoStateIdenticalValueWritesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	require.NoError(t, state.Set(&companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))}))

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestProtoStateOrWritesTheDefault(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenProtoState[companion.TNewTimer](r, "counters", input)
	require.NoError(t, err)
	fallback := state.Or(&companion.TNewTimer{TriggerTimestamp: ptr(uint64(5))})
	require.Equal(t, uint64(5), fallback.GetTriggerTimestamp())

	require.NoError(t, r.flushTrackedStates())

	stored := &companion.TNewTimer{}
	require.True(t, storedCounter(t, r, input, stored))
	require.Equal(t, uint64(5), stored.GetTriggerTimestamp())
}

// An empty protobuf message encodes to no bytes, and empty bytes are the absence of a state.
func TestProtoStateEmptyDefaultIsNotWritten(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenProtoState[companion.TReqCompanionInfo](r, "counters", input)
	require.NoError(t, err)
	require.NotNil(t, state.Or(&companion.TReqCompanionInfo{}))

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestProtoStateEmptiedMessageDeletesState(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	data, err := proto.Marshal(&companion.TMessageIdSuffix{UserDefined: []byte("x")})
	require.NoError(t, err)
	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: data}))

	state, err := OpenProtoState[companion.TMessageIdSuffix](r, "counters", input)
	require.NoError(t, err)
	value, ok := state.Get()
	require.True(t, ok)
	value.UserDefined = nil

	require.NoError(t, r.flushTrackedStates())

	_, values := collectStates(r.internal["counters"].Modified())
	require.Equal(t, []InternalState{{Reset: true}}, values)
}

func TestProtoStateOrRevivesClearedStateWithinRequest(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	state.Clear()
	revived := state.Or(&companion.TWatermark{StreamId: ptr("shows"), Watermark: ptr(uint64(9))})
	require.Equal(t, uint64(9), revived.GetWatermark())

	require.NoError(t, r.flushTrackedStates())

	stored := &companion.TWatermark{}
	require.True(t, storedCounter(t, r, input, stored))
	require.Equal(t, "shows", stored.GetStreamId())
}

func TestReadOnlyProtoStateWritesNothing(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	loadWatermark(t, r, input, &companion.TWatermark{StreamId: ptr("clicks"), Watermark: ptr(uint64(1))})

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	readOnly := state.ReadOnly()
	require.False(t, readOnly.Empty())

	value, ok := readOnly.Get()
	require.True(t, ok)
	value.Watermark = ptr(uint64(2))

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestReadOnlyProtoStateDoesNotCreateAbsentValue(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	state, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.NoError(t, err)
	fallback := &companion.TWatermark{StreamId: ptr("clicks")}
	require.Same(t, fallback, state.ReadOnly().Or(fallback))

	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
	require.True(t, state.Empty())
}

func TestOpenProtoStateReportsDecodeFailure(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: []byte{0xFF, 0xFF, 0xFF}}))

	_, err := OpenProtoState[companion.TWatermark](r, "counters", input)
	require.Error(t, err)
}

func TestProtoStateSetOfDefaultMessageLeavesAnAbsentStateAbsent(t *testing.T) {
	r := testRuntime(t)
	state, err := OpenProtoState[companion.TMessageIdSuffix](r, "counters", keyedInput(t, "ru"))
	require.NoError(t, err)

	require.NoError(t, state.Set(&companion.TMessageIdSuffix{}))
	require.NoError(t, r.flushTrackedStates())
	require.Empty(t, modifiedStateNames(r.ModifiedInternalStates()))
}

func TestProtoStateSetOfDefaultMessageClearsAStoredState(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	data, err := proto.Marshal(&companion.TMessageIdSuffix{UserDefined: []byte("x")})
	require.NoError(t, err)
	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: data}))

	state, err := OpenProtoState[companion.TMessageIdSuffix](r, "counters", input)
	require.NoError(t, err)
	require.NoError(t, state.Set(&companion.TMessageIdSuffix{}))

	require.NoError(t, r.flushTrackedStates())

	_, values := collectStates(r.internal["counters"].Modified())
	require.Equal(t, []InternalState{{Reset: true}}, values)
}

type externalStateValue struct {
	Count int64  `yson:"count"`
	Label string `yson:"label"`
}

func TestExternalStateAccessorConvertsTypedValue(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)

	var value externalStateValue
	decoded, err := state.ConvertTo(&value)
	require.NoError(t, err)
	require.True(t, decoded)
	require.Equal(t, externalStateValue{Count: 10, Label: "loaded"}, value)

	value.Count++
	require.NoError(t, state.ConvertFrom(&value))

	_, values := collectStates(r.external["/state"].Modified())
	require.Len(t, values, 1)
	var updated externalStateValue
	require.NoError(t, values[0].Value.ConvertTo(&updated))
	require.Equal(t, externalStateValue{Count: 11, Label: "loaded"}, updated)
}

func TestExternalStateAccessorConvertToDistinguishesMissingRowFromDecodeError(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)
	var dst struct {
		Count string `yson:"count"`
	}
	decoded, err := state.ConvertTo(&dst)
	require.ErrorIs(t, err, ErrTypeMismatch)
	require.False(t, decoded)

	missing, err := OpenExternalState(r, "/state", keyedInput(t, "tr"))
	require.NoError(t, err)
	decoded, err = missing.ConvertTo(&dst)
	require.NoError(t, err)
	require.False(t, decoded)
}

func TestExternalStateAccessorSetOfMissingRowClearsTheRow(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadExternalState(
		"/state",
		externalStateSchema(),
		input.Key,
		ExternalState{Value: NewPayload(nil, externalStateSchema())},
	))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)
	require.NoError(t, state.Set(Payload{}))

	_, values := collectStates(r.external["/state"].Modified())
	require.Equal(t, []ExternalState{{Reset: true}}, values)
}

func TestExternalStateAccessorLifecycle(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)
	require.Equal(t, externalStateSchema().Columns(), state.Schema().Columns())

	row, ok := state.Get()
	require.True(t, ok)
	count, err := row.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(10), count)

	require.Empty(t, modifiedStateNames(r.ModifiedExternalStates()))

	updated, err := state.Builder().Set("count", count+1).Finish()
	require.NoError(t, err)
	require.NoError(t, state.Set(updated))

	require.Equal(t, []string{"/state"}, modifiedStateNames(r.ModifiedExternalStates()))
	_, values := collectStates(r.external["/state"].Modified())
	require.Len(t, values, 1)
	require.False(t, values[0].Reset)
	count, err = values[0].Value.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(11), count)

	label, err := values[0].Value.String("label")
	require.NoError(t, err)
	require.Equal(t, "loaded", label)
}

func TestExternalStateAccessorBuildsRowForUnseenKey(t *testing.T) {
	r := testRuntime(t)
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), stateKey(t, 1, "ru"),
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	fresh := keyedInput(t, "tr")
	state, err := OpenExternalState(r, "/state", fresh)
	require.NoError(t, err)

	_, ok := state.Get()
	require.False(t, ok)

	row, err := state.Builder().Set("count", int64(1)).Finish()
	require.NoError(t, err)
	require.NoError(t, state.Set(row))

	keys, values := collectStates(r.external["/state"].Modified())
	require.Equal(t, []string{"tr"}, regions(t, keys))
	count, err := values[0].Value.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}

func TestExternalStateAccessorReportsAllNullRowAsAbsent(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	nullRow, err := NewPayloadBuilder(externalStateSchema()).Finish()
	require.NoError(t, err)
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: nullRow}))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)

	_, ok := state.Get()
	require.False(t, ok)
	require.Empty(t, modifiedStateNames(r.ModifiedExternalStates()))

	seeded, err := state.Builder().Set("count", int64(1)).Finish()
	require.NoError(t, err)
	require.NoError(t, state.Set(seeded))

	row, ok := state.Get()
	require.True(t, ok)
	count, err := row.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}

func TestJoinedExternalStateAccessorReportsAllNullRowAsAbsent(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	nullRow, err := NewPayloadBuilder(externalStateSchema()).Finish()
	require.NoError(t, err)
	require.NoError(t, r.LoadJoinedExternalState(
		"/joined", externalStateSchema(), input.Key,
		ExternalState{Value: nullRow}))

	state, err := OpenJoinedExternalState(r, "/joined", input)
	require.NoError(t, err)
	_, ok := state.Get()
	require.False(t, ok)
}

func TestExternalStateAccessorClearRequestsDeletion(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	state, err := OpenExternalState(r, "/state", input)
	require.NoError(t, err)
	require.NoError(t, state.Clear())

	_, ok := state.Get()
	require.False(t, ok)
	require.Equal(t, externalStateRow(t, 0, "gone"), state.Or(externalStateRow(t, 0, "gone")))

	_, values := collectStates(r.external["/state"].Modified())
	require.Len(t, values, 1)
	require.True(t, values[0].Reset)
}

func TestRuntimeExternalStateNotReadByTheRequest(t *testing.T) {
	r := testRuntime(t)

	_, err := OpenExternalState(r, "/aux/state", keyedInput(t, "ru"))
	require.ErrorIs(t, err, ErrStateNotRead)
	require.NotErrorIs(t, err, ErrNoStateSchema)
}

func TestRuntimeExternalStateNeedsTheRequestSchema(t *testing.T) {
	r := testRuntime(t)

	err := r.LoadExternalState(
		"/aux/state", Schema{}, stateKey(t, 1, "ru"),
		ExternalState{Value: externalStateRow(t, 1, "x")})
	require.ErrorIs(t, err, ErrNoStateSchema)
	require.NotErrorIs(t, err, ErrStateNotRead)
}

func TestJoinedExternalStateAccessorReads(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")
	require.NoError(t, r.LoadJoinedExternalState(
		"/joined", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 5, "profile")}))

	state, err := OpenJoinedExternalState(r, "/joined", input)
	require.NoError(t, err)
	require.Equal(t, externalStateSchema().Columns(), state.Schema().Columns())

	row, ok := state.Get()
	require.True(t, ok)
	label, err := row.String("label")
	require.NoError(t, err)
	require.Equal(t, "profile", label)

	var value externalStateValue
	decoded, err := state.ConvertTo(&value)
	require.NoError(t, err)
	require.True(t, decoded)
	require.Equal(t, externalStateValue{Count: 5, Label: "profile"}, value)

	missing, err := OpenJoinedExternalState(r, "/joined", keyedInput(t, "tr"))
	require.NoError(t, err)
	_, ok = missing.Get()
	require.False(t, ok)
	require.Equal(t, externalStateRow(t, 0, "default"), missing.Or(externalStateRow(t, 0, "default")))
}

func TestJoinedExternalStateIsNeverEchoedBack(t *testing.T) {
	r := testRuntime(t)
	key := stateKey(t, 1, "ru")
	require.NoError(t, r.LoadJoinedExternalState(
		"/joined", externalStateSchema(), key,
		ExternalState{Value: externalStateRow(t, 5, "profile")}))

	holder, err := r.JoinedExternalState("/joined")
	require.NoError(t, err)
	require.NoError(t, holder.Set(key, ExternalState{Value: externalStateRow(t, 6, "overwritten")}))

	require.Empty(t, modifiedStateNames(r.ModifiedExternalStates()))
}

func TestModifiedStatesReportOnlyWrittenHolders(t *testing.T) {
	r := testRuntime(t)
	input := keyedInput(t, "ru")

	require.NoError(t, r.LoadInternalState("counters", input.Key, InternalState{Data: []byte("loaded")}))
	require.NoError(t, r.LoadExternalState(
		"/state", externalStateSchema(), input.Key,
		ExternalState{Value: externalStateRow(t, 10, "loaded")}))

	windows, err := OpenRawState(r, "windows", input)
	require.NoError(t, err)
	require.NoError(t, windows.Set([]byte("written")))

	counters, err := OpenRawState(r, "counters", input)
	require.NoError(t, err)
	_, ok := counters.Get()
	require.True(t, ok)

	require.Equal(t, []string{"windows"}, modifiedStateNames(r.ModifiedInternalStates()))
	require.Empty(t, modifiedStateNames(r.ModifiedExternalStates()))
}

func ptr[T any](value T) *T {
	return &value
}
