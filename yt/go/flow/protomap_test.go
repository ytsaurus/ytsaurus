package flow

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/yt/go/flow/proto/common"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/wire"
	"go.ytsaurus.tech/yt/go/yson"
)

const (
	clicksSpecID  int64 = 1
	unknownSpecID int64 = 42
)

var protoJobID = guid.FromHalves(0x1122334455667788, 0x99aabbccddeeff00)

func batchKeySchema() Schema {
	return NewSchema(schema.Schema{Columns: []schema.Column{
		{Name: "hash", Type: schema.TypeUint64},
		{Name: "user_id", Type: schema.TypeString},
	}})
}

func batchKey(t *testing.T, hash uint64, userID string) Payload {
	t.Helper()
	key, err := NewPayloadBuilder(batchKeySchema()).Set("hash", hash).Set("user_id", userID).Finish()
	require.NoError(t, err)
	return key
}

func encodeRow(t *testing.T, p Payload) []byte {
	t.Helper()
	encoded, err := wire.MarshalRowProto(p.Row())
	require.NoError(t, err)
	return encoded
}

func encodeSchema(t *testing.T, s Schema) []byte {
	t.Helper()
	encoded, err := yson.Marshal(s.Table())
	require.NoError(t, err)
	return encoded
}

func TestSchemaFromProtoRejectsUnsupportedColumnType(t *testing.T) {
	encoded, err := yson.Marshal(schema.Schema{Columns: []schema.Column{{
		Name: "created_at",
		Type: schema.Type("duration"),
	}}})
	require.NoError(t, err)

	_, err = schemaFromProto(encoded)
	require.ErrorIs(t, err, ErrUnsupportedSchemaType)
}

func protoStream(t *testing.T, streamID string, specID int64, s Schema) *companion.TStream {
	t.Helper()
	return &companion.TStream{
		StreamId:     proto.String(streamID),
		StreamSpecId: proto.Int64(specID),
		Schema:       encodeSchema(t, s),
	}
}

func protoJobInfo(t *testing.T) *companion.TJobInfo {
	t.Helper()
	return &companion.TJobInfo{
		Spec:        []byte(staticSpecYSON),
		DynamicSpec: []byte(dynamicSpecYSON),
		Streams:     []*companion.TStream{protoStream(t, "clicks", clicksSpecID, streamSchema("url"))},
	}
}

func protoJob(t *testing.T) *Job {
	t.Helper()
	job, err := jobFromProto(protoJobID, "counter", protoJobInfo(t))
	require.NoError(t, err)
	return job
}

func clickMessage(t *testing.T, id string, url string, key Payload) *companion.TReqProcessBatch_TExtendedMessage {
	t.Helper()
	payload, err := NewPayloadBuilder(streamSchema("url")).Set("url", url).Finish()
	require.NoError(t, err)

	return &companion.TReqProcessBatch_TExtendedMessage{
		Message: &common.TMessage{
			MessageId:       proto.String(id),
			SystemTimestamp: proto.Uint64(1700),
			EventTimestamp:  proto.Uint64(1600),
			Payload:         encodeRow(t, payload),
			StreamSpecId:    proto.Int64(clicksSpecID),
		},
		Key: encodeRow(t, key),
	}
}

func protoStateItem(t *testing.T, key Payload, state []byte, reset bool) *companion.TStateItem {
	t.Helper()
	return &companion.TStateItem{
		Key:    encodeRow(t, key),
		Reset_: proto.Bool(reset),
		State:  state,
	}
}

func processBatch(t *testing.T, req *companion.TReqProcessBatch) (rt *RequestRuntime, batch Batch) {
	t.Helper()
	rt, batch, err := processBatchFromProto(req, protoJob(t))
	require.NoError(t, err)
	return rt, batch
}

func TestStreamSpecsFromProtoResolvesStreams(t *testing.T) {
	streams, err := streamSpecsFromProto([]*companion.TStream{
		protoStream(t, "clicks", clicksSpecID, streamSchema("url")),
		protoStream(t, "shows", 7, streamSchema("banner")),
	})
	require.NoError(t, err)

	require.Equal(t, 2, streams.Len())

	streamID, ok := streams.StreamID(7)
	require.True(t, ok)
	require.Equal(t, "shows", streamID)

	specID, ok := streams.SpecID("clicks")
	require.True(t, ok)
	require.Equal(t, clicksSpecID, specID)

	stream, ok := streams.StreamBySpecID(clicksSpecID)
	require.True(t, ok)
	_, ok = stream.Schema.FindColumn("url")
	require.True(t, ok)
}

func TestStreamSpecsFromProtoRejectsMalformedSchema(t *testing.T) {
	_, err := streamSpecsFromProto([]*companion.TStream{{
		StreamId:     proto.String("clicks"),
		StreamSpecId: proto.Int64(clicksSpecID),
		Schema:       []byte("{not a schema"),
	}})
	require.ErrorContains(t, err, "clicks")
}

func TestJobFromProtoParsesJobInfo(t *testing.T) {
	job := protoJob(t)

	require.Equal(t, protoJobID, job.ID())
	require.Equal(t, "counter", job.ComputationID())
	require.Equal(t, []string{"counters", "windows"}, job.InternalStateNames())
	require.Equal(t, []string{"/aux/state", "/state"}, job.ExternalStateNames())
	require.Equal(t, []string{"/joined"}, job.JoinedExternalStateNames())

	require.Equal(t, []string{"hash", "user_id"}, columnNames(job.GroupBySchema()))

	_, ok := job.StreamSpecs().StreamBySpecID(clicksSpecID)
	require.True(t, ok)

	var windowSize int
	require.NoError(t, job.DynamicParameters().Get("window_size", &windowSize))
	require.Equal(t, 200, windowSize)
}

func TestProcessBatchFromProtoDecodesMessages(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	_, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
	})

	require.Len(t, batch.Messages, 1)
	msg := batch.Messages[0]

	require.Equal(t, "m-1", msg.ID)
	require.Equal(t, uint64(1700), msg.SystemTimestamp)
	require.Equal(t, uint64(1600), msg.EventTimestamp)
	require.Equal(t, "clicks", msg.StreamID)
	require.Equal(t, clicksSpecID, msg.StreamSpecID)

	url, err := msg.Payload.String("url")
	require.NoError(t, err)
	require.Equal(t, "http://a", url)

	userID, err := msg.Key.String("user_id")
	require.NoError(t, err)
	require.Equal(t, "user-1", userID)
}

func TestProcessBatchFromProtoKeepsMessageOfUnknownStreamSpec(t *testing.T) {
	message := clickMessage(t, "m-1", "http://a", batchKey(t, 17, "user-1"))
	message.Message.StreamSpecId = proto.Int64(unknownSpecID)

	_, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{message},
	})

	msg := batch.Messages[0]
	require.Empty(t, msg.StreamID)
	require.Equal(t, unknownSpecID, msg.StreamSpecID)

	value, ok := msg.Payload.valueByID(0)
	require.True(t, ok)
	require.Equal(t, []byte("http://a"), value.Bytes())
}

func TestProcessBatchFromProtoOverridesStreamsOfSourceComputation(t *testing.T) {
	runtime, batch := processBatch(t, &companion.TReqProcessBatch{
		Streams: []*companion.TStream{protoStream(t, "ingested", unknownSpecID, streamSchema("url"))},
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{
			clickMessage(t, "m-1", "http://a", batchKey(t, 17, "user-1")),
		},
	})

	_, ok := runtime.StreamSpecs().Stream("clicks")
	require.False(t, ok)
	_, ok = runtime.StreamSpecs().Stream("ingested")
	require.True(t, ok)

	require.Empty(t, batch.Messages[0].StreamID)

	message := clickMessage(t, "m-2", "http://b", batchKey(t, 17, "user-1"))
	message.Message.StreamSpecId = proto.Int64(unknownSpecID)
	_, batch = processBatch(t, &companion.TReqProcessBatch{
		Streams:  []*companion.TStream{protoStream(t, "ingested", unknownSpecID, streamSchema("url"))},
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{message},
	})
	require.Equal(t, "ingested", batch.Messages[0].StreamID)
}

func TestProcessBatchFromProtoDecodesTimersAndVisits(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	_, batch := processBatch(t, &companion.TReqProcessBatch{
		Timers: []*common.TTimer{{
			MessageId:        proto.String("t-1"),
			SystemTimestamp:  proto.Uint64(1700),
			EventTimestamp:   proto.Uint64(1600),
			StreamId:         []byte("windows"),
			Key:              encodeRow(t, key),
			TriggerTimestamp: proto.Uint64(1800),
		}},
		Visits: []*common.TVisit{{
			MessageId:       proto.String("v-1"),
			SystemTimestamp: proto.Uint64(1750),
			StreamId:        []byte("visitor"),
			Key:             encodeRow(t, key),
		}},
	})

	require.Len(t, batch.Timers, 1)
	timer := batch.Timers[0]
	require.Equal(t, "t-1", timer.ID)
	require.Equal(t, uint64(1800), timer.TriggerTimestamp)
	require.Equal(t, "windows", timer.StreamID)
	require.Equal(t, NoStreamSpecID, timer.StreamSpecID)

	require.Len(t, batch.Visits, 1)
	visit := batch.Visits[0]
	require.Nil(t, visit.TimestampUpperBound)
	require.Equal(t, "v-1", visit.ID)
	require.Equal(t, uint64(1750), visit.SystemTimestamp)
	require.Zero(t, visit.EventTimestamp)
	require.Equal(t, NoStreamSpecID, visit.StreamSpecID)

	userID, err := visit.Key.String("user_id")
	require.NoError(t, err)
	require.Equal(t, "user-1", userID)
}

func TestVisitTimestampUpperBound(t *testing.T) {
	key := encodeRow(t, batchKey(t, 17, "user-1"))
	for _, bound := range []uint64{0, ^uint64(0)} {
		visit, err := visitFromProto(&common.TVisit{Key: key, TimestampUpperBound: proto.Uint64(bound)}, batchKeySchema())
		require.NoError(t, err)
		require.Equal(t, proto.Uint64(bound), visit.TimestampUpperBound)
	}
}

func TestProcessBatchFromProtoComputesMinWatermark(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		Watermarks: []*companion.TWatermark{
			{StreamId: proto.String("clicks"), Watermark: proto.Uint64(500), SystemWatermark: proto.Uint64(510)},
			{StreamId: proto.String("shows"), Watermark: proto.Uint64(300), SystemWatermark: proto.Uint64(310)},
		},
	})

	require.Equal(t, uint64(300), runtime.MinWatermark())

	watermark, ok := runtime.Watermark("clicks")
	require.True(t, ok)
	require.Equal(t, uint64(500), watermark)

	watermark, ok = runtime.SystemWatermark("clicks")
	require.True(t, ok)
	require.Equal(t, uint64(510), watermark)

	_, ok = runtime.Watermark("unknown")
	require.False(t, ok)

	_, ok = runtime.SystemWatermark("unknown")
	require.False(t, ok)

	runtime, _ = processBatch(t, &companion.TReqProcessBatch{})
	require.Zero(t, runtime.MinWatermark())
}

func TestProcessBatchFromProtoTakesMinWatermarkOverInputStreams(t *testing.T) {
	info := protoJobInfo(t)
	info.Spec = []byte(`{input_stream_ids = ["clicks"]}`)
	job, err := jobFromProto(protoJobID, "counter", info)
	require.NoError(t, err)

	runtime, _, err := processBatchFromProto(&companion.TReqProcessBatch{
		Watermarks: []*companion.TWatermark{
			{StreamId: proto.String("clicks"), Watermark: proto.Uint64(500)},
			{StreamId: proto.String("timers"), Watermark: proto.Uint64(300)},
		},
	}, job)
	require.NoError(t, err)

	require.Equal(t, uint64(500), runtime.MinWatermark())
}

func TestProcessBatchFromProtoLoadsStatesWithoutMarkingThemModified(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	row := externalStateRow(t, 5, "gold")

	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		InternalStates: []*companion.TState{{
			Name:       proto.String("counters"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
		}},
		ExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, row), false)},
		}},
	})

	internal, err := runtime.InternalState("counters")
	require.NoError(t, err)
	loaded, ok := internal.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("stored"), loaded.Data)

	external, err := runtime.ExternalState("/state")
	require.NoError(t, err)
	storedRow, ok := external.Get(key)
	require.True(t, ok)
	count, err := storedRow.Value.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(5), count)

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)
	require.Empty(t, data.GetInternalStates())
	require.Empty(t, data.GetExternalStates())
}

func TestProcessBatchFromProtoTreatsRowsWithoutValuesAsAbsent(t *testing.T) {
	unseededKey := batchKey(t, 17, "unseeded")
	nilKey := batchKey(t, 18, "nil")
	emptyKey := batchKey(t, 19, "empty")
	nullRow, err := NewPayloadBuilder(externalStateSchema()).Finish()
	require.NoError(t, err)
	emptyRow, err := wire.MarshalRowProto(wire.Row{})
	require.NoError(t, err)

	runtime, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{
			clickMessage(t, "m-1", "http://a", unseededKey),
			clickMessage(t, "m-2", "http://b", nilKey),
			clickMessage(t, "m-3", "http://c", emptyKey),
		},
		ExternalStates: []*companion.TState{{
			Name:   proto.String("/state"),
			Schema: encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{
				// The worker delivers a key with no stored row as a row of nulls.
				protoStateItem(t, unseededKey, encodeRow(t, nullRow), false),
				protoStateItem(t, nilKey, nil, false),
				protoStateItem(t, emptyKey, emptyRow, false),
			},
		}},
	})

	// The delivered row survives at the holder level...
	holder, err := runtime.ExternalState("/state")
	require.NoError(t, err)
	stored, ok := holder.Get(batch.Messages[0].Key)
	require.True(t, ok)
	require.NotNil(t, stored.Value.Row())
	require.False(t, stored.Value.Has("count"))

	// ...but the accessor reports the key as absent.
	absent, err := OpenExternalState(runtime, "/state", batch.Messages[0])
	require.NoError(t, err)
	_, ok = absent.Get()
	require.False(t, ok)
	fallback := externalStateRow(t, 7, "fallback")
	require.Equal(t, fallback, absent.Or(fallback))
	value := externalStateValue{Count: 7, Label: "unchanged"}
	exists, err := absent.ConvertTo(&value)
	require.NoError(t, err)
	require.False(t, exists)
	require.Equal(t, externalStateValue{Count: 7, Label: "unchanged"}, value)

	// Writing after an absent read seeds the key.
	seeded, err := absent.Builder().Set("count", int64(1)).Finish()
	require.NoError(t, err)
	require.NoError(t, absent.Set(seeded))
	row, ok := absent.Get()
	require.True(t, ok)
	count, err := row.Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)

	for i, name := range []string{"nil", "empty"} {
		state, err := OpenExternalState(runtime, "/state", batch.Messages[i+1])
		require.NoError(t, err)
		_, ok := state.Get()
		require.False(t, ok, "%s row must read as absent", name)
	}
}

func TestProcessBatchFromProtoLoadsStateUnderTheInputKey(t *testing.T) {
	key := batchKey(t, 17, "user-1")

	runtime, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
		InternalStates: []*companion.TState{{
			Name:       proto.String("counters"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
		}},
	})

	state, err := OpenRawState(runtime, "counters", batch.Messages[0])
	require.NoError(t, err)
	data, ok := state.Get()
	require.True(t, ok)
	require.Equal(t, []byte("stored"), data)
}

func TestProcessBatchFromProtoRejectsExternalStateWithoutSchema(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	_, _, err := processBatchFromProto(&companion.TReqProcessBatch{
		RequestId: misc.NewProtoFromGUID(guid.FromHalves(7, 8)),
		JobId:     misc.NewProtoFromGUID(protoJobID),
		ExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, key), false)},
		}},
	}, protoJob(t))

	require.ErrorIs(t, err, ErrNoStateSchema)
}

func TestProcessBatchFromProtoRejectsUndeclaredState(t *testing.T) {
	key := batchKey(t, 17, "user-1")

	_, _, err := processBatchFromProto(&companion.TReqProcessBatch{
		InternalStates: []*companion.TState{{
			Name:       proto.String("unknown"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
		}},
	}, protoJob(t))
	require.ErrorIs(t, err, ErrUnknownState)

	_, _, err = processBatchFromProto(&companion.TReqProcessBatch{
		JoinedExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, key), false)},
		}},
	}, protoJob(t))
	require.ErrorIs(t, err, ErrUnknownState)
}

func TestExternalStateTimestamp(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	state := &companion.TState{
		Name:       proto.String("/state"),
		Schema:     encodeSchema(t, externalStateSchema()),
		StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, externalStateRow(t, 5999, "gold")), false)},
		Timestamp:  &companion.TStateTimestamp{Column: proto.String("count"), UnitsPerSecond: proto.Uint32(1000)},
	}
	joined := proto.Clone(state).(*companion.TState)
	joined.Name = proto.String("/joined")
	runtime, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages:             []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
		ExternalStates:       []*companion.TState{state},
		JoinedExternalStates: []*companion.TState{joined},
	})
	a, err := OpenExternalState(runtime, "/state", batch.Messages[0])
	require.NoError(t, err)
	read, err := OpenJoinedExternalState(runtime, "/joined", batch.Messages[0])
	require.NoError(t, err)
	seconds, err := read.GetTimestamp()
	require.NoError(t, err)
	require.Equal(t, uint64(5), seconds)
	require.NoError(t, a.AdvanceTimestamp(4))
	require.NoError(t, a.AdvanceTimestamp(5))
	require.Empty(t, modifiedStateNames(runtime.ModifiedExternalStates()))
	require.NoError(t, a.AdvanceTimestamp(7))
	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)
	require.Len(t, data.GetExternalStates(), 1)
	updated := data.GetExternalStates()[0]
	require.Equal(t, "/state", updated.GetName())
	require.Nil(t, updated.GetTimestamp())
	require.Len(t, updated.GetStateItems(), 1)
	item := updated.GetStateItems()[0]
	require.False(t, item.GetReset_())
	actualKey, err := payloadFromProto(item.GetKey(), batchKeySchema())
	require.NoError(t, err)
	require.Equal(t, key, actualKey)
	actualRow, err := payloadFromProto(item.GetState(), externalStateSchema())
	require.NoError(t, err)
	require.Equal(t, externalStateRow(t, 7000, "gold"), actualRow)

	require.NoError(t, a.SetTimestamp(6))
	require.NoError(t, a.SetTimestamp(7))
	require.Error(t, a.SetTimestamp(math.MaxInt64/1000+1))
	require.Error(t, a.AdvanceTimestamp(math.MaxInt64/1000+1))
	row, ok := a.Get()
	require.True(t, ok)
	require.Equal(t, externalStateRow(t, 7000, "gold"), row)
	seconds, err = a.GetTimestamp()
	require.NoError(t, err)
	require.Equal(t, uint64(7), seconds)

	require.NoError(t, a.SetTimestamp(0))
	row, ok = a.Get()
	require.True(t, ok)
	require.False(t, row.Has("count"))
	label, err := row.String("label")
	require.NoError(t, err)
	require.Equal(t, "gold", label)

	require.NoError(t, a.Set(externalStateRow(t, -1, "bad")))
	_, err = a.GetTimestamp()
	require.Error(t, err)
	require.Error(t, a.AdvanceTimestamp(8))
	require.NoError(t, a.Clear())
	seconds, err = a.GetTimestamp()
	require.NoError(t, err)
	require.Zero(t, seconds)
}

func TestExternalStateTimestampCreatesMissingRow(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	for _, scale := range []uint32{1, 1000000} {
		runtime, batch := processBatch(t, &companion.TReqProcessBatch{
			Messages: []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
			ExternalStates: []*companion.TState{{
				Name:      proto.String("/state"),
				Schema:    encodeSchema(t, NewSchema(schema.Schema{Columns: []schema.Column{{Name: "ts", Type: schema.TypeUint64}}})),
				Timestamp: &companion.TStateTimestamp{Column: proto.String("ts"), UnitsPerSecond: proto.Uint32(scale)},
			}},
		})
		a, err := OpenExternalState(runtime, "/state", batch.Messages[0])
		require.NoError(t, err)
		seconds, err := a.GetTimestamp()
		require.NoError(t, err)
		require.Zero(t, seconds)
		require.NoError(t, a.SetTimestamp(seconds))
		_, present := a.Get()
		require.False(t, present)
		require.NoError(t, a.SetTimestamp(math.MaxUint64/uint64(scale)))
		row, ok := a.Get()
		require.True(t, ok)
		value, err := row.Uint64("ts")
		require.NoError(t, err)
		require.Equal(t, math.MaxUint64/uint64(scale)*uint64(scale), value)
	}
}

func TestProcessBatchFromProtoLoadsJoinedStateWithComputedKey(t *testing.T) {
	const name = "/word-metadata"
	direct := countKeyedRuntime(t)
	msg := joinerMessage(t, direct, "hello", 3)
	key := wireKey(t, direct, "hello", 42)
	joined := externalStateRow(t, 1, "greeting")
	owned := externalStateRow(t, 2, "owned")
	loadJoined(t, direct, name, key, "greeting")

	runtime, batch, err := processBatchFromProto(&companion.TReqProcessBatch{
		Streams: []*companion.TStream{protoStream(t, "words", clicksSpecID, messageSchema())},
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{{
			Message: &common.TMessage{
				MessageId:       proto.String("m-1"),
				SystemTimestamp: proto.Uint64(1700),
				Payload:         encodeRow(t, msg.Payload),
				StreamSpecId:    proto.Int64(clicksSpecID),
			},
			Key: encodeRow(t, msg.Key),
		}},
		JoinedExternalStates: []*companion.TState{{
			Name:       proto.String(name),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, joined), false)},
		}},
		ExternalStates: []*companion.TState{{
			Name:       proto.String(name),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, msg.Key, encodeRow(t, owned), false)},
		}},
	}, direct.job)
	require.NoError(t, err)
	require.Len(t, batch.Messages, 1)

	for _, test := range []struct {
		name    string
		runtime *RequestRuntime
	}{
		{name: "direct", runtime: direct},
		{name: "protobuf", runtime: runtime},
	} {
		t.Run(test.name, func(t *testing.T) {
			holder, err := test.runtime.JoinedExternalState(name)
			require.NoError(t, err)
			full, ok := holder.Get(key)
			require.True(t, ok)
			require.Equal(t, joined.Row(), full.Value.Row())
			require.Equal(t, 1, holder.Len())
			require.False(t, holder.HasModified())

			state, err := OpenJoinedExternalState(test.runtime, name, batch.Messages[0])
			require.NoError(t, err)
			row, ok := state.Get()
			require.True(t, ok, "projected lookup must find the wire entry")
			require.Equal(t, full.Value.Row(), row.Row())

			keys, _ := collectStates(holder.All())
			require.Equal(t, []string{"hash", "word"}, columnNames(keys[0].Schema()))
			unknown, err := OpenJoinedExternalState(test.runtime, name, joinerMessage(t, direct, "unknown", 3))
			require.NoError(t, err)
			_, ok = unknown.Get()
			require.False(t, ok)
		})
	}

	holder, err := runtime.ExternalState(name)
	require.NoError(t, err)
	require.Equal(t, 1, holder.Len())
	require.False(t, holder.HasModified())
	keys, _ := collectStates(holder.All())
	require.Equal(t, []string{"count"}, columnNames(keys[0].Schema()))
	entry, ok := holder.Get(msg.Key)
	require.True(t, ok)
	require.Equal(t, owned.Row(), entry.Value.Row())
	_, ok = holder.Get(key)
	require.False(t, ok)
}

func protoJoinedState(t *testing.T, name string, key Payload, label string) *companion.TState {
	t.Helper()
	row := encodeRow(t, externalStateRow(t, 1, label))
	return &companion.TState{
		Name:       proto.String(name),
		Schema:     encodeSchema(t, externalStateSchema()),
		StateItems: []*companion.TStateItem{protoStateItem(t, key, row, false)},
	}
}

func TestJoinedStateKeyProviderStreams(t *testing.T) {
	const name = "/word-metadata"
	job, err := NewJob(protoJobID, "counter", StreamSpecs{}, []byte(`{
		group_by_schema = [{name=word;type=string}];
		external_state_joiners = {
			"/word-metadata" = {join_on = {
				key_provider_streams = [lookup];
				key_schema_override = [
					{name=hash;type=uint64;expression="farm_hash(word)"};
					{name=word;type=string};
				];
			}};
		};
	}`), []byte(`{}`))
	require.NoError(t, err)

	group := finish(t, NewPayloadBuilder(job.GroupBySchema()).Set("word", "x"))
	t.Run("no joined rows", func(t *testing.T) {
		rt, batch, err := processBatchFromProto(&companion.TReqProcessBatch{
			Timers: []*common.TTimer{{StreamId: []byte("tick"), Key: encodeRow(t, group)}},
			JoinedExternalStates: []*companion.TState{{
				Name:   proto.String(name),
				Schema: encodeSchema(t, externalStateSchema()),
			}},
		}, job)
		require.NoError(t, err)
		timer := batch.Timers[0]
		_, err = OpenJoinedExternalState(rt, name, timer)
		require.ErrorContains(t, err, "key_provider_streams")
		require.NotErrorIs(t, err, ErrStateNotRead)

		_, err = OpenJoinedExternalState(rt, "/unknown", timer)
		require.ErrorIs(t, err, ErrUnknownState)
		_, err = OpenJoinedExternalState(rt, "invalid", timer)
		require.ErrorIs(t, err, ErrInvalidStateName)
		// The allowed input still reports the missing state before attempting projection.
		allowed := ExtendedMessage{Message: Message{Meta: Meta{StreamID: "lookup"}}}
		_, err = OpenJoinedExternalState(rt, name, allowed)
		require.ErrorIs(t, err, ErrStateNotRead)
	})

	// Keep the excluded inputs at x while the lookup stream loads either x or y.
	for _, word := range []string{"x", "y"} {
		t.Run(word, func(t *testing.T) {
			key := wireKey(t, NewRequestRuntime(job), word, 42)
			payload := finish(t, NewPayloadBuilder(job.GroupBySchema()).Set("word", word))
			rt, batch, err := processBatchFromProto(&companion.TReqProcessBatch{
				Streams: []*companion.TStream{
					protoStream(t, "lookup", 1, job.GroupBySchema()),
					protoStream(t, "other", 2, job.GroupBySchema()),
				},
				Messages: []*companion.TReqProcessBatch_TExtendedMessage{{
					Message: &common.TMessage{StreamSpecId: proto.Int64(1), Payload: encodeRow(t, payload)},
					Key:     encodeRow(t, payload),
				}, {
					Message: &common.TMessage{StreamSpecId: proto.Int64(2), Payload: encodeRow(t, group)},
					Key:     encodeRow(t, group),
				}},
				Timers:               []*common.TTimer{{StreamId: []byte("tick"), Key: encodeRow(t, group)}},
				Visits:               []*common.TVisit{{StreamId: []byte("visitor"), Key: encodeRow(t, group)}},
				JoinedExternalStates: []*companion.TState{protoJoinedState(t, name, key, word)},
			}, job)
			require.NoError(t, err)
			holder, err := rt.JoinedExternalState(name)
			require.NoError(t, err)
			_, ok := holder.Get(key)
			require.True(t, ok)

			msg := batch.Messages[0]
			for _, input := range []Input{msg, &msg} {
				state, err := OpenJoinedExternalState(rt, name, input)
				require.NoError(t, err)
				label, ok := joinedLabel(t, state)
				require.True(t, ok)
				require.Equal(t, word, label)
			}
			other, timer, visit := batch.Messages[1], batch.Timers[0], batch.Visits[0]
			for _, input := range []Input{timer, &timer, visit, &visit, other, &other} {
				_, err := OpenJoinedExternalState(rt, name, input)
				require.ErrorContains(t, err, "key_provider_streams", "%T", input)
			}
		})
	}
}

func TestJoinedStateCompositeKeyEncodings(t *testing.T) {
	const name = "/profiles"
	job, err := NewJob(protoJobID, "counter", StreamSpecs{}, []byte(`{
		group_by_schema = [{name=bucket;type=int64}];
		external_state_joiners = {
			"/profiles" = {join_on = {key_schema_override = [
				{name=hash;type=uint64;expression="farm_hash(word)"};
				{name=word;type=string};
				{name=ids;type=any;type_v3={type_name=list;item=int64}};
			]}};
		};
	}`), []byte(`{}`))
	require.NoError(t, err)
	layout, ok := job.JoinerKeySchema(name)
	require.True(t, ok)
	group := finish(t, NewPayloadBuilder(job.GroupBySchema()).Set("bucket", 7))
	message := func(t *testing.T, id string, ids any) *companion.TReqProcessBatch_TExtendedMessage {
		t.Helper()
		payload := finish(t, NewPayloadBuilder(layout.Stripped()).Set("word", "x").Set("ids", ids))
		return &companion.TReqProcessBatch_TExtendedMessage{
			Message: &common.TMessage{MessageId: proto.String(id), StreamSpecId: proto.Int64(1), Payload: encodeRow(t, payload)},
			Key:     encodeRow(t, group),
		}
	}
	text, binary := []byte("[1;]"), []int64{1}
	for _, tc := range []struct {
		name          string
		first, second any
	}{
		{"text first", text, binary},
		{"binary first", binary, text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := finish(t, NewPayloadBuilder(layout.Wire()).Set("hash", uint64(42)).Set("word", "x").Set("ids", tc.first))
			rt, batch, err := processBatchFromProto(&companion.TReqProcessBatch{
				Streams: []*companion.TStream{protoStream(t, "lookup", 1, layout.Stripped())},
				Messages: []*companion.TReqProcessBatch_TExtendedMessage{
					message(t, "a", tc.first), message(t, "b", tc.second), message(t, "other", []int64{2}),
				},
				JoinedExternalStates: []*companion.TState{protoJoinedState(t, name, key, "hit")},
			}, job)
			require.NoError(t, err)
			holder, err := rt.JoinedExternalState(name)
			require.NoError(t, err)
			_, ok := holder.Get(key)
			require.True(t, ok)
			require.Equal(t, 1, holder.Len())
			for _, msg := range batch.Messages {
				state, err := OpenJoinedExternalState(rt, name, msg)
				require.NoError(t, err)
				label, found := joinedLabel(t, state)
				require.Equal(t, msg.ID != "other", found, "message %s", msg.ID)
				if found {
					require.Equal(t, "hit", label)
				}
			}
		})
	}
}

func TestJoinedExternalStateIsNeverMapped(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		JoinedExternalStates: []*companion.TState{{
			Name:       proto.String("/joined"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, externalStateRow(t, 5, "gold")), false)},
		}},
	})

	joined, err := runtime.JoinedExternalState("/joined")
	require.NoError(t, err)
	require.Equal(t, 1, joined.Len())

	require.NoError(t, joined.Set(key, ExternalState{Value: externalStateRow(t, 6, "platinum")}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)
	require.Empty(t, data.GetExternalStates())
}

func TestResponseDataToProtoRendersGroup(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	b, err := runtime.MessageBuilder("clicks")
	require.NoError(t, err)
	b.SetSystemTimestamp(1700)
	msg, err := b.Set("url", "http://a").Finish()
	require.NoError(t, err)

	data, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1", "m-2"},
		Messages:  []Message{msg},
		Timers:    []TimerRequest{{TriggerTimestamp: 1800, EventTimestamp: 1600, StreamID: "windows"}},
	}})
	require.NoError(t, err)

	require.Len(t, data.GetOutput(), 1)
	group := data.GetOutput()[0]
	require.Equal(t, [][]byte{[]byte("m-1"), []byte("m-2")}, group.GetParentIds())

	require.Len(t, group.GetMessages(), 1)
	protoMessage := group.GetMessages()[0]
	require.Equal(t, clicksSpecID, protoMessage.GetStreamSpecId())
	require.Equal(t, uint64(1700), protoMessage.GetSystemTimestamp())
	require.Empty(t, protoMessage.GetMessageId())
	require.Nil(t, protoMessage.EventTimestamp)

	row, err := wire.UnmarshalRowProto(protoMessage.GetPayload())
	require.NoError(t, err)
	url, err := NewPayload(row, streamSchema("url")).String("url")
	require.NoError(t, err)
	require.Equal(t, "http://a", url)

	require.Len(t, group.GetTimers(), 1)
	protoTimer := group.GetTimers()[0]
	require.Equal(t, uint64(1800), protoTimer.GetTriggerTimestamp())
	require.Equal(t, uint64(1600), protoTimer.GetEventTimestamp())
	require.Equal(t, []byte("windows"), protoTimer.GetStreamId())
}

func TestResponseDataToProtoOmitsUnsetTimerStream(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	data, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1"},
		Timers:    []TimerRequest{{TriggerTimestamp: 1800}},
	}})
	require.NoError(t, err)

	protoTimer := data.GetOutput()[0].GetTimers()[0]
	require.Nil(t, protoTimer.StreamId)
	require.Nil(t, protoTimer.EventTimestamp)
}

func TestResponseDataToProtoCopiesDistributeFlags(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	b, err := runtime.MessageBuilder("clicks")
	require.NoError(t, err)
	first, err := b.Finish()
	require.NoError(t, err)
	second, err := b.Finish()
	require.NoError(t, err)
	messages := []Message{first, second}

	data, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1"},
		Messages:  messages,
	}})
	require.NoError(t, err)
	require.Empty(t, data.GetOutput()[0].GetDistribute())

	data, err = ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs:  []string{"m-1"},
		Messages:   messages,
		Distribute: []bool{true, false},
	}})
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, data.GetOutput()[0].GetDistribute())
}

func TestResponseDataToProtoCopiesMessageIDSuffixes(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	b, err := runtime.MessageBuilder("clicks")
	require.NoError(t, err)
	first, err := b.Finish()
	require.NoError(t, err)
	second, err := b.Finish()
	require.NoError(t, err)
	userDefined, err := UserDefinedMessageIDSuffix("semantic-key")
	require.NoError(t, err)

	data, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1"},
		Messages:  []Message{first, second},
		MessageIDSuffixes: []MessageIDSuffix{
			PayloadHashMessageIDSuffix(),
			userDefined,
		},
	}})
	require.NoError(t, err)
	require.Equal(t,
		companion.TMessageIdSuffix_MIS_PAYLOAD_HASH,
		data.GetOutput()[0].GetMessageIdSuffixes()[0].GetMode())
	require.Equal(t,
		companion.TMessageIdSuffix_MIS_USER_DEFINED,
		data.GetOutput()[0].GetMessageIdSuffixes()[1].GetMode())
	require.Equal(t,
		[]byte("semantic-key"),
		data.GetOutput()[0].GetMessageIdSuffixes()[1].GetUserDefined())
}

func TestResponseDataToProtoRejectsGroupWithoutParents(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	_, err := ResponseDataToProto(runtime, []OutputGroup{{
		Timers: []TimerRequest{{TriggerTimestamp: 1800}},
	}})
	require.ErrorIs(t, err, errNoParentIDs)
}

func TestResponseDataToProtoRejectsMessageOnUnknownStream(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	_, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1"},
		Messages:  []Message{{Meta: Meta{StreamID: "shows"}}},
	}})
	require.ErrorIs(t, err, ErrUnknownStream)
}

func TestResponseDataToProtoRejectsEmptyMessagePayload(t *testing.T) {
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	_, err := ResponseDataToProto(runtime, []OutputGroup{{
		ParentIDs: []string{"m-1"},
		Messages:  []Message{{Meta: Meta{StreamID: "clicks"}}},
	}})
	require.ErrorIs(t, err, errEmptyMessagePayload)
	require.ErrorContains(t, err, "output group 0")
	require.ErrorContains(t, err, "message 0")
	require.ErrorContains(t, err, `stream "clicks"`)
}

func TestResponseDataToProtoSendsOnlyModifiedStates(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	other := batchKey(t, 18, "user-2")

	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		InternalStates: []*companion.TState{
			{
				Name: proto.String("counters"),
				StateItems: []*companion.TStateItem{
					protoStateItem(t, key, []byte("stored"), false),
					protoStateItem(t, other, []byte("stored"), false),
				},
			},
			{
				Name:       proto.String("windows"),
				StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
			},
		},
	})

	counters, err := runtime.InternalState("counters")
	require.NoError(t, err)
	require.NoError(t, counters.Set(key, InternalState{Data: []byte("written")}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)

	require.Len(t, data.GetInternalStates(), 1)
	state := data.GetInternalStates()[0]
	require.Equal(t, "counters", state.GetName())

	require.Len(t, state.GetStateItems(), 1)
	item := state.GetStateItems()[0]
	require.Equal(t, encodeRow(t, key), item.GetKey())
	require.False(t, item.GetReset_())
	require.Equal(t, []byte("written"), item.GetState())
}

func TestResponseDataToProtoRendersClearedStateAsReset(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		InternalStates: []*companion.TState{{
			Name:       proto.String("counters"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
		}},
		ExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, externalStateRow(t, 5, "gold")), false)},
		}},
	})

	counters, err := runtime.InternalState("counters")
	require.NoError(t, err)
	require.NoError(t, counters.Clear(key))

	external, err := runtime.ExternalState("/state")
	require.NoError(t, err)
	require.NoError(t, external.Clear(key))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)

	internalItem := data.GetInternalStates()[0].GetStateItems()[0]
	require.True(t, internalItem.GetReset_())
	require.Nil(t, internalItem.State)

	externalItem := data.GetExternalStates()[0].GetStateItems()[0]
	require.True(t, externalItem.GetReset_())
	require.Nil(t, externalItem.State)
}

func TestResponseDataToProtoRendersEmptyInternalStateValueAsReset(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{})

	counters, err := runtime.InternalState("counters")
	require.NoError(t, err)
	require.NoError(t, counters.Set(key, InternalState{}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)

	item := data.GetInternalStates()[0].GetStateItems()[0]
	require.True(t, item.GetReset_())
	require.Nil(t, item.State)
}

func TestResponseDataToProtoDistinguishesNilAndEmptyExternalStateRows(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		ExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, externalStateRow(t, 5, "gold")), false)},
		}},
	})

	external, err := runtime.ExternalState("/state")
	require.NoError(t, err)
	require.NoError(t, external.Set(key, ExternalState{}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)
	item := data.GetExternalStates()[0].GetStateItems()[0]
	require.True(t, item.GetReset_())
	require.Nil(t, item.State)

	empty := NewPayload(wire.Row{}, externalStateSchema())
	require.NoError(t, external.Set(key, ExternalState{Value: empty}))
	data, err = ResponseDataToProto(runtime, nil)
	require.NoError(t, err)

	item = data.GetExternalStates()[0].GetStateItems()[0]
	require.False(t, item.GetReset_())

	row, err := wire.UnmarshalRowProto(item.GetState())
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Empty(t, row)
}

func TestResponseDataToProtoWritesExternalStateRows(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, _ := processBatch(t, &companion.TReqProcessBatch{
		ExternalStates: []*companion.TState{{
			Name:       proto.String("/state"),
			Schema:     encodeSchema(t, externalStateSchema()),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, encodeRow(t, externalStateRow(t, 5, "gold")), false)},
		}},
	})

	external, err := runtime.ExternalState("/state")
	require.NoError(t, err)
	require.NoError(t, external.Set(key, ExternalState{Value: externalStateRow(t, 6, "platinum")}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)

	require.Len(t, data.GetExternalStates(), 1)
	require.Equal(t, "/state", data.GetExternalStates()[0].GetName())

	item := data.GetExternalStates()[0].GetStateItems()[0]
	row, err := wire.UnmarshalRowProto(item.GetState())
	require.NoError(t, err)

	count, err := NewPayload(row, externalStateSchema()).Int64("count")
	require.NoError(t, err)
	require.Equal(t, int64(6), count)
}

func TestResponseDataToProtoUsesExternalStateTypeV3(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	runtime, batch := processBatch(t, &companion.TReqProcessBatch{
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
		ExternalStates: []*companion.TState{{
			Name: proto.String("/state"),
			Schema: []byte(`[
				{name=tags;type=any;required=%true;type_v3={type_name=list;item=utf8}};
				{name=labels;type=any;type_v3={type_name=optional;item={type_name=list;item=utf8}}};
				{name=extra;type=any;type_v3={type_name=optional;item=yson}};
			]`),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, nil, false)},
		}},
	})

	state, err := OpenExternalState(runtime, "/state", batch.Messages[0])
	require.NoError(t, err)
	values := []string{"a", "b"}
	require.NoError(t, state.ConvertFrom(struct {
		Tags   []string `yson:"tags"`
		Labels []string `yson:"labels"`
		Extra  []string `yson:"extra"`
	}{values, values, values}))

	data, err := ResponseDataToProto(runtime, nil)
	require.NoError(t, err)
	item := data.GetExternalStates()[0].GetStateItems()[0]
	row, err := wire.UnmarshalRowProto(item.GetState())
	require.NoError(t, err)
	require.Len(t, row, 3)
	require.Equal(t, wire.TypeComposite, row[0].Type)
	require.Equal(t, wire.TypeComposite, row[1].Type)
	require.Equal(t, wire.TypeAny, row[2].Type)
}

func TestProcessBatchResponseSerializes(t *testing.T) {
	key := batchKey(t, 17, "user-1")
	requestID := guid.FromHalves(0xfeedfacecafebeef, 3)

	req := &companion.TReqProcessBatch{
		RequestId:     misc.NewProtoFromGUID(requestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		Messages:      []*companion.TReqProcessBatch_TExtendedMessage{clickMessage(t, "m-1", "http://a", key)},
		InternalStates: []*companion.TState{{
			Name:       proto.String("counters"),
			StateItems: []*companion.TStateItem{protoStateItem(t, key, []byte("stored"), false)},
		}},
	}

	runtime, batch := processBatch(t, req)

	computation := NewRowComputation("counter", RowFunc(
		func(_ context.Context, rt Runtime, msg ExtendedMessage, out OutputCollector) error {
			state, err := OpenRawState(rt, "counters", msg)
			if err != nil {
				return err
			}
			if err := state.Set(append(state.Or(nil), '!')); err != nil {
				return err
			}

			b, err := rt.MessageBuilder("clicks")
			if err != nil {
				return err
			}
			click, err := b.Set("url", "http://b").Finish()
			if err != nil {
				return err
			}
			out.AddMessage(click)
			out.AddTimer(TimerRequest{TriggerTimestamp: 1800})
			return nil
		}))

	results, err := computation.Process(context.Background(), runtime, batch)
	require.NoError(t, err)

	data, err := ResponseDataToProto(runtime, results)
	require.NoError(t, err)

	rsp := &companion.TRspProcessBatch{
		RequestId: misc.NewProtoFromGUID(requestID),
		JobId:     misc.NewProtoFromGUID(protoJobID),
		Data:      data,
		Metrics: &companion.TResponseMetrics{
			AllocatedBytes: proto.Int64(1024),
			CpuTimeNs:      proto.Int64(2048),
		},
		Status: companion.EResponseStatus_RS_OK.Enum(),
	}

	encoded, err := proto.Marshal(rsp)
	require.NoError(t, err)

	var decoded companion.TRspProcessBatch
	require.NoError(t, proto.Unmarshal(encoded, &decoded))

	require.Equal(t, requestID, misc.NewGUIDFromProto(decoded.GetRequestId()))
	require.Equal(t, [][]byte{[]byte("m-1")}, decoded.GetData().GetOutput()[0].GetParentIds())
	require.Equal(t, []byte("stored!"), decoded.GetData().GetInternalStates()[0].GetStateItems()[0].GetState())
}

func columnNames(s Schema) []string {
	names := make([]string, 0, s.Len())
	for _, column := range s.Columns() {
		names = append(names, column.Name)
	}
	return names
}
