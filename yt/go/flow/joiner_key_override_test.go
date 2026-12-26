package flow

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/schema"
)

// The joiners of tests/companion/all_states_cpp: the state is keyed on a hash of the join
// column, and that hash is an expression no companion can evaluate.
const joinersYSON = `{
	"/word-metadata" = {
		join_on = {
			key_schema_override = [
				{name = "hash"; type = "uint64"; required = %true; expression = "farm_hash(word)"};
				{name = "word"; type = "string"};
			];
		};
	};
	"/plain" = {
		join_on = {
			key_schema_override = [
				{name = "word"; type = "string"};
			];
		};
	};
	"/no-override" = {computation_id = "profiles"};
}`

func joinerStaticSpecYSON(groupBySchema string) string {
	return fmt.Sprintf(`{
		group_by_schema = %s;
		external_state_managers = {"/word-metadata" = {}};
		external_state_joiners = %s;
	}`, groupBySchema, joinersYSON)
}

// The computation groups by something the joiner key does not name, so the input's own key
// cannot address the joined state.
func joinerJob(t *testing.T, groupBySchema string) *Job {
	t.Helper()
	job, err := NewJob(
		guid.FromHalves(1, 2),
		"counter",
		testStreamSpecs(),
		[]byte(joinerStaticSpecYSON(groupBySchema)),
		[]byte(`{}`),
	)
	require.NoError(t, err)
	return job
}

func countKeyedRuntime(t *testing.T) *RequestRuntime {
	t.Helper()
	return NewRequestRuntime(joinerJob(t, `[{name = "count"; type = "int64"}]`))
}

func wordKeyedRuntime(t *testing.T) *RequestRuntime {
	t.Helper()
	return NewRequestRuntime(joinerJob(t, `[{name = "word"; type = "string"}]`))
}

func messageSchema() Schema {
	return NewSchema(schema.Schema{Columns: []schema.Column{
		{Name: "word", Type: schema.TypeString},
		{Name: "count", Type: schema.TypeInt64},
	}})
}

func joinerMessage(t *testing.T, r *RequestRuntime, word string, count int64) ExtendedMessage {
	t.Helper()
	payload, err := NewPayloadBuilder(messageSchema()).Set("word", word).Set("count", count).Finish()
	require.NoError(t, err)
	key, err := NewPayloadBuilder(r.KeySchema()).Set("count", count).Finish()
	require.NoError(t, err)
	return ExtendedMessage{Message: Message{Payload: payload}, Key: key}
}

// wireKey lays a joined-state key out the way the worker does: on the full override
// schema, delivered to the SDK bound to the group-by schema.
func wireKey(t *testing.T, r *RequestRuntime, word string, hash uint64) Payload {
	t.Helper()
	keySchema, ok := r.job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	key, err := NewPayloadBuilder(keySchema.Wire()).Set("hash", hash).Set("word", word).Finish()
	require.NoError(t, err)
	return NewPayload(key.Row(), r.KeySchema())
}

func loadJoined(t *testing.T, r *RequestRuntime, name string, key Payload, label string) {
	t.Helper()
	require.NoError(t, r.LoadJoinedExternalState(
		name, externalStateSchema(), key, ExternalState{Value: externalStateRow(t, 1, label)}))
}

func joinedLabel(t *testing.T, state JoinedExternalStateAccessor) (string, bool) {
	t.Helper()
	row, ok := state.Get()
	if !ok {
		return "", false
	}
	label, err := row.String("label")
	require.NoError(t, err)
	return label, true
}

func TestJobReadsJoinerKeySchemaOverride(t *testing.T) {
	job := joinerJob(t, `[{name = "count"; type = "int64"}]`)

	keySchema, ok := job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	require.Equal(t, []string{"hash", "word"}, columnNames(keySchema.Wire()))
	require.Equal(t, []string{"word"}, columnNames(keySchema.Stripped()))

	_, ok = job.JoinerKeySchema("/no-override")
	require.False(t, ok)

	_, ok = job.JoinerKeySchema("/unknown")
	require.False(t, ok)
}

func TestJoinedExternalStateResolvesOverrideKeyFromMessagePayload(t *testing.T) {
	r := countKeyedRuntime(t)
	loadJoined(t, r, "/word-metadata", wireKey(t, r, "hello", 42), "greeting")

	message := joinerMessage(t, r, "hello", 3)
	for _, input := range []Input{message, &message} {
		state, err := OpenJoinedExternalState(r, "/word-metadata", input)
		require.NoError(t, err, "%T", input)
		label, ok := joinedLabel(t, state)
		require.True(t, ok, "%T", input)
		require.Equal(t, "greeting", label)
	}
}

func TestJoinedExternalStateWithOverrideMissesUnknownKey(t *testing.T) {
	r := countKeyedRuntime(t)
	loadJoined(t, r, "/word-metadata", wireKey(t, r, "hello", 42), "greeting")

	state, err := OpenJoinedExternalState(r, "/word-metadata", joinerMessage(t, r, "bye", 3))
	require.NoError(t, err)
	_, ok := state.Get()
	require.False(t, ok)
	require.Equal(t, externalStateRow(t, 0, "default"), state.Or(externalStateRow(t, 0, "default")))
}

func TestJoinedExternalStateKeepsWireKeyAddressable(t *testing.T) {
	r := countKeyedRuntime(t)
	key := wireKey(t, r, "hello", 42)
	loadJoined(t, r, "/word-metadata", key, "greeting")

	holder, err := r.JoinedExternalState("/word-metadata")
	require.NoError(t, err)
	_, ok := holder.Get(key)
	require.True(t, ok)
	// The projection is an alias, not a second entry.
	require.Equal(t, 1, holder.Len())
	require.False(t, holder.HasModified())
}

func TestJoinedExternalStateOverrideWithoutExpressionColumns(t *testing.T) {
	r := countKeyedRuntime(t)
	keySchema, ok := r.job.JoinerKeySchema("/plain")
	require.True(t, ok)
	key, err := NewPayloadBuilder(keySchema.Wire()).Set("word", "hello").Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/plain", key, "greeting")

	state, err := OpenJoinedExternalState(r, "/plain", joinerMessage(t, r, "hello", 3))
	require.NoError(t, err)
	label, ok := joinedLabel(t, state)
	require.True(t, ok)
	require.Equal(t, "greeting", label)
}

func TestJoinedExternalStateKeepsKeyOffTheWireSchemaVerbatim(t *testing.T) {
	r := countKeyedRuntime(t)
	// A state the worker keyed on the group-by schema, not on the override: a joiner
	// sharing its name with such a state must not have its key re-laid-out.
	key, err := NewPayloadBuilder(r.KeySchema()).Set("count", int64(3)).Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", key, "three")

	state, err := OpenJoinedExternalState(r, "/word-metadata", joinerMessage(t, r, "hello", 3))
	require.NoError(t, err)
	_, ok := state.Get()
	require.False(t, ok)

	holder, err := r.JoinedExternalState("/word-metadata")
	require.NoError(t, err)
	_, ok = holder.Get(key)
	require.True(t, ok)
}

func TestJoinedExternalStateKeepsKeyOfAnotherArityVerbatim(t *testing.T) {
	r := NewRequestRuntime(joinerJob(t, `[
		{name = "count"; type = "int64"};
		{name = "region"; type = "string"};
		{name = "flag"; type = "boolean"};
	]`))
	// Another state the worker keyed on the group-by schema, whose second cell would pass
	// for the joiner's "word" column: only the arity tells the two layouts apart.
	key, err := NewPayloadBuilder(r.KeySchema()).
		Set("count", int64(3)).Set("region", "ru").Set("flag", true).Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", key, "region")

	state, err := OpenJoinedExternalState(r, "/word-metadata", joinerMessage(t, r, "ru", 3))
	require.NoError(t, err)
	_, ok := state.Get()
	require.False(t, ok)
}

func TestJoinedExternalStateWithOverrideRejectsInputWithoutTheKeyColumn(t *testing.T) {
	r := countKeyedRuntime(t)
	loadJoined(t, r, "/word-metadata", wireKey(t, r, "hello", 42), "greeting")

	// A timer resolves from its key, which the group-by schema leaves without "word".
	timer := Timer{Key: joinerMessage(t, r, "hello", 3).Key}
	for _, input := range []Input{timer, &timer} {
		_, err := OpenJoinedExternalState(r, "/word-metadata", input)
		require.ErrorIs(t, err, ErrColumnNotFound)
		require.ErrorContains(t, err, `"/word-metadata"`)
	}
}

func TestJoinedExternalStateResolvesTimerFromItsKey(t *testing.T) {
	r := wordKeyedRuntime(t)
	keySchema, ok := r.job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	key, err := NewPayloadBuilder(keySchema.Wire()).Set("hash", uint64(42)).Set("word", "hello").Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", NewPayload(key.Row(), r.KeySchema()), "greeting")

	timerKey, err := NewPayloadBuilder(r.KeySchema()).Set("word", "hello").Finish()
	require.NoError(t, err)

	timer := Timer{Key: timerKey}
	for _, input := range []Input{timer, &timer} {
		state, err := OpenJoinedExternalState(r, "/word-metadata", input)
		require.NoError(t, err, "%T", input)
		label, ok := joinedLabel(t, state)
		require.True(t, ok, "%T", input)
		require.Equal(t, "greeting", label)
	}
}

// A visit already carries the bucket key and the worker inserts it verbatim rather than
// projecting it onto the override, so the SDK must not project it either. The spec rejects
// a key-visitor stream feeding an override joiner, so the configuration cannot arise in
// production; this pins the parity.
func TestJoinedExternalStateDoesNotProjectVisits(t *testing.T) {
	r := countKeyedRuntime(t)
	keySchema, ok := r.job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	key, err := NewPayloadBuilder(keySchema.Wire()).Set("hash", uint64(42)).Set("word", "hello").Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", NewPayload(key.Row(), r.KeySchema()), "greeting")

	visitKey, err := NewPayloadBuilder(r.KeySchema()).Set("count", int64(1)).Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", visitKey, "one")
	visit := NewVisit(Meta{}, visitKey)
	for _, input := range []Input{visit, &visit} {
		state, err := OpenJoinedExternalState(r, "/word-metadata", input)
		require.NoError(t, err, "%T", input)
		label, ok := joinedLabel(t, state)
		require.True(t, ok, "%T", input)
		require.Equal(t, "one", label)
	}
}

func TestJoinedStateProviderFilterWithoutOverride(t *testing.T) {
	job, err := NewJob(guid.FromHalves(1, 2), "counter", StreamSpecs{}, []byte(`{
		group_by_schema = [{name=word;type=string}];
		external_state_joiners = {
			"/filtered" = {join_on = {key_provider_streams = [tick]}};
			"/empty" = {join_on = {key_provider_streams = []}};
		};
	}`), []byte(`{}`))
	require.NoError(t, err)
	rt := NewRequestRuntime(job)
	key := finish(t, NewPayloadBuilder(job.GroupBySchema()).Set("word", "x"))
	timer := Timer{Meta: Meta{StreamID: "tick"}, Key: key}
	loadJoined(t, rt, "/filtered", key, "hit")
	loadJoined(t, rt, "/empty", key, "hit")
	state, err := OpenJoinedExternalState(rt, "/filtered", &timer)
	require.NoError(t, err)
	_, ok := state.Get()
	require.True(t, ok)
	_, err = OpenJoinedExternalState(rt, "/empty", timer)
	require.ErrorContains(t, err, "key_provider_streams")
	timer.StreamID = "other"
	_, err = OpenJoinedExternalState(rt, "/filtered", timer)
	require.ErrorContains(t, err, "key_provider_streams")
}

func TestJoinedExternalStateWithoutOverrideResolvesByTheInputKey(t *testing.T) {
	r := countKeyedRuntime(t)
	message := joinerMessage(t, r, "hello", 3)
	loadJoined(t, r, "/no-override", message.Key, "three")

	state, err := OpenJoinedExternalState(r, "/no-override", message)
	require.NoError(t, err)
	label, ok := joinedLabel(t, state)
	require.True(t, ok)
	require.Equal(t, "three", label)

	missing, err := OpenJoinedExternalState(r, "/no-override", joinerMessage(t, r, "hello", 5))
	require.NoError(t, err)
	_, ok = missing.Get()
	require.False(t, ok)
}

// The worker sends an override joiner's entries keyed on the override schema, while the
// caller binds the incoming row to the computation's group-by schema. Left as is, the
// stored key reads its cells as the wrong columns.
func TestJoinedExternalStateBindsEntryKeyToTheWireSchema(t *testing.T) {
	r := countKeyedRuntime(t)
	keySchema, ok := r.job.JoinerKeySchema("/word-metadata")
	require.True(t, ok)
	key, err := NewPayloadBuilder(keySchema.Wire()).Set("hash", uint64(42)).Set("word", "hello").Finish()
	require.NoError(t, err)
	loadJoined(t, r, "/word-metadata", NewPayload(key.Row(), r.KeySchema()), "greeting")

	holder, err := externalHolder(r.joined, "/word-metadata", r.job.ValidateJoinedExternalStateName)
	require.NoError(t, err)
	keys, _ := collectStates(holder.All())
	require.Len(t, keys, 1)

	word, ok := keys[0].Value("word")
	require.True(t, ok)
	require.Equal(t, "hello", string(word.Bytes()))
}
