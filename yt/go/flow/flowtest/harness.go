// Package flowtest tests Flow computations without a cluster.
package flowtest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/flow"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/wire"
	"go.ytsaurus.tech/yt/go/yson"
)

// Row is a set of column values keyed by column name.
type Row map[string]any

// Options configures a Harness.
type Options struct {
	// Streams contains the computation streams.
	Streams map[string]flow.Schema

	// InputStreams lists the input streams of the static spec, which MinWatermark takes the
	// minimum over. Nil leaves them out of the spec, and MinWatermark takes every watermark set.
	InputStreams []string

	// KeySchema describes grouping keys.
	KeySchema flow.Schema

	// InternalStates contains declared internal state names.
	InternalStates []string

	// ExternalStates contains owned external state schemas.
	ExternalStates map[string]flow.Schema

	JoinedExternalStates map[string]flow.Schema

	// ExternalStateTimestamps configures timestamp columns for owned states by name.
	ExternalStateTimestamps map[string]flow.StateTimestamp

	// JoinedExternalStateTimestamps configures timestamp columns for joined states by name.
	JoinedExternalStateTimestamps map[string]flow.StateTimestamp
	// JoinerKeySchemas declares the join_on/key_schema_override of joined external states
	// that have one. A joined state left out is addressed by the computation's own key.
	JoinerKeySchemas map[string]flow.Schema

	// Parameters is the parameters map of the static spec, serialized as YSON.
	Parameters map[string]any

	DynamicParameters map[string]any

	// Resources contains companion-hosted resources by the alias the
	// computation reads them under via Runtime.GetResource.
	Resources map[string]flow.Resource

	// SwiftMap accepts only message inputs and forbids setting timers. Each output group needs
	// a parent. Set allow_batching_with_relaxed_guarantees to allow multiple parents.
	SwiftMap bool
}

// allowBatchingParameter is the swift-map hosting parameter permitting multi-parent output groups.
const allowBatchingParameter = "allow_batching_with_relaxed_guarantees"

// Harness runs one computation and preserves state between batches.
type Harness struct {
	tb          testing.TB
	computation *flow.Computation
	job         *flow.Job

	keySchema          flow.Schema
	streams            map[string]flow.Schema
	external           map[string]flow.Schema
	joined             map[string]flow.Schema
	externalTimestamps map[string]flow.StateTimestamp
	joinedTimestamps   map[string]flow.StateTimestamp
	resources          map[string]flow.Resource

	swiftMap      bool
	allowBatching bool

	watermarks       map[string]uint64
	systemWatermarks map[string]uint64

	internalStates map[string]*stateStore[flow.InternalState]
	externalStates map[string]*stateStore[flow.ExternalState]
	joinedStates   map[string]*stateStore[flow.ExternalState]
}

// New returns a harness driving computation under the given configuration.
func New(tb testing.TB, computation *flow.Computation, opts Options) *Harness {
	tb.Helper()

	if computation == nil {
		tb.Fatalf("flowtest: computation is nil")
		return nil
	}

	h := &Harness{
		tb:                 tb,
		computation:        computation,
		keySchema:          opts.KeySchema,
		streams:            maps.Clone(opts.Streams),
		external:           maps.Clone(opts.ExternalStates),
		joined:             maps.Clone(opts.JoinedExternalStates),
		externalTimestamps: maps.Clone(opts.ExternalStateTimestamps),
		joinedTimestamps:   maps.Clone(opts.JoinedExternalStateTimestamps),
		resources:          maps.Clone(opts.Resources),
		watermarks:         map[string]uint64{},
		systemWatermarks:   map[string]uint64{},
		internalStates:     map[string]*stateStore[flow.InternalState]{},
		externalStates:     map[string]*stateStore[flow.ExternalState]{},
		joinedStates:       map[string]*stateStore[flow.ExternalState]{},
		swiftMap:           opts.SwiftMap,
		allowBatching:      opts.Parameters[allowBatchingParameter] == true,
	}

	job, err := buildJob(computation.ID(), opts)
	if err != nil {
		tb.Fatalf("flowtest: %v", err)
		return nil
	}
	h.job = job

	return h
}

func buildJob(computationID string, opts Options) (*flow.Job, error) {
	streamIDs := make(map[string]int64, len(opts.Streams))
	streams := make([]flow.Stream, 0, len(opts.Streams))
	for specID, streamID := range slices.Sorted(maps.Keys(opts.Streams)) {
		streamIDs[streamID] = int64(specID)
		streams = append(streams, flow.NewStream(streamID, opts.Streams[streamID]))
	}

	parameters := maps.Clone(opts.Parameters)
	if parameters == nil {
		parameters = map[string]any{}
	}
	if len(opts.InternalStates) > 0 {
		parameters["internal_states"] = opts.InternalStates
	}

	joiners, err := joinerSpecs(opts.JoinedExternalStates, opts.JoinerKeySchemas)
	if err != nil {
		return nil, err
	}

	spec := map[string]any{
		"parameters":              parameters,
		"group_by_schema":         opts.KeySchema.Table(),
		"external_state_managers": stateSpecs(opts.ExternalStates),
		"external_state_joiners":  joiners,
	}
	if opts.InputStreams != nil {
		for _, streamID := range opts.InputStreams {
			if _, ok := opts.Streams[streamID]; !ok {
				return nil, xerrors.Errorf("input stream %q is not in Streams", streamID)
			}
		}
		spec["input_stream_ids"] = opts.InputStreams
	}
	staticSpec, err := yson.Marshal(spec)
	if err != nil {
		return nil, xerrors.Errorf("rendering the static spec: %w", err)
	}

	dynamicParameters := opts.DynamicParameters
	if dynamicParameters == nil {
		dynamicParameters = map[string]any{}
	}
	dynamicSpec, err := yson.Marshal(map[string]any{"parameters": dynamicParameters})
	if err != nil {
		return nil, xerrors.Errorf("rendering the dynamic spec: %w", err)
	}

	return flow.NewJob(guid.New(), computationID, flow.NewStreamSpecs(streamIDs, streams), staticSpec, dynamicSpec)
}

func stateSpecs(states map[string]flow.Schema) map[string]any {
	specs := make(map[string]any, len(states))
	for name := range states {
		specs[name] = map[string]any{}
	}
	return specs
}

func joinerSpecs(states map[string]flow.Schema, keySchemas map[string]flow.Schema) (map[string]any, error) {
	specs := stateSpecs(states)
	for _, name := range slices.Sorted(maps.Keys(keySchemas)) {
		if _, ok := states[name]; !ok {
			return nil, xerrors.Errorf("key schema override of an undeclared joined external state %q", name)
		}
		table := keySchemas[name].Table()
		// An override every column of which is computed would address every key alike.
		if !slices.ContainsFunc(table.Columns, func(column schema.Column) bool { return column.Expression == "" }) {
			return nil, xerrors.Errorf(
				"key schema override of the joined external state %q has no column an expression does not compute", name)
		}
		specs[name] = map[string]any{"join_on": map[string]any{"key_schema_override": table}}
	}
	return specs, nil
}

// Key builds a key of the configured key schema.
func (h *Harness) Key(fields Row) flow.Payload {
	h.tb.Helper()
	return h.payload(h.keySchema, fields, "key")
}

// JoinerKey builds a key of the key schema override a joined external state declares, the
// layout the worker keys such a state by. A column an expression computes may be left out:
// it takes no part in addressing the state.
func (h *Harness) JoinerKey(name string, fields Row) flow.Payload {
	h.tb.Helper()

	keySchema, ok := h.job.JoinerKeySchema(name)
	if !ok {
		h.tb.Fatalf("flowtest: joined external state %q declares no key schema override", name)
		return flow.Payload{}
	}
	return h.payload(keySchema.Wire(), fields, fmt.Sprintf("key of joined external state %q", name))
}

// Message builds an unkeyed message.
func (h *Harness) Message(streamID string, fields Row) flow.ExtendedMessage {
	h.tb.Helper()
	return h.KeyedMessage(streamID, flow.Payload{}, fields)
}

// KeyedMessage builds a keyed message.
func (h *Harness) KeyedMessage(streamID string, key flow.Payload, fields Row) flow.ExtendedMessage {
	h.tb.Helper()

	stream, ok := h.streams[streamID]
	if !ok {
		h.tb.Fatalf("flowtest: unknown stream %q, declared: %v", streamID, slices.Sorted(maps.Keys(h.streams)))
		return flow.ExtendedMessage{}
	}
	specID, _ := h.job.StreamSpecs().SpecID(streamID)

	return flow.ExtendedMessage{
		Message: flow.Message{
			Meta: flow.Meta{
				ID:           guid.New().String(),
				StreamID:     streamID,
				StreamSpecID: specID,
			},
			Payload: h.payload(stream, fields, fmt.Sprintf("message on stream %q", streamID)),
		},
		Key: key,
	}
}

// Timer builds a timer firing for a key.
func (h *Harness) Timer(key flow.Payload, triggerTimestamp uint64) flow.Timer {
	h.tb.Helper()
	return flow.Timer{
		Meta:             flow.Meta{ID: guid.New().String(), StreamSpecID: flow.NoStreamSpecID},
		TriggerTimestamp: triggerTimestamp,
		Key:              key,
	}
}

// Visit builds a visit of a key emitted by a key-visitor stream.
func (h *Harness) Visit(key flow.Payload) flow.Visit {
	h.tb.Helper()
	return flow.NewVisit(flow.Meta{ID: guid.New().String()}, key)
}

// SetWatermark records a stream event watermark for subsequent runs.
func (h *Harness) SetWatermark(streamID string, watermark uint64) {
	h.tb.Helper()

	if !h.requireStream(streamID) {
		return
	}
	h.watermarks[streamID] = watermark
}

// SetSystemWatermark records a stream system watermark for subsequent runs.
func (h *Harness) SetSystemWatermark(streamID string, watermark uint64) {
	h.tb.Helper()

	if !h.requireStream(streamID) {
		return
	}
	h.systemWatermarks[streamID] = watermark
}

func (h *Harness) requireStream(streamID string) bool {
	h.tb.Helper()

	if _, ok := h.streams[streamID]; !ok {
		h.tb.Fatalf("flowtest: unknown stream %q, declared: %v", streamID, slices.Sorted(maps.Keys(h.streams)))
		return false
	}
	return true
}

// PutInternalState stores the bytes an internal state holds for a key before the run.
func (h *Harness) PutInternalState(name string, key flow.Payload, data []byte) {
	h.tb.Helper()

	if err := h.job.ValidateInternalStateName(name); err != nil {
		h.tb.Fatalf("flowtest: %v", err)
		return
	}
	storeFor(h.internalStates, name).put(h.stateKey(key), key, flow.InternalState{Data: data})
}

// PutInternalStateYSON stores an internal state as YSON.
func (h *Harness) PutInternalStateYSON(name string, key flow.Payload, value any) {
	h.tb.Helper()

	data, err := yson.MarshalFormat(value, yson.FormatBinary)
	if err != nil {
		h.tb.Fatalf("flowtest: internal state %q: %v", name, err)
		return
	}
	h.PutInternalState(name, key, data)
}

// PutInternalStateProto stores an internal state as protobuf.
func (h *Harness) PutInternalStateProto(name string, key flow.Payload, value proto.Message) {
	h.tb.Helper()

	data, err := proto.Marshal(value)
	if err != nil {
		h.tb.Fatalf("flowtest: internal state %q: %v", name, err)
		return
	}
	h.PutInternalState(name, key, data)
}

// PutExternalState stores an owned external state row.
func (h *Harness) PutExternalState(name string, key flow.Payload, fields Row) {
	h.tb.Helper()

	stateSchema, ok := h.external[name]
	if !ok {
		h.tb.Fatalf("flowtest: unknown external state %q, declared: %v", name, slices.Sorted(maps.Keys(h.external)))
		return
	}
	value := flow.ExternalState{Value: h.payload(stateSchema, fields, fmt.Sprintf("external state %q", name))}
	storeFor(h.externalStates, name).put(h.stateKey(key), key, value)
}

// PutJoinedExternalState stores the row a joined external state holds for a key.
func (h *Harness) PutJoinedExternalState(name string, key flow.Payload, fields Row) {
	h.tb.Helper()

	stateSchema, ok := h.joined[name]
	if !ok {
		h.tb.Fatalf("flowtest: unknown joined external state %q, declared: %v",
			name, slices.Sorted(maps.Keys(h.joined)))
		return
	}
	value := flow.ExternalState{Value: h.payload(stateSchema, fields, fmt.Sprintf("joined external state %q", name))}
	storeFor(h.joinedStates, name).put(h.joinerStateKey(name, key), key, value)
}

// Process runs one batch and fails the test on error.
func (h *Harness) Process(inputs ...flow.Input) *Response {
	h.tb.Helper()

	response, err := h.process(inputs)
	if err != nil {
		h.tb.Fatalf("flowtest: %v", err)
		return nil
	}
	return response
}

// ProcessError runs one batch and returns its expected error.
func (h *Harness) ProcessError(inputs ...flow.Input) error {
	h.tb.Helper()

	if _, err := h.process(inputs); err != nil {
		return err
	}
	h.tb.Fatalf("flowtest: computation %q processed the batch without an error", h.computation.ID())
	return nil
}

func (h *Harness) process(inputs []flow.Input) (*Response, error) {
	batch := h.batch(inputs)

	if err := h.checkSwiftMapBatch(batch); err != nil {
		return nil, err
	}

	runtime := flow.NewRequestRuntime(h.job)
	runtime.SetResources(h.resources)
	for _, streamID := range slices.Sorted(maps.Keys(h.watermarks)) {
		runtime.SetWatermark(streamID, h.watermarks[streamID])
	}
	for _, streamID := range slices.Sorted(maps.Keys(h.systemWatermarks)) {
		runtime.SetSystemWatermark(streamID, h.systemWatermarks[streamID])
	}
	if err := h.loadStates(runtime, batch); err != nil {
		return nil, err
	}

	results, err := h.computation.Process(context.Background(), runtime, batch)
	if err != nil {
		return nil, err
	}

	if err := h.checkSwiftMapResults(results); err != nil {
		return nil, err
	}

	// The wire form is rendered and dropped: it is where a message on an undeclared stream
	// and an unencodable key are refused.
	if _, err := flow.ResponseDataToProto(runtime, results); err != nil {
		return nil, err
	}

	h.applyStates(runtime)

	return &Response{tb: h.tb, results: results, runtime: runtime}, nil
}

// checkSwiftMapBatch mirrors swift-map hosting, which forwards only messages to the computation.
func (h *Harness) checkSwiftMapBatch(batch flow.Batch) error {
	if !h.swiftMap {
		return nil
	}
	if len(batch.Timers) > 0 || len(batch.Visits) > 0 {
		return xerrors.Errorf("swift map hosting delivers only messages to the computation, got %d timers and %d visits",
			len(batch.Timers), len(batch.Visits))
	}
	return nil
}

// checkSwiftMapResults mirrors the worker-side lineage rules of swift-map hosting.
func (h *Harness) checkSwiftMapResults(results []flow.OutputGroup) error {
	if !h.swiftMap {
		return nil
	}
	for _, group := range results {
		if len(group.Timers) > 0 {
			return xerrors.New("timers are not supported in a swift map computation")
		}
		if len(group.ParentIDs) == 0 {
			return xerrors.New("swift map hosting requires at least one parent message per output group")
		}
		if len(group.ParentIDs) > 1 && !h.allowBatching {
			return xerrors.Errorf(
				"output group merges %d parents; a swift map job rejects such output with %q unless the computation parameter %q is set to true",
				len(group.ParentIDs),
				"Message should have exactly one parent message (not timer)",
				allowBatchingParameter)
		}
	}
	return nil
}

func (h *Harness) batch(inputs []flow.Input) flow.Batch {
	var batch flow.Batch
	for i, input := range inputs {
		switch input := input.(type) {
		case flow.ExtendedMessage:
			batch.Messages = append(batch.Messages, input)
		case flow.Timer:
			batch.Timers = append(batch.Timers, input)
		case flow.Visit:
			batch.Visits = append(batch.Visits, input)
		default:
			h.tb.Fatalf("flowtest: input %d is a %T, want a message, a timer or a visit", i, input)
			return flow.Batch{}
		}
	}
	return batch
}

func (h *Harness) loadStates(runtime *flow.RequestRuntime, batch flow.Batch) error {
	keys := h.batchKeys(batch)

	for _, name := range slices.Sorted(maps.Keys(h.externalTimestamps)) {
		if err := runtime.LoadExternalStateTimestamp(name, h.external[name], h.externalTimestamps[name]); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(h.joinedTimestamps)) {
		if err := runtime.LoadJoinedExternalStateTimestamp(name, h.joined[name], h.joinedTimestamps[name]); err != nil {
			return err
		}
	}

	for _, name := range slices.Sorted(maps.Keys(h.internalStates)) {
		stored := h.internalStates[name]
		for _, key := range keys {
			entry, ok := stored.get(h.stateKey(key))
			if !ok {
				continue
			}
			if err := runtime.LoadInternalState(name, key, entry.value); err != nil {
				return err
			}
		}
	}

	// The worker delivers every batch key of an external state, seeded or not;
	// a key with no stored row travels as a row with every value null.
	for _, name := range slices.Sorted(maps.Keys(h.external)) {
		stateSchema := h.external[name]
		stored := storeFor(h.externalStates, name)
		for _, key := range keys {
			entry, ok := stored.get(h.stateKey(key))
			if !ok {
				entry.value = flow.ExternalState{Value: h.nullRow(stateSchema, name)}
			}
			if err := runtime.LoadExternalState(name, stateSchema, key, entry.value); err != nil {
				return err
			}
		}
	}

	for _, name := range slices.Sorted(maps.Keys(h.joined)) {
		stateSchema := h.joined[name]
		stored := storeFor(h.joinedStates, name)
		for _, lookup := range h.joinerKeys(name, batch, keys) {
			entry, ok := stored.get(h.stateKey(lookup))
			if !ok {
				entry.key = lookup
				entry.value = flow.ExternalState{Value: h.nullRow(stateSchema, name)}
			}
			// The worker delivers every state key laid out on the group-by schema, whatever
			// layout it holds the state by; only the arity tells an override key apart.
			key := flow.NewPayload(entry.key.Row(), h.keySchema)
			if err := runtime.LoadJoinedExternalState(name, stateSchema, key, entry.value); err != nil {
				return err
			}
		}
	}

	return nil
}

// joinerKeys returns the keys a joined state is looked up by in one batch: the input keys, or,
// for a joiner declaring a key schema override, the key every input resolves to.
func (h *Harness) joinerKeys(name string, batch flow.Batch, keys []flow.Payload) []flow.Payload {
	h.tb.Helper()

	keySchema, ok := h.job.JoinerKeySchema(name)
	if !ok {
		return keys
	}

	var resolved []flow.Payload
	seen := map[string]bool{}
	addKey := func(key flow.Payload) {
		encoded := h.stateKey(key)
		if seen[encoded] {
			return
		}
		seen[encoded] = true
		resolved = append(resolved, key)
	}
	addProjected := func(source flow.Payload) {
		key, err := source.Project(keySchema.Stripped())
		if err != nil {
			// The input carries no such key; the lookup itself reports that to the computation.
			return
		}
		addKey(key)
	}

	// A message joins on its payload and a timer on its key; a visit already carries the bucket
	// key, which the worker inserts verbatim rather than projecting.
	for _, message := range batch.Messages {
		addProjected(message.Payload)
	}
	for _, timer := range batch.Timers {
		addProjected(timer.Key)
	}
	for _, visit := range batch.Visits {
		addKey(visit.Key)
	}
	return resolved
}

func (h *Harness) applyStates(runtime *flow.RequestRuntime) {
	for holder := range runtime.ModifiedInternalStates() {
		applyModified(h, h.internalStates, holder, func(value flow.InternalState) bool { return value.Reset })
	}

	for holder := range runtime.ModifiedExternalStates() {
		applyModified(h, h.externalStates, holder, func(value flow.ExternalState) bool { return value.Reset })
	}
}

func applyModified[T flow.StateValue[T]](
	h *Harness,
	stores map[string]*stateStore[T],
	holder *flow.StatesHolder[T],
	reset func(T) bool,
) {
	stored := storeFor(stores, holder.Name())
	for key, value := range holder.Modified() {
		encoded := h.stateKey(key)
		if reset(value) {
			stored.delete(encoded)
			continue
		}
		stored.put(encoded, key, value)
	}
}

func (h *Harness) batchKeys(batch flow.Batch) []flow.Payload {
	var keys []flow.Payload
	seen := map[string]bool{}

	add := func(key flow.Payload) {
		encoded := h.stateKey(key)
		if seen[encoded] {
			return
		}
		seen[encoded] = true
		keys = append(keys, key)
	}

	for _, msg := range batch.Messages {
		add(msg.Key)
	}
	for _, timer := range batch.Timers {
		add(timer.Key)
	}
	for _, visit := range batch.Visits {
		add(visit.Key)
	}
	return keys
}

func (h *Harness) payload(s flow.Schema, fields Row, what string) flow.Payload {
	h.tb.Helper()

	b := flow.NewPayloadBuilder(s)
	for _, column := range slices.Sorted(maps.Keys(fields)) {
		b.Set(column, fields[column])
	}

	p, err := b.Finish()
	if err != nil {
		h.tb.Fatalf("flowtest: %s: %v", what, err)
		return flow.Payload{}
	}
	return p
}

func (h *Harness) nullRow(s flow.Schema, state string) flow.Payload {
	h.tb.Helper()
	return h.payload(s, Row{}, fmt.Sprintf("state %q", state))
}

// sameColumns reports whether two schemas name the same columns in the same order.
func sameColumns(a, b flow.Schema) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i, column := range a.Columns() {
		if column.Name != b.Columns()[i].Name {
			return false
		}
	}
	return true
}

// joinerStateKey indexes a joined state by the key a lookup resolves to: the input's own key,
// or, under a key schema override, that override without the columns an expression computes.
func (h *Harness) joinerStateKey(name string, key flow.Payload) string {
	h.tb.Helper()

	keySchema, ok := h.job.JoinerKeySchema(name)
	if !ok {
		return h.stateKey(key)
	}
	// Unlike the SDK, which sees only the wire row, the harness knows the schema the caller
	// built the key on, so it can reject a key of the right arity but the wrong layout.
	if !sameColumns(key.Schema(), keySchema.Wire()) {
		h.tb.Fatalf("flowtest: joined external state %q is keyed by its key schema override, "+
			"build the key with JoinerKey", name)
		return ""
	}
	stripped, err := key.Project(keySchema.Stripped())
	if err != nil {
		h.tb.Fatalf("flowtest: joined external state %q: %v", name, err)
		return ""
	}
	return h.stateKey(stripped)
}

func (h *Harness) stateKey(key flow.Payload) string {
	encoded, err := wire.MarshalRowProto(key.Row())
	if err != nil {
		h.tb.Fatalf("flowtest: unusable key: %v", err)
		return ""
	}
	return string(encoded)
}

func storeFor[T any](stores map[string]*stateStore[T], name string) *stateStore[T] {
	store, ok := stores[name]
	if !ok {
		store = &stateStore[T]{index: map[string]int{}}
		stores[name] = store
	}
	return store
}

type stateStore[T any] struct {
	index   map[string]int
	entries []stateEntry[T]
}

type stateEntry[T any] struct {
	encoded string
	key     flow.Payload
	value   T
}

func (s *stateStore[T]) get(encoded string) (stateEntry[T], bool) {
	i, ok := s.index[encoded]
	if !ok {
		return stateEntry[T]{}, false
	}
	return s.entries[i], true
}

func (s *stateStore[T]) put(encoded string, key flow.Payload, value T) {
	entry := stateEntry[T]{encoded: encoded, key: key, value: value}
	if i, ok := s.index[encoded]; ok {
		s.entries[i] = entry
		return
	}
	s.index[encoded] = len(s.entries)
	s.entries = append(s.entries, entry)
}

func (s *stateStore[T]) delete(encoded string) {
	i, ok := s.index[encoded]
	if !ok {
		return
	}
	s.entries = slices.Delete(s.entries, i, i+1)

	s.index = make(map[string]int, len(s.entries))
	for i := range s.entries {
		s.index[s.entries[i].encoded] = i
	}
}

// Schema builds a table schema from name:type columns.
func Schema(columns ...string) flow.Schema {
	table := schema.Schema{Columns: make([]schema.Column, 0, len(columns))}

	for _, column := range columns {
		name, typeName, ok := strings.Cut(column, ":")
		if !ok {
			panic(fmt.Sprintf("flowtest: column %q is not spelled name:type", column))
		}
		columnType, err := parseType(typeName)
		if err != nil {
			panic(fmt.Sprintf("flowtest: column %q: %v", column, err))
		}
		table.Columns = append(table.Columns, schema.Column{Name: name, Type: columnType})
	}

	return flow.NewSchema(table)
}

// JoinerKeySchema builds the key schema override of a joined external state from columns
// spelled "name type [required] [expression <expr>]", e.g. "hash uint64 expression farm_hash(word)".
func JoinerKeySchema(columns ...string) flow.Schema {
	table := schema.Schema{Columns: make([]schema.Column, 0, len(columns))}

	for _, column := range columns {
		parsed, err := parseKeyColumn(column)
		if err != nil {
			panic(fmt.Sprintf("flowtest: column %q: %v", column, err))
		}
		table.Columns = append(table.Columns, parsed)
	}

	return flow.NewSchema(table)
}

func parseKeyColumn(column string) (schema.Column, error) {
	fields := strings.Fields(column)
	if len(fields) < 2 {
		return schema.Column{}, xerrors.New(`want "name type [required] [expression <expr>]"`)
	}
	columnType, err := parseType(fields[1])
	if err != nil {
		return schema.Column{}, err
	}

	parsed := schema.Column{Name: fields[0], Type: columnType}
	rest := fields[2:]
	for len(rest) > 0 {
		switch rest[0] {
		case "required":
			parsed.Required = true
			rest = rest[1:]
		case "expression":
			if len(rest) == 1 {
				return schema.Column{}, xerrors.New(`"expression" is not followed by an expression`)
			}
			parsed.Expression = strings.Join(rest[1:], " ")
			rest = nil
		default:
			return schema.Column{}, xerrors.Errorf("unknown modifier %q", rest[0])
		}
	}
	return parsed, nil
}

// SchemaOf infers a table schema from a struct.
func SchemaOf(v any) flow.Schema {
	table, err := schema.Infer(v)
	if err != nil {
		panic(fmt.Sprintf("flowtest: %v", err))
	}
	return flow.NewSchema(table)
}

func parseType(name string) (schema.Type, error) {
	encoded, err := yson.Marshal(name)
	if err != nil {
		return "", err
	}

	var parsed schema.ComplexType
	if err := yson.Unmarshal(encoded, &parsed); err != nil {
		return "", err
	}

	columnType, ok := parsed.(schema.Type)
	if !ok {
		return "", xerrors.Errorf("%q is not a primitive type", name)
	}

	_, ok = flow.NewSchema(schema.Schema{Columns: []schema.Column{{Type: columnType}}}).ColumnType(0)
	if !ok {
		return "", xerrors.Errorf("unknown type %q", name)
	}
	return columnType, nil
}

// ToRow decodes the non-null cells of a payload.
func ToRow(p flow.Payload) Row {
	fields := Row{}

	for _, column := range p.Columns() {
		value, ok := p.Value(column)
		if !ok {
			continue
		}
		switch value.Type {
		case wire.TypeInt64:
			fields[column] = value.Int64()
		case wire.TypeUint64:
			fields[column] = value.Uint64()
		case wire.TypeFloat64:
			fields[column] = value.Float64()
		case wire.TypeBool:
			fields[column] = value.Bool()
		case wire.TypeBytes:
			fields[column] = string(value.Bytes())
		case wire.TypeAny, wire.TypeComposite:
			fields[column] = value.Bytes()
		}
	}

	return fields
}
