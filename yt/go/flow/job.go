package flow

import (
	"errors"
	"slices"
	"strings"
	"sync"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/wire"
	"go.ytsaurus.tech/yt/go/yson"
)

var (
	// ErrInvalidStateName reports an external state name that is not an absolute path.
	ErrInvalidStateName = xerrors.NewSentinel("invalid state name")

	// ErrUnknownState reports a state the computation spec does not declare.
	ErrUnknownState = xerrors.NewSentinel("undeclared state")

	// ErrParameterNotFound reports a parameter absent from a computation spec.
	ErrParameterNotFound = xerrors.NewSentinel("parameter not found")
)

// Parameters is the parameters map of a computation spec, left undecoded.
type Parameters map[string]yson.RawValue

// Has reports whether the named parameter is set.
func (p Parameters) Has(name string) bool {
	_, ok := p[name]
	return ok
}

// Names returns the names of the parameters set, sorted.
func (p Parameters) Names() []string {
	return sortedKeys(p)
}

// Get deserializes the named parameter into dst.
func (p Parameters) Get(name string, dst any) error {
	raw, ok := p[name]
	if !ok {
		return xerrors.Errorf("flow: %w: %q", ErrParameterNotFound, name)
	}
	if err := yson.Unmarshal(raw, dst); err != nil {
		return xerrors.Errorf("flow: parameter %q: %w", name, err)
	}
	return nil
}

type computationSpec struct {
	Parameters            Parameters               `yson:"parameters"`
	GroupBySchema         schema.Schema            `yson:"group_by_schema"`
	ExternalStateManagers map[string]yson.RawValue `yson:"external_state_managers"`
	ExternalStateJoiners  map[string]yson.RawValue `yson:"external_state_joiners"`
	// A pointer tells a missing key from an empty list.
	InputStreamIDs *[]string `yson:"input_stream_ids"`
}

type joinerSpec struct {
	JoinOn struct {
		KeySchemaOverride schema.Schema `yson:"key_schema_override"`
		// An explicit empty list excludes every stream.
		KeyProviderStreams *[]string `yson:"key_provider_streams"`
	} `yson:"join_on"`
}

type joinerConfig struct {
	keySchema          *JoinerKeySchema
	keyProviderStreams map[string]bool
}

// JoinerKeySchema is the key layout a joiner declares via join_on/key_schema_override.
//
// The worker keys the states of such a joiner on Wire, which routinely carries an
// expression column no companion can evaluate. Stripped is the same layout without those
// columns, and is what a companion addresses the states by. Dropping them merges no
// distinct keys: an expression may only read columns of its own schema, so every column
// an expression reads survives.
type JoinerKeySchema struct {
	wire     Schema
	stripped Schema
}

// Wire returns the layout the worker keys the joined states on.
func (s JoinerKeySchema) Wire() Schema {
	return s.wire
}

// Stripped returns the layout without expression columns.
func (s JoinerKeySchema) Stripped() Schema {
	return s.stripped
}

// Project returns the lookup key for a message payload, timer key or full wire key.
// It omits computed columns and normalizes composite cells to binary YSON.
func (s JoinerKeySchema) Project(source Payload) (Payload, error) {
	key, err := source.Project(s.stripped)
	if err != nil {
		return Payload{}, err
	}
	// The worker compares parsed YSON values, while the holder indexes encoded rows.
	for i, cell := range key.row {
		if cell.Type != wire.TypeComposite {
			continue
		}
		data, err := canonicalYSON(cell.Bytes())
		if err != nil {
			name, _ := s.stripped.ColumnName(i)
			return Payload{}, xerrors.Errorf("composite key column %q: %w", name, err)
		}
		key.row[i] = wire.NewComposite(cell.ID, data)
	}
	return key, nil
}

// Job is the configuration of one computation partition.
type Job struct {
	id            guid.GUID
	computationID string
	streams       StreamSpecs
	groupBySchema Schema

	staticParameters  Parameters
	dynamicParameters Parameters

	internalStates       []string
	externalStates       []string
	joinedExternalStates []string

	inputStreamIDs    []string
	hasInputStreamIDs bool

	companionResources []CompanionResourceReference
	joiners            map[string]joinerConfig
}

// NewJob parses the static and dynamic computation specs.
func NewJob(id guid.GUID, computationID string, streams StreamSpecs, staticSpec, dynamicSpec []byte) (*Job, error) {
	var static computationSpec
	if err := yson.Unmarshal(staticSpec, &static); err != nil {
		return nil, xerrors.Errorf("flow: job %v: parsing static spec: %w", id, err)
	}

	var dynamic computationSpec
	if err := yson.Unmarshal(dynamicSpec, &dynamic); err != nil {
		return nil, xerrors.Errorf("flow: job %v: parsing dynamic spec: %w", id, err)
	}

	internalStates, err := internalStateNames(static.Parameters)
	if err != nil {
		return nil, xerrors.Errorf("flow: job %v: %w", id, err)
	}
	groupBySchema := NewSchema(static.GroupBySchema)
	if err := groupBySchema.validate(); err != nil {
		return nil, xerrors.Errorf("flow: job %v: group-by schema: %w", id, err)
	}
	joiners, err := parseJoiners(static.ExternalStateJoiners)
	if err != nil {
		return nil, xerrors.Errorf("flow: job %v: %w", id, err)
	}

	job := &Job{
		id:                   id,
		computationID:        computationID,
		streams:              streams,
		groupBySchema:        groupBySchema,
		staticParameters:     static.Parameters,
		dynamicParameters:    dynamic.Parameters,
		internalStates:       internalStates,
		externalStates:       sortedKeys(static.ExternalStateManagers),
		joinedExternalStates: sortedKeys(static.ExternalStateJoiners),
		joiners:              joiners,
	}
	if static.InputStreamIDs != nil {
		job.inputStreamIDs = *static.InputStreamIDs
		job.hasInputStreamIDs = true
	}
	return job, nil
}

// ID returns the job id.
func (j *Job) ID() guid.GUID {
	return j.id
}

// ComputationID returns the id of the computation this job is a partition of.
func (j *Job) ComputationID() string {
	return j.computationID
}

// StreamSpecs returns the streams the job exchanges messages on.
func (j *Job) StreamSpecs() StreamSpecs {
	return j.streams
}

// GroupBySchema returns the key schema.
func (j *Job) GroupBySchema() Schema {
	return j.groupBySchema
}

// StaticParameters returns immutable static parameters.
func (j *Job) StaticParameters() Parameters {
	return j.staticParameters
}

// DynamicParameters returns immutable dynamic parameters.
func (j *Job) DynamicParameters() Parameters {
	return j.dynamicParameters
}

// inputStreams returns the input stream IDs and whether the static spec lists them.
func (j *Job) inputStreams() (ids []string, specified bool) {
	return j.inputStreamIDs, j.hasInputStreamIDs
}

// InternalStateNames returns sorted internal state names; callers must not modify the slice.
func (j *Job) InternalStateNames() []string {
	return j.internalStates
}

// ExternalStateNames returns sorted owned external state names; callers must not modify the slice.
func (j *Job) ExternalStateNames() []string {
	return j.externalStates
}

// JoinedExternalStateNames returns sorted joined state names; callers must not modify the slice.
func (j *Job) JoinedExternalStateNames() []string {
	return j.joinedExternalStates
}

// CompanionResources returns the exact companion resource instances this job
// requires; callers must not modify the slice.
func (j *Job) CompanionResources() []CompanionResourceReference {
	return j.companionResources
}

// JoinerKeySchema returns the key layout a joiner declares via join_on/key_schema_override.
// A joiner declaring none is addressed by the input's own key and reports false.
func (j *Job) JoinerKeySchema(name string) (keySchema JoinerKeySchema, ok bool) {
	if s := j.joiners[name].keySchema; s != nil {
		return *s, true
	}
	return JoinerKeySchema{}, false
}

// ValidateInternalStateName checks that an internal state is declared.
func (j *Job) ValidateInternalStateName(name string) error {
	if !slices.Contains(j.internalStates, name) {
		return xerrors.Errorf("flow: %w: internal state %q, declared: %v",
			ErrUnknownState, name, j.internalStates)
	}
	return nil
}

// ValidateExternalStateName checks that an owned external state is declared.
func (j *Job) ValidateExternalStateName(name string) error {
	if err := validateExternalStateName(name); err != nil {
		return err
	}
	if !slices.Contains(j.externalStates, name) {
		return xerrors.Errorf("flow: %w: external state %q, declared: %v",
			ErrUnknownState, name, j.externalStates)
	}
	return nil
}

// ValidateJoinedExternalStateName checks that a joined external state is declared.
func (j *Job) ValidateJoinedExternalStateName(name string) error {
	if err := validateExternalStateName(name); err != nil {
		return err
	}
	if !slices.Contains(j.joinedExternalStates, name) {
		return xerrors.Errorf("flow: %w: joined external state %q, declared: %v",
			ErrUnknownState, name, j.joinedExternalStates)
	}
	return nil
}

func validateExternalStateName(name string) error {
	switch {
	case name == "":
		return xerrors.Errorf("flow: %w: name is empty", ErrInvalidStateName)
	case !strings.HasPrefix(name, "/"):
		return xerrors.Errorf("flow: %w: %q does not start with '/'", ErrInvalidStateName, name)
	case name == "/":
		return xerrors.Errorf("flow: %w: %q is the root", ErrInvalidStateName, name)
	case strings.HasSuffix(name, "/"):
		return xerrors.Errorf("flow: %w: %q ends with '/'", ErrInvalidStateName, name)
	case strings.Contains(name, "//"):
		return xerrors.Errorf("flow: %w: %q contains two adjacent '/'", ErrInvalidStateName, name)
	}
	return nil
}

func internalStateNames(parameters Parameters) ([]string, error) {
	var names []string
	if err := parameters.Get("internal_states", &names); err != nil {
		if errors.Is(err, ErrParameterNotFound) {
			return nil, nil
		}
		return nil, err
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

func parseJoiners(specs map[string]yson.RawValue) (map[string]joinerConfig, error) {
	joiners := make(map[string]joinerConfig, len(specs))
	for name, raw := range specs {
		var spec joinerSpec
		if err := yson.Unmarshal(raw, &spec); err != nil {
			return nil, xerrors.Errorf("joined external state %q: %w", name, err)
		}
		var config joinerConfig
		if streams := spec.JoinOn.KeyProviderStreams; streams != nil {
			config.keyProviderStreams = make(map[string]bool, len(*streams))
			for _, stream := range *streams {
				config.keyProviderStreams[stream] = true
			}
		}
		if len(spec.JoinOn.KeySchemaOverride.Columns) != 0 {
			keySchema, err := newJoinerKeySchema(spec.JoinOn.KeySchemaOverride)
			if err != nil {
				return nil, xerrors.Errorf("joined external state %q: key schema override: %w", name, err)
			}
			config.keySchema = &keySchema
		}
		joiners[name] = config
	}
	return joiners, nil
}

func newJoinerKeySchema(table schema.Schema) (JoinerKeySchema, error) {
	stripped := table.Copy()
	stripped.Columns = slices.DeleteFunc(stripped.Columns, func(column schema.Column) bool {
		return column.Expression != ""
	})

	keySchema := JoinerKeySchema{wire: NewSchema(table), stripped: NewSchema(stripped)}
	if err := keySchema.wire.validate(); err != nil {
		return JoinerKeySchema{}, err
	}
	if err := keySchema.stripped.validate(); err != nil {
		return JoinerKeySchema{}, err
	}
	return keySchema, nil
}

func sortedKeys(m map[string]yson.RawValue) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// jobCache is the registry of jobs owned by the worker: entries are created
// and updated by PutJob and removed by RemoveJob, so an entry lives exactly as
// long as its job.
type jobCache struct {
	mu   sync.Mutex
	jobs map[guid.GUID]*cachedJob
}

type cachedJob struct {
	job                 *Job
	pendingCPUTime      int64
	lastRequestID       guid.GUID
	lastResponseCPUTime int64
	hasLastRequest      bool

	lastMemoryRequestID     guid.GUID
	lastResponseMemoryUsage int64
	hasLastMemoryRequest    bool
}

func newJobCache() *jobCache {
	return &jobCache{
		jobs: map[guid.GUID]*cachedJob{},
	}
}

func (c *jobCache) Get(id guid.GUID) (*Job, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.jobs[id]
	if !ok {
		return nil, false
	}
	return entry.job, true
}

// Put registers or replaces a job.
func (c *jobCache) Put(job *Job) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.jobs[job.ID()]; ok {
		entry.job = job
		return
	}
	c.jobs[job.ID()] = &cachedJob{job: job}
}

func (c *jobCache) AddCPUTime(id guid.GUID, cpuTime int64) {
	if cpuTime <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.jobs[id]
	if !ok {
		return
	}
	entry.pendingCPUTime += cpuTime
}

func (c *jobCache) ResponseCPUTime(id, requestID guid.GUID) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.jobs[id]
	if !ok {
		return 0
	}
	if entry.hasLastRequest && entry.lastRequestID == requestID {
		return entry.lastResponseCPUTime
	}

	cpuTime := entry.pendingCPUTime
	entry.pendingCPUTime = 0
	entry.lastRequestID = requestID
	entry.lastResponseCPUTime = cpuTime
	entry.hasLastRequest = true
	return cpuTime
}

func (c *jobCache) ResponseMemoryUsage(id, requestID guid.GUID, memoryUsage int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.jobs[id]
	if !ok {
		return 0
	}
	if entry.hasLastMemoryRequest && entry.lastMemoryRequestID == requestID {
		return entry.lastResponseMemoryUsage
	}

	entry.lastMemoryRequestID = requestID
	entry.lastResponseMemoryUsage = memoryUsage
	entry.hasLastMemoryRequest = true
	return memoryUsage
}

// Delete removes a job; unknown ids are ignored (removal is idempotent).
func (c *jobCache) Delete(id guid.GUID) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.jobs, id)
}

func (c *jobCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.jobs)
}

func (c *jobCache) ActiveIDs() []guid.GUID {
	c.mu.Lock()
	defer c.mu.Unlock()

	ids := make([]guid.GUID, 0, len(c.jobs))
	for id := range c.jobs {
		ids = append(ids, id)
	}
	return ids
}
