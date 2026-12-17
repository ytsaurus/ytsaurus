package flow

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/yson"
)

// resourceCommandOutcome is the outcome of one resource command; user-code
// failures travel in-band.
type resourceCommandOutcome struct {
	status       companion.EResourceExecuteStatus
	errorMessage string
}

func resourceOK() resourceCommandOutcome {
	return resourceCommandOutcome{status: companion.EResourceExecuteStatus_RES_OK}
}

func resourceFailure(
	status companion.EResourceExecuteStatus,
	format string,
	args ...any,
) resourceCommandOutcome {
	return resourceCommandOutcome{status: status, errorMessage: fmt.Sprintf(format, args...)}
}

func resourceError(err error) resourceCommandOutcome {
	return resourceCommandOutcome{
		status:       companion.EResourceExecuteStatus_RES_ERROR,
		errorMessage: err.Error(),
	}
}

// appliedSpecs is the canonical binary YSON of the specs the current instance
// was initialized from. Both sides of every comparison go through the same
// serialization, so byte equality is exact.
type appliedSpecs struct {
	spec        []byte
	dynamicSpec []byte

	// revision is empty when the argument carries no resource_revision.
	revision []byte
}

// resourceInitArg is the parsed argument of the init command; field names
// mirror TInitResourceCommandArg.
type resourceInitArg struct {
	specParameters          Parameters
	dynamicSpecParameters   Parameters
	incarnationID           guid.GUID
	incarnationGeneration   uint64
	configurationGeneration uint64
	targetRevision          *ResourceRevision
	dependencies            []CompanionResourceReference
	applied                 appliedSpecs
}

func (arg *resourceInitArg) resourceContext(
	resourceID string,
	parameters Parameters,
	dependencies map[string]Resource,
) *ResourceContext {
	return &ResourceContext{
		ResourceID:            resourceID,
		Parameters:            parameters,
		DynamicParameters:     arg.dynamicSpecParameters,
		Dependencies:          dependencies,
		IncarnationID:         arg.incarnationID,
		IncarnationGeneration: arg.incarnationGeneration,
		TargetRevision:        arg.targetRevision,
	}
}

type rawResourceReference struct {
	ResourceID              string  `yson:"resource_id"`
	IncarnationID           string  `yson:"incarnation_id"`
	ConfigurationGeneration uint64  `yson:"configuration_generation"`
	Alias                   *string `yson:"alias"`
}

type rawResourceInitArg struct {
	Spec                    yson.RawValue          `yson:"spec"`
	DynamicSpec             yson.RawValue          `yson:"dynamic_spec"`
	IncarnationID           string                 `yson:"incarnation_id"`
	IncarnationGeneration   uint64                 `yson:"incarnation_generation"`
	ConfigurationGeneration uint64                 `yson:"configuration_generation"`
	Dependencies            []rawResourceReference `yson:"dependencies"`
	ResourceRevision        yson.RawValue          `yson:"resource_revision"`
}

type rawResourceUnloadArg struct {
	IncarnationID *string `yson:"incarnation_id"`
}

// canonicalYSON re-marshals a parsed value into canonical binary YSON; an
// absent value canonicalizes to an entity.
func canonicalYSON(raw yson.RawValue) ([]byte, error) {
	var value any
	if raw != nil {
		if err := yson.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
	}
	return yson.MarshalFormat(value, yson.FormatBinary)
}

func specParameters(raw yson.RawValue) (Parameters, error) {
	if raw == nil {
		return Parameters{}, nil
	}
	var spec struct {
		Parameters Parameters `yson:"parameters"`
	}
	if err := yson.Unmarshal(raw, &spec); err != nil {
		return nil, err
	}
	if spec.Parameters == nil {
		return Parameters{}, nil
	}
	return spec.Parameters, nil
}

func parseResourceInitArg(argument []byte) (*resourceInitArg, error) {
	if len(argument) == 0 {
		return nil, xerrors.New("resource command argument is required")
	}
	var raw rawResourceInitArg
	if err := yson.Unmarshal(argument, &raw); err != nil {
		return nil, xerrors.Errorf("parsing init argument: %w", err)
	}

	incarnationID, err := guid.ParseString(raw.IncarnationID)
	if err != nil {
		return nil, xerrors.Errorf("parsing incarnation id %q: %w", raw.IncarnationID, err)
	}

	arg := &resourceInitArg{
		incarnationID:           incarnationID,
		incarnationGeneration:   raw.IncarnationGeneration,
		configurationGeneration: raw.ConfigurationGeneration,
	}

	if arg.specParameters, err = specParameters(raw.Spec); err != nil {
		return nil, xerrors.Errorf("parsing spec: %w", err)
	}
	if arg.dynamicSpecParameters, err = specParameters(raw.DynamicSpec); err != nil {
		return nil, xerrors.Errorf("parsing dynamic spec: %w", err)
	}

	arg.dependencies = make([]CompanionResourceReference, 0, len(raw.Dependencies))
	for _, node := range raw.Dependencies {
		dependencyIncarnationID, err := guid.ParseString(node.IncarnationID)
		if err != nil {
			return nil, xerrors.Errorf("parsing dependency %q incarnation id %q: %w",
				node.ResourceID, node.IncarnationID, err)
		}
		reference := CompanionResourceReference{
			ResourceID:              node.ResourceID,
			IncarnationID:           dependencyIncarnationID,
			ConfigurationGeneration: node.ConfigurationGeneration,
		}
		if node.Alias != nil {
			reference.Alias = *node.Alias
			reference.HasAlias = true
		}
		arg.dependencies = append(arg.dependencies, reference)
	}

	if arg.applied.spec, err = canonicalYSON(raw.Spec); err != nil {
		return nil, xerrors.Errorf("canonicalizing spec: %w", err)
	}
	if arg.applied.dynamicSpec, err = canonicalYSON(raw.DynamicSpec); err != nil {
		return nil, xerrors.Errorf("canonicalizing dynamic spec: %w", err)
	}
	if raw.ResourceRevision != nil {
		if err := yson.Unmarshal(raw.ResourceRevision, &arg.targetRevision); err != nil {
			return nil, xerrors.Errorf("parsing resource revision: %w", err)
		}
		// Compare the entire wire revision, including fields the hooks do not use.
		if arg.applied.revision, err = canonicalYSON(raw.ResourceRevision); err != nil {
			return nil, xerrors.Errorf("canonicalizing resource revision: %w", err)
		}
	}

	return arg, nil
}

func parseResourceUnloadArg(argument []byte) (guid.GUID, error) {
	if len(argument) == 0 {
		return guid.GUID{}, xerrors.New("resource command argument is required")
	}
	var raw rawResourceUnloadArg
	if err := yson.Unmarshal(argument, &raw); err != nil {
		return guid.GUID{}, xerrors.Errorf("parsing unload argument: %w", err)
	}
	if raw.IncarnationID == nil {
		return guid.GUID{}, xerrors.New("unload argument does not carry an incarnation id")
	}
	incarnationID, err := guid.ParseString(*raw.IncarnationID)
	if err != nil {
		return guid.GUID{}, xerrors.Errorf("parsing incarnation id %q: %w", *raw.IncarnationID, err)
	}
	return incarnationID, nil
}

type resourceState int

const (
	resourceStateRegistered resourceState = iota
	resourceStateInitialized
	resourceStateReconfiguring
	resourceStateReconfigureFailed
)

// resourceHandle is a reference-counted holder of one hosted instance.
//
// Keeps the instance usable until its last holder lets go, then runs the unload
// hook exactly once. The store holds one reference while the instance is
// published, and every acquisition adds one.
type resourceHandle struct {
	resource   Resource
	resourceID string
	logger     log.Structured

	references atomic.Int64

	// dependencyHandles are the references this instance holds on the
	// dependencies it was built from. They are dropped only after this
	// instance's own hook has run, so a dependency outlives its dependents.
	dependencyHandles []*resourceHandle
}

func newResourceHandle(
	resource Resource,
	resourceID string,
	logger log.Structured,
	dependencyHandles []*resourceHandle,
) *resourceHandle {
	h := &resourceHandle{
		resource:          resource,
		resourceID:        resourceID,
		logger:            logger,
		dependencyHandles: dependencyHandles,
	}
	h.references.Store(1)
	return h
}

// The caller holds stateMu, so the store still owns a reference.
func (h *resourceHandle) retain() {
	h.references.Add(1)
}

// The last holder runs the hook before releasing the dependencies.
func (h *resourceHandle) release() {
	if h == nil || h.references.Add(-1) != 0 {
		return
	}
	defer releaseAll(h.dependencyHandles)
	runUnloadHook(h.resource, h.resourceID, h.logger)
}

func releaseAll(handles []*resourceHandle) {
	for _, handle := range handles {
		handle.release()
	}
}

// resourceLease keeps the instances a batch resolved usable until it is
// released, whatever happened to the resources meanwhile.
type resourceLease struct {
	resources map[string]Resource
	handles   []*resourceHandle
}

// emptyResourceLease serves every batch whose job requires no resources; it is
// shared, so Release must never write to it.
var emptyResourceLease = &resourceLease{}

// Resources returns the leased instances by the alias they are exposed under.
func (l *resourceLease) Resources() map[string]Resource {
	return l.resources
}

// Release drops the references the lease holds; releasing twice is a no-op.
func (l *resourceLease) Release() {
	// The empty-handles check doubles as the shared-lease guard: the shared
	// empty lease is only ever read, so releasing it concurrently is safe.
	if len(l.handles) == 0 {
		return
	}
	handles := l.handles
	l.handles = nil
	releaseAll(handles)
}

// resourceEntry is the per-resource-id store entry.
//
// lifecycleMu admits one lifecycle command at a time (Load may block) and guards
// the first group of fields, which only a lifecycle command touches. stateMu
// guards the second group, read by the batch hot path and written by the drain,
// which holds no lifecycleMu — so a lifecycle command must read that group
// through snapshot() rather than bare, or it races the drain.
type resourceEntry struct {
	lifecycleMu chan struct{}

	// UNLOAD carries no generation. Only an INIT can tell us whether an
	// unmatched ID is older than the current incarnation.
	unmatchedUnloads map[guid.GUID]struct{}

	incarnationGeneration uint64
	reloadThrough         uint64
	applied               *appliedSpecs
	dependencies          []CompanionResourceReference
	context               *ResourceContext

	stateMu                 sync.Mutex
	state                   resourceState
	handle                  *resourceHandle
	incarnationID           guid.GUID
	configurationGeneration uint64
	hasIncarnation          bool
	retired                 bool
}

// publishedSnapshot is the stateMu-guarded part of an entry, read in one go.
type publishedSnapshot struct {
	handle                  *resourceHandle
	state                   resourceState
	incarnationID           guid.GUID
	configurationGeneration uint64
	hasIncarnation          bool
	retired                 bool
}

// snapshot reads the stateMu-guarded fields under that lock. A lifecycle command
// may not read them bare: shutdown writes state and retired holding stateMu only,
// so an unsynchronized read races it even though lifecycleMu serializes the
// commands against each other.
func (e *resourceEntry) snapshot() publishedSnapshot {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()

	return publishedSnapshot{
		handle:                  e.handle,
		state:                   e.state,
		incarnationID:           e.incarnationID,
		configurationGeneration: e.configurationGeneration,
		hasIncarnation:          e.hasIncarnation,
		retired:                 e.retired,
	}
}

// resetApplied clears the incarnation's history on retirement or replacement.
func (e *resourceEntry) resetApplied() {
	e.applied = nil
	e.dependencies = nil
	e.context = nil
	e.reloadThrough = 0
}

// detachLocked transfers the store's reference to the caller. Release it
// outside stateMu because the last release runs user code.
func (e *resourceEntry) detachLocked() *resourceHandle {
	handle := e.handle
	e.handle = nil
	return handle
}

// resourceStore is the process-wide store of the resources hosted inside this
// companion, keyed by resource id. Resources are process-scoped and shared by
// every job that requires them.
type resourceStore struct {
	factories map[string]func() Resource
	logger    log.Structured

	mu      sync.Mutex
	entries map[string]*resourceEntry

	// closed bars late commands: handlers may still be running when the store is
	// drained, and must not publish into an entry nobody can reach any more.
	closed bool
}

// resourceStoreClosedMessage is the in-band error text of a command that raced
// the store's shutdown.
const resourceStoreClosedMessage = "Companion resource store is shut down"

func newResourceStore(factories map[string]func() Resource, logger log.Structured) *resourceStore {
	return &resourceStore{
		factories: factories,
		logger:    logger,
		entries:   map[string]*resourceEntry{},
	}
}

// execute dispatches one ResourceExecute command. User-code failures are
// reported in-band; the caller sees an error status only on companion bugs.
func (s *resourceStore) execute(
	ctx context.Context,
	resourceID string,
	command companion.EResourceCommand,
	argument []byte,
) resourceCommandOutcome {
	if command != companion.EResourceCommand_RC_INIT && command != companion.EResourceCommand_RC_UNLOAD {
		return resourceFailure(companion.EResourceExecuteStatus_RES_UNSUPPORTED,
			"Unsupported resource command %d", command)
	}

	// Refuses and creates under one lock: an entry created after the drain would
	// never be drained again.
	entry := s.getOrCreateEntry(resourceID)
	if entry == nil {
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	// An expired INIT must not queue behind a slow hook. UNLOAD still has
	// to fence the incarnation even after its caller stops waiting.
	if command == companion.EResourceCommand_RC_UNLOAD {
		entry.lifecycleMu <- struct{}{}
		defer func() { <-entry.lifecycleMu }()
		return s.doUnload(resourceID, entry, argument)
	}
	select {
	case entry.lifecycleMu <- struct{}{}:
		defer func() { <-entry.lifecycleMu }()
	case <-ctx.Done():
		return resourceError(ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return resourceError(err)
	}
	return s.doInit(ctx, resourceID, entry, argument)
}

// acquireHandle checks the generation and pins the instance under the same
// lock so a concurrent unload or reconfiguration cannot slip between them.
func (s *resourceStore) acquireHandle(reference CompanionResourceReference) *resourceHandle {
	s.mu.Lock()
	entry := s.entries[reference.ResourceID]
	s.mu.Unlock()
	if entry == nil {
		return nil
	}

	entry.stateMu.Lock()
	defer entry.stateMu.Unlock()

	if entry.state == resourceStateInitialized &&
		entry.hasIncarnation &&
		entry.incarnationID == reference.IncarnationID &&
		entry.configurationGeneration == reference.ConfigurationGeneration {
		entry.handle.retain()
		return entry.handle
	}
	return nil
}

// acquire resolves the aliased references to their exact initialized instances
// and keeps every one of them alive until the lease is released.
//
// It returns nil when any reference (aliased or not) no longer matches its
// initialized instance — an in-band retryable condition.
func (s *resourceStore) acquire(references []CompanionResourceReference) *resourceLease {
	// The overwhelmingly common case: the job requires no resources at all.
	if len(references) == 0 {
		return emptyResourceLease
	}
	resources := make(map[string]Resource, len(references))
	handles := make([]*resourceHandle, 0, len(references))
	pinned := make(map[*resourceHandle]bool, len(references))
	for _, reference := range references {
		handle := s.acquireHandle(reference)
		if handle == nil {
			releaseAll(handles)
			return nil
		}
		handles = append(handles, handle)
		pinned[handle] = true
		if reference.HasAlias {
			resources[reference.Alias] = handle.resource
		}
	}
	// JobInfo includes the whole graph. Recovery can replace an instance
	// without advancing its wire generation. Every edge must lead to the
	// same instance we pinned for that dependency in this batch.
	for _, handle := range handles {
		for _, dependency := range handle.dependencyHandles {
			if !pinned[dependency] {
				releaseAll(handles)
				return nil
			}
		}
	}
	return &resourceLease{resources: resources, handles: handles}
}

// shutdown drops the store's reference to every hosted instance.
//
// An active batch keeps its instances until it releases its lease.
func (s *resourceStore) shutdown() {
	s.mu.Lock()
	s.closed = true
	entries := make([]*resourceEntry, 0, len(s.entries))
	for _, entry := range s.entries {
		entries = append(entries, entry)
	}
	clear(s.entries)
	s.mu.Unlock()

	for _, entry := range entries {
		// Only the batch hot path fields are touched: the rest belongs to
		// lifecycleMu, which a command still running user code may hold for as
		// long as that code takes.
		entry.stateMu.Lock()
		detached := entry.detachLocked()
		entry.state = resourceStateRegistered
		entry.retired = true
		entry.stateMu.Unlock()
		detached.release()
	}
}

// isClosed reports whether shutdown has drained the store.
func (s *resourceStore) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.closed
}

// getOrCreateEntry returns the entry of the resource, creating it on first use,
// or nil once the store is closed: an entry created after the drain would never
// be drained again.
func (s *resourceStore) getOrCreateEntry(resourceID string) *resourceEntry {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	entry, ok := s.entries[resourceID]
	if !ok {
		entry = &resourceEntry{lifecycleMu: make(chan struct{}, 1)}
		s.entries[resourceID] = entry
	}
	return entry
}

func (s *resourceStore) doInit(
	ctx context.Context,
	resourceID string,
	entry *resourceEntry,
	argument []byte,
) resourceCommandOutcome {
	arg, err := parseResourceInitArg(argument)
	if err != nil {
		s.logger.Warn("flow: companion resource init failed",
			log.String("resource_id", resourceID), log.Error(err))
		return resourceError(err)
	}

	published := entry.snapshot()

	// NB: Incarnation generations are monotone only within one companion
	// process lifetime: the store is in-memory and the worker-side generation
	// counter resets on worker restart. This is sound because the companion
	// process is always worker-managed, so a restarted worker always talks to
	// a freshly spawned companion with an empty store.
	if _, retired := entry.unmatchedUnloads[arg.incarnationID]; retired {
		if published.hasIncarnation && arg.incarnationGeneration <= entry.incarnationGeneration {
			// The generation fence now rejects this ID on its own.
			delete(entry.unmatchedUnloads, arg.incarnationID)
		}
		return resourceFailure(companion.EResourceExecuteStatus_RES_STALE_RESOURCE_INCARNATION,
			"Resource %q incarnation %v was already unloaded", resourceID, arg.incarnationID)
	}
	if published.hasIncarnation {
		if arg.incarnationGeneration < entry.incarnationGeneration ||
			(arg.incarnationGeneration == entry.incarnationGeneration &&
				arg.incarnationID != published.incarnationID) ||
			(arg.incarnationID == published.incarnationID && published.retired) {
			return resourceFailure(companion.EResourceExecuteStatus_RES_STALE_RESOURCE_INCARNATION,
				"Resource %q incarnation %v is stale; current incarnation is %v",
				resourceID, arg.incarnationID, published.incarnationID)
		}
	}

	newIncarnation := !published.hasIncarnation || arg.incarnationGeneration > entry.incarnationGeneration
	if newIncarnation {
		entry.stateMu.Lock()
		detached := entry.detachLocked()
		entry.state = resourceStateRegistered
		entry.incarnationID = arg.incarnationID
		entry.configurationGeneration = 0
		entry.hasIncarnation = true
		entry.retired = false
		entry.stateMu.Unlock()
		entry.incarnationGeneration = arg.incarnationGeneration
		entry.resetApplied()
		detached.release()
		s.logger.Info("flow: advancing companion resource incarnation",
			log.String("resource_id", resourceID),
			log.String("incarnation_id", arg.incarnationID.String()),
			log.UInt64("incarnation_generation", arg.incarnationGeneration),
			log.UInt64("configuration_generation", arg.configurationGeneration))
		return s.initializeCleanInstance(ctx, resourceID, entry, arg)
	}

	if arg.configurationGeneration < published.configurationGeneration {
		if published.state == resourceStateInitialized {
			return resourceOK()
		}
		return resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED,
			"Resource %q is not initialized at configuration generation %d",
			resourceID, published.configurationGeneration)
	}

	if entry.applied != nil && !bytes.Equal(entry.applied.spec, arg.applied.spec) {
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR,
			"Static resource spec changed within resource %q incarnation %v",
			resourceID, arg.incarnationID)
	}

	if arg.configurationGeneration == published.configurationGeneration {
		// Conflicts are detectable only against successfully applied specs;
		// after a failed init there is nothing to conflict with and the retry
		// must be allowed to rebuild.
		if entry.applied != nil {
			if !bytes.Equal(entry.applied.dynamicSpec, arg.applied.dynamicSpec) {
				return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR,
					"Resource %q incarnation %v has conflicting dynamic specs at configuration generation %d",
					resourceID, arg.incarnationID, arg.configurationGeneration)
			}
			if !bytes.Equal(entry.applied.revision, arg.applied.revision) {
				return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR,
					"Resource %q incarnation %v has conflicting revisions at configuration generation %d",
					resourceID, arg.incarnationID, arg.configurationGeneration)
			}
		}
	}

	// Restoring the applied generation for a batch must not lose the
	// requirement to load a failed target from scratch on the next retry.
	advancing := arg.configurationGeneration > published.configurationGeneration
	if published.state != resourceStateInitialized ||
		(advancing && arg.configurationGeneration <= entry.reloadThrough) ||
		!slices.Equal(arg.dependencies, entry.dependencies) ||
		!s.dependenciesMatch(arg.dependencies, published.handle) {
		return s.initializeCleanInstance(ctx, resourceID, entry, arg)
	}
	if !advancing {
		return resourceOK()
	}
	return s.applyReconfigure(ctx, resourceID, entry, arg)
}

// The same wire reference may now resolve to a rebuilt instance.
func (s *resourceStore) dependenciesMatch(references []CompanionResourceReference, handle *resourceHandle) bool {
	for i, reference := range references {
		current := s.acquireHandle(reference)
		current.release()
		if current != handle.dependencyHandles[i] {
			return false
		}
	}
	return true
}

func (s *resourceStore) doUnload(
	resourceID string,
	entry *resourceEntry,
	argument []byte,
) resourceCommandOutcome {
	incarnationID, err := parseResourceUnloadArg(argument)
	if err != nil {
		return resourceError(err)
	}

	published := entry.snapshot()

	if !published.hasIncarnation || incarnationID != published.incarnationID {
		if entry.unmatchedUnloads == nil {
			entry.unmatchedUnloads = make(map[guid.GUID]struct{})
		}
		entry.unmatchedUnloads[incarnationID] = struct{}{}
		return resourceOK()
	}
	if published.retired {
		return resourceOK()
	}

	entry.stateMu.Lock()
	entry.state = resourceStateRegistered
	detached := entry.detachLocked()
	entry.retired = true
	entry.stateMu.Unlock()
	if detached != nil {
		s.logger.Info("flow: companion resource unloaded",
			log.String("resource_id", resourceID),
			log.String("incarnation_id", incarnationID.String()))
	}
	// Detached means the entry serves nothing: it must not keep the retired
	// instance's context, dependencies and parameters reachable either.
	entry.resetApplied()
	// Bars new acquisitions immediately; the hook itself waits for the batches
	// that already hold the instance.
	detached.release()
	return resourceOK()
}

func (s *resourceStore) initializeCleanInstance(
	ctx context.Context,
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
) resourceCommandOutcome {
	var className string
	if err := arg.specParameters.Get(companionResourceClassKey, &className); err != nil {
		return resourceError(xerrors.Errorf(
			"Resource spec parameters do not name a companion resource class under key %q: %w",
			companionResourceClassKey, err))
	}

	factory, ok := s.factories[className]
	if !ok {
		return resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_FOUND,
			"Companion has no factory for resource class %q; declare it via Pipeline.AddResource",
			className)
	}

	entry.stateMu.Lock()
	detached := entry.detachLocked()
	entry.state = resourceStateRegistered
	entry.stateMu.Unlock()
	// Dropped at the detach, not at each failure: from here the entry serves
	// nothing, and every way out before a new instance is published — a missing
	// dependency, a stale reference, a failing factory or load — must leave the
	// retired instance's dependency objects and parameters unreachable. The
	// applied specs stay: they are this incarnation's static-spec history, and
	// the immutability check needs them even when a replacement fails.
	entry.context = nil
	detached.release()

	// Hold a reference on every dependency for as long as the instance built
	// from it lives, so a retired dependency is torn down only after its
	// dependents are.
	dependencies := make(map[string]Resource, len(arg.dependencies))
	dependencyHandles := make([]*resourceHandle, 0, len(arg.dependencies))
	var missingDependencyIDs []string
	for _, reference := range arg.dependencies {
		handle := s.acquireHandle(reference)
		if handle == nil {
			missingDependencyIDs = append(missingDependencyIDs, reference.ResourceID)
			continue
		}
		dependencyHandles = append(dependencyHandles, handle)
		dependencies[reference.aliasOrID()] = handle.resource
	}
	if len(missingDependencyIDs) > 0 {
		releaseAll(dependencyHandles)
		return resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED,
			"Companion dependencies %v are not initialized for resource %q",
			missingDependencyIDs, resourceID)
	}

	rctx := arg.resourceContext(resourceID, arg.specParameters, dependencies)
	s.logger.Info("flow: loading companion resource",
		log.String("resource_id", resourceID),
		log.String("resource_class", className),
		log.String("incarnation_id", arg.incarnationID.String()),
		log.UInt64("configuration_generation", arg.configurationGeneration))
	resource, err := s.buildAndLoadResource(ctx, resourceID, factory, rctx)
	if err != nil {
		s.logger.Warn("flow: companion resource load failed",
			log.String("resource_id", resourceID), log.Error(err))
		releaseAll(dependencyHandles)
		return resourceError(err)
	}

	entry.applied = &arg.applied
	entry.dependencies = arg.dependencies
	entry.context = rctx
	// The handle takes over the dependency references from here on.
	handle := newResourceHandle(resource, resourceID, s.logger, dependencyHandles)
	entry.stateMu.Lock()
	// Checked under the same lock the drain takes, so either the drain sees this
	// handle or this command sees the closed store. Both publish gates nest
	// stateMu → s.mu, and only they do; the drain releases s.mu before it locks
	// any entry, so the nesting cannot close a cycle.
	published := !s.isClosed()
	if published {
		entry.handle = handle
		entry.configurationGeneration = arg.configurationGeneration
		entry.state = resourceStateInitialized
	}
	entry.stateMu.Unlock()
	if !published {
		// The store was drained while this command ran user code; the entry is
		// unreachable, so publishing would strand the instance.
		handle.release()
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	s.logger.Info("flow: companion resource initialized",
		log.String("resource_id", resourceID),
		log.String("incarnation_id", arg.incarnationID.String()),
		log.UInt64("configuration_generation", arg.configurationGeneration))
	return resourceOK()
}

func (s *resourceStore) applyReconfigure(
	ctx context.Context,
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
) resourceCommandOutcome {
	rctx := arg.resourceContext(resourceID, entry.context.Parameters, entry.context.Dependencies)
	// Bar new acquisitions while the hook mutates the live instance, so no batch
	// starts against half-applied parameters. The reference is taken under the
	// same lock the drain takes, so the hook never runs on an unloaded instance.
	entry.stateMu.Lock()
	handle := entry.handle
	if handle == nil {
		entry.stateMu.Unlock()
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	handle.retain()
	entry.state = resourceStateReconfiguring
	entry.stateMu.Unlock()
	defer handle.release()

	if err := reconfigureResource(ctx, handle.resource, rctx); err != nil {
		s.logger.Warn("flow: companion resource reconfigure failed",
			log.String("resource_id", resourceID), log.Error(err))
		entry.stateMu.Lock()
		detached := entry.detachLocked()
		entry.state = resourceStateReconfigureFailed
		entry.stateMu.Unlock()
		// Discard the quarantined object graph, but keep the last applied
		// specs to enforce the incarnation's static spec on recovery.
		entry.context = nil
		entry.dependencies = nil
		entry.reloadThrough = arg.configurationGeneration
		detached.release()
		return resourceError(err)
	}

	entry.stateMu.Lock()
	// The closed store is checked besides the handle, not only when the handle
	// changed: the drain walks the entries one by one, so it can reach here with
	// this entry still undrained and its handle intact — committing then would
	// report OK for a configuration generation already unreachable. Either way
	// the drain owns the detach, so nothing is released here.
	published := !s.isClosed() && entry.handle == handle
	if published {
		entry.configurationGeneration = arg.configurationGeneration
		entry.state = resourceStateInitialized
	}
	entry.stateMu.Unlock()
	if !published {
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	// Reconfigure applies the target synchronously. Commit its metadata only
	// after publication succeeds, so a refusal preserves the previous history.
	entry.applied = &arg.applied
	entry.context = rctx
	s.logger.Info("flow: companion resource reconfigured",
		log.String("resource_id", resourceID),
		log.UInt64("configuration_generation", arg.configurationGeneration))
	return resourceOK()
}

// runUnloadHook runs the best-effort unload hook on an instance nobody holds
// any more.
func runUnloadHook(resource Resource, resourceID string, logger log.Structured) {
	unloadable, ok := resource.(Unloadable)
	if !ok {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			logger.Warn("flow: companion resource unload hook failed",
				log.String("resource_id", resourceID),
				log.Any("panic", recovered))
		}
	}()
	unloadable.Unload()
}

// buildAndLoadResource builds a fresh instance and loads it, recovering user
// panics into errors. A failed attempt is unloaded here: the worker retries
// init, so it must leave nothing behind.
func (s *resourceStore) buildAndLoadResource(
	ctx context.Context,
	resourceID string,
	factory func() Resource,
	rctx *ResourceContext,
) (resource Resource, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = xerrors.Errorf("companion resource load panicked: %v", recovered)
		}
		if err != nil && resource != nil {
			runUnloadHook(resource, resourceID, s.logger)
			resource = nil
		}
	}()

	// Releasing the previous instance may have blocked in its unload hook.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resource = factory()
	err = resource.Load(ctx, rctx)
	return resource, err
}

// reconfigureResource applies an updated dynamic spec to the live instance,
// recovering user panics into errors. A resource that does not implement
// Reconfigurable is left as is.
func reconfigureResource(ctx context.Context, resource Resource, rctx *ResourceContext) (err error) {
	reconfigurable, ok := resource.(Reconfigurable)
	if !ok {
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = xerrors.Errorf("companion resource reconfigure panicked: %v", recovered)
		}
	}()
	return reconfigurable.Reconfigure(ctx, rctx)
}
