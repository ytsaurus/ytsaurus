package flow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	lifetime context.Context,
) *ResourceContext {
	return &ResourceContext{
		ResourceID:            resourceID,
		Parameters:            parameters,
		DynamicParameters:     arg.dynamicSpecParameters,
		Dependencies:          dependencies,
		IncarnationID:         arg.incarnationID,
		IncarnationGeneration: arg.incarnationGeneration,
		TargetRevision:        arg.targetRevision,
		Lifetime:              lifetime,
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
	IncarnationID         *string `yson:"incarnation_id"`
	IncarnationGeneration uint64  `yson:"incarnation_generation"`
}

// canonicalYSON re-marshals a parsed value into canonical binary YSON.
func canonicalYSON(raw yson.RawValue) (data []byte, err error) {
	var value any
	if err = yson.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	return yson.MarshalFormat(value, yson.FormatBinary)
}

// specParameters rejects an absent or non-map spec: an INIT without one must not
// be admitted, let alone advance the incarnation fence.
func specParameters(raw yson.RawValue) (parameters Parameters, err error) {
	var spec *struct {
		Parameters Parameters `yson:"parameters"`
	}
	if err = yson.Unmarshal(raw, &spec); err != nil {
		return nil, err
	}
	if spec == nil {
		return nil, xerrors.New("expected a resource spec map")
	}
	if spec.Parameters == nil {
		return Parameters{}, nil
	}
	return spec.Parameters, nil
}

func parseResourceInitArg(argument []byte) (arg *resourceInitArg, err error) {
	if len(argument) == 0 {
		return nil, xerrors.New("resource command argument is required")
	}
	var raw rawResourceInitArg
	if err = yson.Unmarshal(argument, &raw); err != nil {
		return nil, xerrors.Errorf("parsing init argument: %w", err)
	}

	incarnationID, err := guid.ParseString(raw.IncarnationID)
	if err != nil {
		return nil, xerrors.Errorf("parsing incarnation id %q: %w", raw.IncarnationID, err)
	}

	arg = &resourceInitArg{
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

func parseResourceUnloadArg(argument []byte) (incarnationID guid.GUID, incarnationGeneration uint64, err error) {
	if len(argument) == 0 {
		return guid.GUID{}, 0, xerrors.New("resource command argument is required")
	}
	var raw rawResourceUnloadArg
	if err = yson.Unmarshal(argument, &raw); err != nil {
		return guid.GUID{}, 0, xerrors.Errorf("parsing unload argument: %w", err)
	}
	if raw.IncarnationID == nil {
		return guid.GUID{}, 0, xerrors.New("unload argument does not carry an incarnation id")
	}
	incarnationID, err = guid.ParseString(*raw.IncarnationID)
	if err != nil {
		return guid.GUID{}, 0, xerrors.Errorf("parsing incarnation id %q: %w", *raw.IncarnationID, err)
	}
	return incarnationID, raw.IncarnationGeneration, nil
}

// resourceHandle is a reference-counted holder of one hosted instance.
//
// Keeps the instance alive until its last holder lets go, then runs the unload
// hook exactly once. The store holds one reference while the instance is
// published, and every acquisition adds one.
type resourceHandle struct {
	resource   Resource
	resourceID string
	logger     log.Structured

	references atomic.Int64
	lifetime   context.Context
	cancel     context.CancelFunc

	// dependencyHandles are the references this instance holds on the
	// dependencies it was built from. They are dropped only after this
	// instance's own hook has run, so a dependency outlives its dependents.
	dependencyHandles []*resourceHandle
	// Reverse links propagate cancellation, including to pending loads.
	// Guarded by resourceStore.mu.
	dependents map[*resourceHandle]struct{}
}

func newResourceHandleLocked(
	resourceID string,
	logger log.Structured,
	dependencyHandles []*resourceHandle,
) *resourceHandle {
	h := &resourceHandle{
		resourceID:        resourceID,
		logger:            logger,
		dependencyHandles: dependencyHandles,
	}
	h.references.Store(1)
	h.lifetime, h.cancel = context.WithCancel(context.Background())
	for _, dependency := range dependencyHandles {
		if dependency.dependents == nil {
			dependency.dependents = make(map[*resourceHandle]struct{})
		}
		dependency.dependents[h] = struct{}{}
	}
	return h
}

// Break reverse links immediately. The forward references keep dependencies
// alive until this instance's Unload returns.
func (h *resourceHandle) cancelLocked() {
	if h == nil || h.lifetime.Err() != nil {
		return
	}
	h.cancel()
	for _, dependency := range h.dependencyHandles {
		delete(dependency.dependents, h)
	}
	for dependent := range h.dependents {
		dependent.cancelLocked()
	}
}

// The caller holds resourceStore.mu, so the store still owns a reference.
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

// resourceLease keeps the instances a batch resolved alive until it is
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

// All fields are guarded by resourceStore.mu. UNLOAD never waits for the hook
// of an INIT that is still running on this entry.
type resourceEntry struct {
	// lifecycleMu admits one INIT at a time: Load may block, so an identical
	// retry waits for the previous command instead of loading twice.
	lifecycleMu chan struct{}
	// Both UNLOAD and a newer INIT can withdraw a publication outside
	// lifecycleMu. Later INITs must wait for that synchronous release.
	retiring chan struct{}
	// UNLOAD can overtake INIT. Its generation fences new admissions
	// without retiring a different instance that is already admitted.
	highestGeneration uint64
	hasGeneration     bool
	resourceIncarnation
}

// A command snapshots this state before running hooks outside the store lock.
type resourceIncarnation struct {
	incarnationID           guid.GUID
	incarnationGeneration   uint64
	hasIncarnation          bool
	configurationGeneration uint64
	reloadThrough           uint64
	applied                 *appliedSpecs
	dependencies            []CompanionResourceReference
	// Install the handle before calling the factory so UNLOAD can cancel it.
	// INIT owns the reference while publishedContext is nil. A successful
	// hook transfers ownership to the store by publishing its context.
	handle           *resourceHandle
	publishedContext *ResourceContext
}

// advanceGeneration is called under resourceStore.mu. Generation zero is valid.
func (e *resourceEntry) advanceGeneration(generation uint64) bool {
	if e.hasGeneration && generation <= e.highestGeneration {
		return false
	}
	e.highestGeneration = generation
	e.hasGeneration = true
	return true
}

func (e *resourceEntry) current(id guid.GUID, generation uint64) bool {
	return e.hasIncarnation && e.incarnationID == id && e.incarnationGeneration == generation
}

func (e *resourceEntry) detachLocked() *resourceHandle {
	e.handle.cancelLocked()
	var published *resourceHandle
	if e.publishedContext != nil {
		published = e.handle
	}
	e.handle = nil
	e.publishedContext = nil
	e.dependencies = nil
	return published
}

// retireLocked cancels the current incarnation even if its INIT is running.
// Only a published handle needs a separate wait: the INIT slot already covers
// cleanup of an instance being loaded or reconfigured.
func (e *resourceEntry) retireLocked() *resourceHandle {
	detached := e.detachLocked()
	e.resourceIncarnation = resourceIncarnation{}
	if detached != nil {
		e.retiring = make(chan struct{})
	}
	return detached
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

func (s *resourceStore) getOrCreateEntryLocked(resourceID string) *resourceEntry {
	entry := s.entries[resourceID]
	if entry == nil {
		entry = &resourceEntry{lifecycleMu: make(chan struct{}, 1)}
		s.entries[resourceID] = entry
	}
	return entry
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
	// Parsed before admission: a malformed command must not interrupt a valid load.
	if command == companion.EResourceCommand_RC_UNLOAD {
		return s.doUnload(resourceID, argument)
	}
	arg, err := parseResourceInitArg(argument)
	if err != nil {
		s.logger.Warn("flow: companion resource init failed",
			log.String("resource_id", resourceID), log.Error(err))
		return resourceError(err)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	// An expired INIT neither advances the fence nor queues behind a slow hook.
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return resourceError(err)
	}
	entry := s.getOrCreateEntryLocked(resourceID)
	var detached *resourceHandle
	advanced := !entry.current(arg.incarnationID, arg.incarnationGeneration)
	if advanced {
		if !entry.advanceGeneration(arg.incarnationGeneration) {
			s.mu.Unlock()
			return staleResource(resourceID, arg)
		}
		// Advance the fence even while the previous command's hook is still
		// running: the successor cancels that hook instead of waiting it out.
		detached = entry.retireLocked()
		entry.resourceIncarnation = resourceIncarnation{
			hasIncarnation:        true,
			incarnationID:         arg.incarnationID,
			incarnationGeneration: arg.incarnationGeneration,
		}
	}
	retiring := entry.retiring
	s.mu.Unlock()
	if detached != nil {
		s.releaseRetired(entry, detached)
	} else if retiring != nil {
		select {
		case <-retiring:
		case <-ctx.Done():
			return resourceError(ctx.Err())
		}
	}
	if advanced {
		s.logger.Info("flow: advancing companion resource incarnation",
			log.String("resource_id", resourceID),
			log.String("incarnation_id", arg.incarnationID.String()),
			log.UInt64("incarnation_generation", arg.incarnationGeneration),
			log.UInt64("configuration_generation", arg.configurationGeneration))
	}
	// A retry waits within its own deadline, then checks the publication.
	// If the previous attempt failed, the retry can start a fresh load.
	select {
	case entry.lifecycleMu <- struct{}{}:
		defer func() { <-entry.lifecycleMu }()
	case <-ctx.Done():
		return resourceError(ctx.Err())
	}
	return s.doInit(ctx, resourceID, entry, arg)
}

// Wait only for the store's release. If a batch or dependent holds the
// instance, its last release will run Unload independently.
func (s *resourceStore) releaseRetired(entry *resourceEntry, detached *resourceHandle) {
	defer func() {
		s.mu.Lock()
		close(entry.retiring)
		entry.retiring = nil
		s.mu.Unlock()
	}()
	detached.release()
}

// doUnload fences the incarnation and retires its instance without waiting for
// the hook of a running INIT: that hook observes the cancellation and unwinds.
func (s *resourceStore) doUnload(resourceID string, argument []byte) resourceCommandOutcome {
	incarnationID, generation, err := parseResourceUnloadArg(argument)
	if err != nil {
		return resourceError(err)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	entry := s.getOrCreateEntryLocked(resourceID)
	entry.advanceGeneration(generation)
	var detached *resourceHandle
	if entry.current(incarnationID, generation) {
		detached = entry.retireLocked()
	}
	s.mu.Unlock()
	if detached != nil {
		s.releaseRetired(entry, detached)
		s.logger.Info("flow: companion resource unloaded",
			log.String("resource_id", resourceID),
			log.String("incarnation_id", incarnationID.String()))
	}
	return resourceOK()
}

func staleResource(resourceID string, arg *resourceInitArg) resourceCommandOutcome {
	return resourceFailure(companion.EResourceExecuteStatus_RES_STALE_RESOURCE_INCARNATION,
		"Resource %q incarnation %v at generation %d is stale",
		resourceID, arg.incarnationID, arg.incarnationGeneration)
}

func (s *resourceStore) resolveLocked(ref CompanionResourceReference) *resourceEntry {
	entry := s.entries[ref.ResourceID]
	if entry == nil || entry.publishedContext == nil || entry.incarnationID != ref.IncarnationID ||
		entry.configurationGeneration != ref.ConfigurationGeneration {
		return nil
	}
	return entry
}

// A command can name just the root. Check every edge against the same set of
// publications, including replacements behind unchanged wire references.
func (s *resourceStore) graphReadyLocked(pending []*resourceEntry) bool {
	checked := make(map[*resourceEntry]bool)
	for len(pending) > 0 {
		entry := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if entry.publishedContext == nil || entry.handle.lifetime.Err() != nil {
			return false
		}
		if checked[entry] {
			continue
		}
		checked[entry] = true
		// Replacement cancels the consumer; in-place updates can change a generation.
		for _, ref := range entry.dependencies {
			dependency := s.resolveLocked(ref)
			if dependency == nil {
				return false
			}
			pending = append(pending, dependency)
		}
	}
	return true
}

func (s *resourceStore) acquireLocked(references []CompanionResourceReference) []*resourceHandle {
	pending := make([]*resourceEntry, 0, len(references))
	handles := make([]*resourceHandle, 0, len(references))
	for _, ref := range references {
		entry := s.resolveLocked(ref)
		if entry == nil {
			return nil
		}
		pending = append(pending, entry)
		handles = append(handles, entry.handle)
	}
	if !s.graphReadyLocked(pending) {
		return nil
	}
	// Validate before retaining, so a failed acquisition needs no cleanup.
	for _, handle := range handles {
		handle.retain()
	}
	return handles
}

// acquire pins the exact instances for a batch, exposing only aliased resources.
func (s *resourceStore) acquire(references []CompanionResourceReference) *resourceLease {
	if len(references) == 0 {
		return emptyResourceLease
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	handles := s.acquireLocked(references)
	s.mu.Unlock()
	if handles == nil {
		return nil
	}
	resources := make(map[string]Resource, len(references))
	for i, ref := range references {
		if ref.HasAlias {
			resources[ref.Alias] = handles[i].resource
		}
	}
	return &resourceLease{resources: resources, handles: handles}
}

// Stop pending hooks before the RPC server waits for them. Leases and the final
// shutdown still govern when it is safe to run user cleanup.
func (s *resourceStore) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for _, entry := range s.entries {
		entry.handle.cancelLocked()
	}
}

func (s *resourceStore) shutdown() {
	s.mu.Lock()
	s.closed = true
	handles := make([]*resourceHandle, 0, len(s.entries))
	for _, entry := range s.entries {
		handles = append(handles, entry.detachLocked())
	}
	clear(s.entries)
	s.mu.Unlock()
	releaseAll(handles)
}

func (s *resourceStore) checkLocked(resourceID string, entry *resourceEntry, arg *resourceInitArg) resourceCommandOutcome {
	if s.closed {
		return resourceFailure(companion.EResourceExecuteStatus_RES_ERROR, resourceStoreClosedMessage)
	}
	if !entry.current(arg.incarnationID, arg.incarnationGeneration) {
		return staleResource(resourceID, arg)
	}
	return resourceOK()
}

// doInit classifies the INIT against the entry whose lifecycleMu the caller holds.
func (s *resourceStore) doInit(
	ctx context.Context,
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
) resourceCommandOutcome {
	s.mu.Lock()
	// Winning the slot can race with RPC cancellation. Leave the current
	// publication intact if the caller gave up while waiting.
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return resourceError(err)
	}
	// UNLOAD may have retired the incarnation while this command waited.
	if outcome := s.checkLocked(resourceID, entry, arg); outcome.status != companion.EResourceExecuteStatus_RES_OK {
		s.mu.Unlock()
		return outcome
	}
	current := entry.resourceIncarnation
	advancing := arg.configurationGeneration > current.configurationGeneration
	var canReuse bool
	if advancing {
		// Retry a failed target from scratch even if a batch restored the old generation.
		// Otherwise applyReconfigure checks the graph just before withdrawal.
		canReuse = current.publishedContext != nil && arg.configurationGeneration > current.reloadThrough
	} else {
		canReuse = s.graphReadyLocked([]*resourceEntry{entry})
	}
	s.mu.Unlock()

	if arg.configurationGeneration < current.configurationGeneration {
		if canReuse {
			return resourceOK()
		}
		return resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED,
			"Resource %q is not initialized at configuration generation %d",
			resourceID, current.configurationGeneration)
	}

	if err := arg.validateSpecs(resourceID, current.applied, current.configurationGeneration); err != nil {
		return resourceError(err)
	}

	if !canReuse || !slices.Equal(arg.dependencies, current.dependencies) {
		return s.initializeCleanInstance(ctx, resourceID, entry, arg)
	}
	if !advancing {
		return resourceOK()
	}
	return s.applyReconfigure(ctx, resourceID, entry, arg)
}

// The static spec is fixed for the incarnation. The dynamic spec and revision
// may change when the configuration generation advances.
func (arg *resourceInitArg) validateSpecs(
	resourceID string,
	applied *appliedSpecs,
	appliedGeneration uint64,
) error {
	if applied == nil {
		// A failed first load leaves no applied specs to compare on retry.
		return nil
	}
	if !bytes.Equal(applied.spec, arg.applied.spec) {
		return xerrors.Errorf("Static resource spec changed within resource %q incarnation %v",
			resourceID, arg.incarnationID)
	}
	if arg.configurationGeneration != appliedGeneration {
		return nil
	}
	if !bytes.Equal(applied.dynamicSpec, arg.applied.dynamicSpec) {
		return xerrors.Errorf("Resource %q incarnation %v has conflicting dynamic specs at configuration generation %d",
			resourceID, arg.incarnationID, arg.configurationGeneration)
	}
	if !bytes.Equal(applied.revision, arg.applied.revision) {
		return xerrors.Errorf("Resource %q incarnation %v has conflicting revisions at configuration generation %d",
			resourceID, arg.incarnationID, arg.configurationGeneration)
	}
	return nil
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

	handle, outcome := s.beginLoad(resourceID, entry, arg)
	if outcome.status != companion.EResourceExecuteStatus_RES_OK {
		return outcome
	}

	dependencies := make(map[string]Resource, len(arg.dependencies))
	for i, ref := range arg.dependencies {
		dependencies[ref.aliasOrID()] = handle.dependencyHandles[i].resource
	}

	rctx := arg.resourceContext(resourceID, arg.specParameters, dependencies, handle.lifetime)
	s.logger.Info("flow: loading companion resource",
		log.String("resource_id", resourceID),
		log.String("resource_class", className),
		log.String("incarnation_id", arg.incarnationID.String()),
		log.UInt64("configuration_generation", arg.configurationGeneration))
	err := handle.load(ctx, factory, rctx)
	return s.finishInit(resourceID, entry, arg, handle, rctx, err, false)
}

// beginLoad replaces the old instance with a pending handle owned by INIT.
// Unload runs outside the lock, so recheck the incarnation before pinning dependencies.
func (s *resourceStore) beginLoad(
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
) (handle *resourceHandle, outcome resourceCommandOutcome) {
	s.mu.Lock()
	outcome = s.checkLocked(resourceID, entry, arg)
	if outcome.status != companion.EResourceExecuteStatus_RES_OK {
		s.mu.Unlock()
		return nil, outcome
	}
	detached := entry.detachLocked()
	s.mu.Unlock()
	detached.release()

	// Pin dependencies and link cancellation in the same critical section.
	s.mu.Lock()
	if outcome = s.checkLocked(resourceID, entry, arg); outcome.status != companion.EResourceExecuteStatus_RES_OK {
		s.mu.Unlock()
		return nil, outcome
	}
	dependencyHandles := s.acquireLocked(arg.dependencies)
	if dependencyHandles == nil {
		s.mu.Unlock()
		return nil, resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED,
			"Companion dependencies are not initialized for resource %q: %v", resourceID, arg.dependencies)
	}
	handle = newResourceHandleLocked(resourceID, s.logger, dependencyHandles)
	entry.handle = handle
	s.mu.Unlock()
	return handle, resourceOK()
}

func (s *resourceStore) applyReconfigure(
	ctx context.Context,
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
) resourceCommandOutcome {
	s.mu.Lock()
	outcome := s.checkLocked(resourceID, entry, arg)
	if outcome.status != companion.EResourceExecuteStatus_RES_OK {
		s.mu.Unlock()
		return outcome
	}
	// A dependency may have changed since we compared the payloads.
	if !s.graphReadyLocked([]*resourceEntry{entry}) {
		s.mu.Unlock()
		return s.initializeCleanInstance(ctx, resourceID, entry, arg)
	}
	// Transfer the publication reference to the hook until it commits.
	handle := entry.handle
	previous := entry.publishedContext
	entry.publishedContext = nil
	s.mu.Unlock()
	rctx := arg.resourceContext(resourceID, previous.Parameters, previous.Dependencies, handle.lifetime)
	err := reconfigureResource(ctx, handle.resource, rctx)
	return s.finishInit(resourceID, entry, arg, handle, rctx, err, true)
}

// A joined error can contain both cancellation and an independent failure.
// Check each cause before using errors.Is or status.Code, which match any branch.
func isCancellationOnly(err error) bool {
	if cause := errors.Unwrap(err); cause != nil {
		return isCancellationOnly(cause)
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !isCancellationOnly(cause) {
				return false
			}
		}
		return len(causes) > 0
	}
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

// Transfer the hook's reference to the publication on success. On failure,
// cancel before cleanup and never modify a successor's state.
func (s *resourceStore) finishInit(
	resourceID string,
	entry *resourceEntry,
	arg *resourceInitArg,
	handle *resourceHandle,
	rctx *ResourceContext,
	err error,
	reconfigure bool,
) resourceCommandOutcome {
	// Classify and format user errors outside the store lock. A hook that
	// returns its canceled lifetime has the same outcome as a normal return.
	hookFailed := err != nil && (handle.lifetime.Err() == nil || !isCancellationOnly(err))
	var failure resourceCommandOutcome
	if hookFailed {
		failure = resourceError(err)
		if reconfigure {
			s.logger.Warn("flow: companion resource reconfigure failed",
				log.String("resource_id", resourceID), log.Error(err))
		} else {
			s.logger.Warn("flow: companion resource load failed",
				log.String("resource_id", resourceID), log.Error(err))
		}
	}
	s.mu.Lock()
	outcome := s.checkLocked(resourceID, entry, arg)
	if outcome.status == companion.EResourceExecuteStatus_RES_OK {
		switch {
		case hookFailed:
			// A hook's own error still requires a clean retry if a dependency
			// retired while the hook was running.
			if reconfigure {
				entry.reloadThrough = arg.configurationGeneration
			}
			outcome = failure
		case handle.lifetime.Err() != nil:
			// A dependency can retire between a successful hook and publication.
			outcome = resourceFailure(companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED,
				"Dependency retired while initializing resource %q", resourceID)
		}
	}
	if outcome.status != companion.EResourceExecuteStatus_RES_OK {
		if entry.handle == handle {
			entry.detachLocked()
		}
		s.mu.Unlock()
		handle.release()
		return outcome
	}
	entry.configurationGeneration = arg.configurationGeneration
	entry.applied = &arg.applied
	entry.dependencies = arg.dependencies
	entry.publishedContext = rctx
	s.mu.Unlock()
	if reconfigure {
		s.logger.Info("flow: companion resource reconfigured",
			log.String("resource_id", resourceID),
			log.UInt64("configuration_generation", arg.configurationGeneration))
	} else {
		s.logger.Info("flow: companion resource initialized",
			log.String("resource_id", resourceID),
			log.String("incarnation_id", arg.incarnationID.String()),
			log.UInt64("configuration_generation", arg.configurationGeneration))
	}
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

// Keep even a partially loaded object so cancellation precedes cleanup.
func (h *resourceHandle) load(
	ctx context.Context,
	factory func() Resource,
	rctx *ResourceContext,
) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = xerrors.Errorf("companion resource load panicked: %v", recovered)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.lifetime.Err() != nil {
		return nil
	}
	h.resource = factory()
	if h.lifetime.Err() != nil {
		// Publication reports whether the store closed, the incarnation was
		// retired or a dependency stopped during construction.
		return nil
	}
	return h.resource.Load(ctx, rctx)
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
