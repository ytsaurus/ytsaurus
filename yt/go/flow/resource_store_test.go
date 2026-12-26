package flow

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/yson"
)

const (
	incarnationA = "1-2-3-4"
	incarnationB = "5-6-7-8"
	incarnationC = "9-a-b-c"
)

var (
	resOK               = companion.EResourceExecuteStatus_RES_OK
	resError            = companion.EResourceExecuteStatus_RES_ERROR
	resNotFound         = companion.EResourceExecuteStatus_RES_RESOURCE_NOT_FOUND
	resNotInitialized   = companion.EResourceExecuteStatus_RES_RESOURCE_NOT_INITIALIZED
	resUnsupported      = companion.EResourceExecuteStatus_RES_UNSUPPORTED
	resStaleIncarnation = companion.EResourceExecuteStatus_RES_STALE_RESOURCE_INCARNATION

	commandInit   = companion.EResourceCommand_RC_INIT
	commandUnload = companion.EResourceCommand_RC_UNLOAD
)

// trackingResource records lifecycle calls and the current context.
type trackingResource struct {
	loaded           bool
	unloaded         bool
	unloadCount      int
	reconfigureCount int
	rctx             *ResourceContext
	failLoad         bool
	failReconfigure  bool
	onLoad           func()
	onReconfigure    func() error
	onUnload         func()
}

func (r *trackingResource) Load(_ context.Context, rctx *ResourceContext) error {
	r.rctx = rctx
	if r.onLoad != nil {
		r.onLoad()
	}
	if r.failLoad {
		return xerrors.New("load failed")
	}
	r.loaded = true
	return nil
}

func (r *trackingResource) Reconfigure(_ context.Context, rctx *ResourceContext) error {
	if r.onReconfigure != nil {
		if err := r.onReconfigure(); err != nil {
			return err
		}
	}
	if r.failReconfigure {
		return xerrors.New("reconfigure failed")
	}
	r.reconfigureCount++
	r.rctx = rctx
	return nil
}

func (r *trackingResource) Unload() {
	if r.onUnload != nil {
		r.onUnload()
	}
	r.unloaded = true
	r.unloadCount++
}

// plainResource implements neither Reconfigurable nor Unloadable.
type plainResource struct {
	loaded bool
}

func (r *plainResource) Load(context.Context, *ResourceContext) error {
	r.loaded = true
	return nil
}

func nopLogger() log.Structured {
	return (&nop.Logger{}).Structured()
}

type resourceFixture struct {
	store           *resourceStore
	instances       []*trackingResource
	failLoad        bool
	failReconfigure bool
}

func newResourceFixture() *resourceFixture {
	f := &resourceFixture{}
	f.store = newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			r := &trackingResource{failLoad: f.failLoad, failReconfigure: f.failReconfigure}
			f.instances = append(f.instances, r)
			return r
		},
	}, nopLogger())
	return f
}

func (f *resourceFixture) execute(
	resourceID string,
	command companion.EResourceCommand,
	argument []byte,
) resourceCommandOutcome {
	return f.store.execute(context.Background(), resourceID, command, argument)
}

type initSpec struct {
	incarnationID           string
	incarnationGeneration   uint64
	configurationGeneration uint64
	parameters              map[string]any
	dynamicParameters       map[string]any
	dependencies            []map[string]any
	resourceClass           string
	revision                map[string]any
}

func defaultInitSpec() initSpec {
	return initSpec{
		incarnationID:         incarnationA,
		incarnationGeneration: 1,
		resourceClass:         "TrackingResource",
	}
}

func initArg(t *testing.T, spec initSpec) []byte {
	t.Helper()

	specParameters := map[string]any{"companion_resource_class": spec.resourceClass}
	for name, value := range spec.parameters {
		specParameters[name] = value
	}
	dynamicParameters := spec.dynamicParameters
	if dynamicParameters == nil {
		dynamicParameters = map[string]any{}
	}
	dependencies := spec.dependencies
	if dependencies == nil {
		dependencies = []map[string]any{}
	}

	arg := map[string]any{
		"spec":                     map[string]any{"resource_class_name": "WorkerProxy", "parameters": specParameters},
		"dynamic_spec":             map[string]any{"parameters": dynamicParameters},
		"incarnation_id":           spec.incarnationID,
		"incarnation_generation":   spec.incarnationGeneration,
		"configuration_generation": spec.configurationGeneration,
		"dependencies":             dependencies,
	}
	if spec.revision != nil {
		arg["resource_revision"] = spec.revision
	}
	argument, err := yson.Marshal(arg)
	require.NoError(t, err)
	return argument
}

func unloadArg(t *testing.T, incarnationID string) []byte {
	return unloadGenerationArg(t, incarnationID, 1)
}

func unloadGenerationArg(t *testing.T, incarnationID string, generation uint64) []byte {
	t.Helper()
	argument, err := yson.Marshal(map[string]any{"incarnation_id": incarnationID, "incarnation_generation": generation})
	require.NoError(t, err)
	return argument
}

func mustParseGUID(t *testing.T, text string) guid.GUID {
	t.Helper()
	parsed, err := guid.ParseString(text)
	require.NoError(t, err)
	return parsed
}

// acquiredResource returns the instance the store serves for the reference, or
// nil, through the production acquire path — which, unlike a bare lookup, also
// requires the handle to still hold a live reference.
func acquiredResource(t *testing.T, store *resourceStore, reference CompanionResourceReference) Resource {
	t.Helper()

	reference.Alias = "probe"
	reference.HasAlias = true
	lease := store.acquire([]CompanionResourceReference{reference})
	if lease == nil {
		return nil
	}
	defer lease.Release()
	return lease.Resources()["probe"]
}

func storeReference(
	t *testing.T,
	resourceID, incarnationID string,
	configurationGeneration uint64,
) CompanionResourceReference {
	t.Helper()
	return CompanionResourceReference{
		ResourceID:              resourceID,
		IncarnationID:           mustParseGUID(t, incarnationID),
		ConfigurationGeneration: configurationGeneration,
	}
}

func aliasedReference(
	t *testing.T,
	resourceID, incarnationID string,
	configurationGeneration uint64,
	alias string,
) CompanionResourceReference {
	t.Helper()
	reference := storeReference(t, resourceID, incarnationID, configurationGeneration)
	reference.Alias = alias
	reference.HasAlias = true
	return reference
}

func dependencyNode(resourceID string, configurationGeneration uint64, alias string) map[string]any {
	node := map[string]any{
		"resource_id":              resourceID,
		"incarnation_id":           incarnationA,
		"configuration_generation": configurationGeneration,
	}
	if alias != "" {
		node["alias"] = alias
	}
	return node
}

func TestResourceStoreInitOnceAndConvergeNoOp(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Len(t, f.instances, 1)
	require.True(t, f.instances[0].loaded)

	// The very same init converges without rebuilding the instance.
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Len(t, f.instances, 1)

	resource := acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0))
	require.Same(t, f.instances[0], resource)
}

func TestResourceStoreLoadReceivesParameters(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.parameters = map[string]any{"greeting": "hello"}
	spec.dynamicParameters = map[string]any{"suffix": "v1"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)

	rctx := f.instances[0].rctx
	require.Equal(t, "r", rctx.ResourceID)
	require.Nil(t, rctx.TargetRevision)

	var greeting string
	require.NoError(t, rctx.Parameters.Get("greeting", &greeting))
	require.Equal(t, "hello", greeting)

	var suffix string
	require.NoError(t, rctx.DynamicParameters.Get("suffix", &suffix))
	require.Equal(t, "v1", suffix)
}

func TestResourceStoreDeliversIncarnationAndTargetRevision(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.incarnationGeneration = 7
	spec.revision = map[string]any{"revision_id": 0, "spec": []string{"a", "b"}}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	resource := f.instances[0]
	loaded := resource.rctx
	require.Equal(t, mustParseGUID(t, incarnationA), loaded.IncarnationID)
	require.Equal(t, uint64(7), loaded.IncarnationGeneration)
	require.NotNil(t, loaded.TargetRevision)
	require.Zero(t, loaded.TargetRevision.RevisionID)
	var names []string
	require.NoError(t, yson.Unmarshal(loaded.TargetRevision.Spec, &names))
	require.Equal(t, []string{"a", "b"}, names)

	// Only the target changed. A duplicate delivery must not run the hook again.
	const revisionID int64 = 1<<40 + 3
	spec.configurationGeneration = 1
	spec.revision = map[string]any{
		"revision_id":          revisionID,
		"spec":                 "new",
		"active_file_snapshot": map[string]any{"id": 41},
	}
	update := initArg(t, spec)
	require.Equal(t, resOK, f.execute("r", commandInit, update).status)
	require.Equal(t, resOK, f.execute("r", commandInit, update).status)
	require.Same(t, resource, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
	require.Equal(t, 1, resource.reconfigureCount)
	require.Equal(t, loaded.IncarnationID, resource.rctx.IncarnationID)
	require.Equal(t, loaded.IncarnationGeneration, resource.rctx.IncarnationGeneration)
	require.Equal(t, revisionID, resource.rctx.TargetRevision.RevisionID)
	var value string
	require.NoError(t, yson.Unmarshal(resource.rctx.TargetRevision.Spec, &value))
	require.Equal(t, "new", value)

	spec.revision["active_file_snapshot"] = map[string]any{"id": 42}
	conflict := f.execute("r", commandInit, initArg(t, spec))
	require.Equal(t, resError, conflict.status)
	require.Contains(t, conflict.errorMessage, "conflicting revisions")
	require.Equal(t, 1, resource.reconfigureCount)
	spec.configurationGeneration++
	spec.revision = nil
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	require.Nil(t, resource.rctx.TargetRevision)
}

func TestResourceStorePreservesBinaryRevisionKeys(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	values := map[string]int{"\xfe": 1, "\xff": 2}
	spec.revision = map[string]any{"spec": values}
	update := initArg(t, spec)
	require.Equal(t, resOK, f.execute("r", commandInit, update).status)
	require.Equal(t, resOK, f.execute("r", commandInit, update).status)
	var actual map[string]int
	require.NoError(t, yson.Unmarshal(f.instances[0].rctx.TargetRevision.Spec, &actual))
	require.Equal(t, values, actual)
	values["\xfe"] = 3
	require.Equal(t, resError, f.execute("r", commandInit, initArg(t, spec)).status)
}

func TestResourceStoreRejectsInvalidRevisionIDBeforeReconfigure(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	spec.configurationGeneration = 1
	for _, id := range []any{1.5, uint64(1) << 63} {
		spec.revision = map[string]any{"revision_id": id}
		require.Equal(t, resError, f.execute("r", commandInit, initArg(t, spec)).status)
	}
	require.Zero(t, f.instances[0].reconfigureCount)
	require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
}

func TestResourceStoreConvergeOnChangedDynamicSpec(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.dynamicParameters = map[string]any{"v": "1"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)

	// The same instance was reconfigured, not replaced.
	require.Len(t, f.instances, 1)
	require.Equal(t, 1, f.instances[0].reconfigureCount)

	// The old generation reference no longer matches; the new one does.
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
}

func TestResourceStoreNonReconfigurableResourceConverges(t *testing.T) {
	var instances []*plainResource
	store := newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			r := &plainResource{}
			instances = append(instances, r)
			return r
		},
	}, nopLogger())
	ctx := context.Background()

	require.Equal(t, resOK, store.execute(ctx, "r", commandInit, initArg(t, defaultInitSpec())).status)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resOK, store.execute(ctx, "r", commandInit, initArg(t, next)).status)

	// The generation advances without a rebuild.
	require.Len(t, instances, 1)
	require.Nil(t, acquiredResource(t, store, storeReference(t, "r", incarnationA, 0)))
	require.Same(t, instances[0], acquiredResource(t, store, storeReference(t, "r", incarnationA, 1)))
}

func TestResourceStoreStaticSpecChangeRejected(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.parameters = map[string]any{"a": "1"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.parameters = map[string]any{"a": "2"}
	outcome := f.execute("r", commandInit, initArg(t, next))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "Static resource spec changed")
}

func TestResourceStoreConflictingDynamicSpecsAtSameGenerationRejected(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.dynamicParameters = map[string]any{"v": "1"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)

	next := defaultInitSpec()
	next.dynamicParameters = map[string]any{"v": "2"}
	outcome := f.execute("r", commandInit, initArg(t, next))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "conflicting dynamic specs")

	// Check conflicts in order: static spec, dynamic spec, then revision.
	next.revision = map[string]any{"revision_id": 1}
	outcome = f.execute("r", commandInit, initArg(t, next))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "conflicting dynamic specs")

	next.parameters = map[string]any{"changed": true}
	outcome = f.execute("r", commandInit, initArg(t, next))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "Static resource spec changed")
	require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
}

func TestResourceStoreUnloadBarsNewAcquisition(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	require.True(t, f.instances[0].unloaded)

	// Unload is idempotent.
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
}

func TestResourceStoreRetiredIncarnationCannotBeRevived(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)

	outcome := f.execute("r", commandInit, initArg(t, defaultInitSpec()))
	require.Equal(t, resStaleIncarnation, outcome.status)
}

func TestResourceStoreReinitAfterUnloadCreatesFreshInstance(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)

	next := defaultInitSpec()
	next.incarnationID = incarnationB
	next.incarnationGeneration = 2
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.Len(t, f.instances, 2)
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationB, 0)))
}

func TestResourceStoreOutOfOrderInitConvergesToNewestIncarnation(t *testing.T) {
	f := newResourceFixture()
	newest := defaultInitSpec()
	newest.incarnationID = incarnationB
	newest.incarnationGeneration = 2
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, newest)).status)

	// A late init of the older incarnation must not displace the newer one.
	outcome := f.execute("r", commandInit, initArg(t, defaultInitSpec()))
	require.Equal(t, resStaleIncarnation, outcome.status)
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationB, 0)))
}

func TestResourceStoreLateUnloadCannotRetireSuccessor(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)

	next := defaultInitSpec()
	next.incarnationID = incarnationB
	next.incarnationGeneration = 2
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)

	// A late unload of the older incarnation is a no-op.
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationB, 0)))
}

func TestResourceStoreUnloadBeforeSuccessorInit(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	// UNLOAD is a fence even if the caller stopped waiting.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, resOK, f.store.execute(ctx, "r", commandUnload, unloadGenerationArg(t, incarnationB, 2)).status)
	next := defaultInitSpec()
	next.incarnationID = incarnationB
	next.incarnationGeneration = 2
	for range 2 {
		require.Equal(t, resStaleIncarnation, f.execute("r", commandInit, initArg(t, next)).status)
	}
	require.Len(t, f.instances, 1)
	require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))

	require.NoError(t, f.instances[0].rctx.Lifetime.Err())
	next.incarnationID = incarnationC
	next.incarnationGeneration = 3
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.Equal(t, 1, f.instances[0].unloadCount)
	require.ErrorIs(t, f.instances[0].rctx.Lifetime.Err(), context.Canceled)
}

func TestResourceStoreUnloadOrdersGenerationsIndependentlyOfCurrentInstance(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	init := func(id string, generation uint64) companion.EResourceExecuteStatus {
		spec := defaultInitSpec()
		spec.incarnationID = id
		spec.incarnationGeneration = generation
		return f.execute("r", commandInit, initArg(t, spec)).status
	}
	unload := func(id string, generation uint64) {
		require.Equal(t, resOK, f.execute("r", commandUnload, unloadGenerationArg(t, id, generation)).status)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, resError, f.store.execute(ctx, "r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Empty(t, f.store.entries)
	require.Equal(t, resOK, init(incarnationA, 0))
	unload(incarnationB, 2)
	unload(incarnationB, 0)
	require.Equal(t, resOK, init(incarnationA, 0))
	require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	unload(incarnationA, 0)
	require.Equal(t, 1, f.instances[0].unloadCount)
	require.ErrorIs(t, f.instances[0].rctx.Lifetime.Err(), context.Canceled)
	require.Equal(t, resStaleIncarnation, init(incarnationA, 1))
	require.Equal(t, resStaleIncarnation, init(incarnationB, 2))
	require.Equal(t, resOK, init(incarnationA, 3))
	unload(incarnationA, 0)
	require.Len(t, f.instances, 2)
	require.Same(t, f.instances[1], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	unload(incarnationA, 3)
	require.Equal(t, 1, f.instances[1].unloadCount)
	require.ErrorIs(t, f.instances[1].rctx.Lifetime.Err(), context.Canceled)
}

func TestResourceStoreUnloadWithoutGenerationFencesZero(t *testing.T) {
	f := newResourceFixture()
	arg, err := yson.Marshal(map[string]any{"incarnation_id": incarnationA})
	require.NoError(t, err)
	require.Equal(t, resOK, f.execute("r", commandUnload, arg).status)
	first := defaultInitSpec()
	first.incarnationGeneration = 0
	require.Equal(t, resStaleIncarnation, f.execute("r", commandInit, initArg(t, first)).status)
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
}

func TestResourceStoreUnloadBeforeInitCreatesTombstone(t *testing.T) {
	for _, generation := range []uint64{0, 1} {
		f := newResourceFixture()
		spec := defaultInitSpec()
		spec.incarnationGeneration = generation
		require.Equal(t, resOK, f.execute("r", commandUnload, unloadGenerationArg(t, incarnationA, generation)).status)
		require.Equal(t, resStaleIncarnation, f.execute("r", commandInit, initArg(t, spec)).status)
	}
}

func TestResourceStoreConfigurationGenerationsConverge(t *testing.T) {
	f := newResourceFixture()
	newest := defaultInitSpec()
	newest.configurationGeneration = 2
	newest.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, newest)).status)

	// An older generation converges without touching the newer state.
	older := defaultInitSpec()
	older.configurationGeneration = 1
	older.parameters = map[string]any{"obsolete": true}
	older.dynamicParameters = map[string]any{"v": "1"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, older)).status)
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 2)))
	require.Len(t, f.instances, 1)
}

func TestResourceStoreFailedReconfigureQuarantinesAndRecreatesResource(t *testing.T) {
	f := newResourceFixture()
	f.failReconfigure = true
	initial := defaultInitSpec()
	initial.revision = map[string]any{"revision_id": 17}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, initial)).status)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.revision = map[string]any{"revision_id": 18}
	next.dynamicParameters = map[string]any{"v": "2"}
	outcome := f.execute("r", commandInit, initArg(t, next))
	require.Equal(t, resError, outcome.status)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))

	// A batch restores generation 0 before keep-alive retries generation 1.
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, initial)).status)
	require.Same(t, f.instances[1], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	require.Equal(t, f.instances[0].rctx.IncarnationID, f.instances[1].rctx.IncarnationID)
	require.Equal(t, int64(17), f.instances[1].rctx.TargetRevision.RevisionID)
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.Len(t, f.instances, 3)
	require.ErrorIs(t, f.instances[1].rctx.Lifetime.Err(), context.Canceled)
	require.Equal(t, int64(18), f.instances[2].rctx.TargetRevision.RevisionID)
	require.Same(t, f.instances[2], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
}

func TestResourceStoreRebuildsDependentsAfterSameGenerationRecovery(t *testing.T) {
	f := newResourceFixture()
	leaf := initArg(t, defaultInitSpec())
	parent := defaultInitSpec()
	parent.dependencies = []map[string]any{dependencyNode("leaf", 0, "source")}
	root := defaultInitSpec()
	root.dependencies = []map[string]any{dependencyNode("parent", 0, "view")}
	require.Equal(t, resOK, f.execute("leaf", commandInit, leaf).status)
	require.Equal(t, resOK, f.execute("parent", commandInit, initArg(t, parent)).status)
	require.Equal(t, resOK, f.execute("root", commandInit, initArg(t, root)).status)
	refs := []CompanionResourceReference{
		aliasedReference(t, "root", incarnationA, 0, "root"),
		storeReference(t, "parent", incarnationA, 0),
		storeReference(t, "leaf", incarnationA, 0),
	}
	old := f.store.acquire(refs)
	require.NotNil(t, old)
	defer old.Release()

	f.instances[0].failReconfigure = true
	next := defaultInitSpec()
	next.configurationGeneration = 1
	require.Equal(t, resError, f.execute("leaf", commandInit, initArg(t, next)).status)
	// The wire references are unchanged throughout the replay.
	require.Equal(t, resOK, f.execute("leaf", commandInit, leaf).status)
	require.Nil(t, f.store.acquire(refs))
	require.Equal(t, resOK, f.execute("parent", commandInit, initArg(t, parent)).status)
	require.Nil(t, f.store.acquire(refs))
	require.Equal(t, resOK, f.execute("root", commandInit, initArg(t, root)).status)
	current := f.store.acquire(refs)
	require.NotNil(t, current)
	defer current.Release()

	readLeaf := func(lease *resourceLease) Resource {
		root := lease.Resources()["root"].(*trackingResource)
		parent := root.rctx.Dependencies["view"].(*trackingResource)
		return parent.rctx.Dependencies["source"]
	}
	require.Same(t, f.instances[3], readLeaf(current))
	require.Same(t, f.instances[0], readLeaf(old))
	require.False(t, f.instances[0].unloaded)
	old.Release()
	for _, retired := range f.instances[:3] {
		require.Equal(t, 1, retired.unloadCount)
	}
}

func TestResourceStoreRejectsStaleTransitiveConfiguration(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	leaf := defaultInitSpec()
	middle := defaultInitSpec()
	middle.dependencies = []map[string]any{dependencyNode("leaf", 0, "")}
	root := defaultInitSpec()
	root.dependencies = []map[string]any{dependencyNode("middle", 0, "")}
	require.Equal(t, resOK, f.execute("leaf", commandInit, initArg(t, leaf)).status)
	require.Equal(t, resOK, f.execute("middle", commandInit, initArg(t, middle)).status)
	require.Equal(t, resOK, f.execute("root", commandInit, initArg(t, root)).status)
	ref := storeReference(t, "root", incarnationA, 0)
	require.Same(t, f.instances[2], acquiredResource(t, f.store, ref))
	leaf.configurationGeneration = 1
	require.Equal(t, resOK, f.execute("leaf", commandInit, initArg(t, leaf)).status)
	require.Nil(t, acquiredResource(t, f.store, ref))
	require.Equal(t, resNotInitialized, f.execute("root", commandInit, initArg(t, root)).status)
}

func TestResourceStoreUnknownClass(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.resourceClass = "Unknown"
	outcome := f.execute("r", commandInit, initArg(t, spec))
	require.Equal(t, resNotFound, outcome.status)
}

func TestResourceStoreUnknownCommand(t *testing.T) {
	f := newResourceFixture()
	outcome := f.execute("r", companion.EResourceCommand(100), initArg(t, defaultInitSpec()))
	require.Equal(t, resUnsupported, outcome.status)
}

func TestResourceStoreMalformedArgument(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resError, f.execute("r", commandInit, nil).status)
	require.Equal(t, resError, f.execute("r", commandInit, []byte("[]")).status)
	require.Equal(t, resError, f.execute("r", commandUnload, []byte("{}")).status)
}

func TestResourceStoreFailedLoadIsRetryable(t *testing.T) {
	f := newResourceFixture()
	f.failLoad = true
	require.Equal(t, resError, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))

	f.failLoad = false
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	require.NotNil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
}

func TestResourceStoreDependencyAliasResolution(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)

	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "my_dep")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	dependent := f.instances[1]
	require.Same(t, f.instances[0], dependent.rctx.Dependencies["my_dep"])

	// Without an alias the dependency is exposed under its resource id.
	spec = defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r2", commandInit, initArg(t, spec)).status)
	require.Same(t, f.instances[0], f.instances[2].rctx.Dependencies["dep"])
}

func TestResourceStoreMissingAndStaleDependenciesAreRejected(t *testing.T) {
	f := newResourceFixture()
	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	outcome := f.execute("r", commandInit, initArg(t, spec))
	require.Equal(t, resNotInitialized, outcome.status)
	require.Contains(t, outcome.errorMessage, "dep")

	// A dependency at a different configuration generation is stale.
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	spec = defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 5, "")}
	outcome = f.execute("r", commandInit, initArg(t, spec))
	require.Equal(t, resNotInitialized, outcome.status)
}

func TestResourceStoreMissingDependencyDoesNotPinOtherResources(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{
		dependencyNode("dep", 0, "source"),
		dependencyNode("missing", 0, ""),
	}

	outcome := f.execute("r", commandInit, initArg(t, spec))
	require.Equal(t, resNotInitialized, outcome.status)
	require.Contains(t, outcome.errorMessage, "missing")
	require.Len(t, f.instances, 1)
	require.NoError(t, f.instances[0].rctx.Lifetime.Err())
	require.False(t, f.instances[0].unloaded)
	require.Equal(t, resOK, f.execute("dep", commandUnload, unloadArg(t, incarnationA)).status)
	require.Equal(t, 1, f.instances[0].unloadCount)
}

func TestResourceStoreDependencyReferenceChangeRecreatesDependent(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)

	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)

	// Advance the dependency, then re-init the dependent with the new reference.
	advanced := defaultInitSpec()
	advanced.configurationGeneration = 1
	advanced.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, advanced)).status)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.dependencies = []map[string]any{dependencyNode("dep", 1, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)

	// The leaf reconfigured in place, but the dependent must reload even
	// though the pointer to its dependency did not change.
	require.Len(t, f.instances, 3)
	require.Equal(t, 1, f.instances[0].reconfigureCount)
	require.Equal(t, 1, f.instances[1].unloadCount)
	dependent := f.instances[2]
	require.True(t, dependent.loaded)
	require.Same(t,
		acquiredResource(t, f.store, storeReference(t, "dep", incarnationA, 1)),
		dependent.rctx.Dependencies["dep"])
}

// blockingResource blocks in Load until released.
type blockingResource struct {
	lifetime context.Context
	loading  chan struct{}
	proceed  chan struct{}
	loaded   bool
}

func (r *blockingResource) Load(_ context.Context, rctx *ResourceContext) error {
	r.lifetime = rctx.Lifetime
	close(r.loading)
	<-r.proceed
	r.loaded = true
	return nil
}

func TestResourceStoreConcurrentInitLoadsOnce(t *testing.T) {
	loading := make(chan struct{})
	proceed := make(chan struct{})

	var instances []*blockingResource
	store := newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			r := &blockingResource{loading: loading, proceed: proceed}
			instances = append(instances, r)
			return r
		},
	}, nopLogger())

	outcomes := make(chan resourceCommandOutcome, 2)
	run := func() {
		outcomes <- store.execute(context.Background(), "r", commandInit, initArg(t, defaultInitSpec()))
	}

	go run()
	<-loading
	go run()
	close(proceed)

	require.Equal(t, resOK, (<-outcomes).status)
	require.Equal(t, resOK, (<-outcomes).status)
	require.Len(t, instances, 1)
	require.True(t, instances[0].loaded)
}

func TestResourceStoreCanceledInitDoesNotWaitForLoad(t *testing.T) {
	for _, action := range []string{"retry", "replace"} {
		t.Run(action, func(t *testing.T) {
			blocked := &blockingResource{loading: make(chan struct{}), proceed: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(blocked.proceed) })
			f := newResourceFixture()
			defer f.store.shutdown()
			defer resume()
			f.store.factories["Blocked"] = func() Resource { return blocked }
			spec := defaultInitSpec()
			spec.resourceClass = "Blocked"
			first := initArg(t, spec)
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			done := make(chan resourceCommandOutcome, 1)
			go func() { done <- f.store.execute(ctx, "r", commandInit, first) }()
			select {
			case <-blocked.loading:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			arg := first
			if action == "replace" {
				next := defaultInitSpec()
				next.incarnationID = incarnationB
				next.incarnationGeneration = 2
				arg = initArg(t, next)
			}
			waiter, cancel := context.WithCancel(ctx)
			defer cancel()
			retry := &initRetryContext{Context: waiter, waiting: make(chan struct{})}
			result := make(chan resourceCommandOutcome, 1)
			go func() { result <- f.store.execute(retry, "r", commandInit, arg) }()
			select {
			case <-retry.waiting:
				cancel()
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case out := <-result:
				require.Equal(t, resError, out.status)
				require.Contains(t, out.errorMessage, context.Canceled.Error())
			case <-ctx.Done():
				t.Fatal("canceled INIT is still waiting for the first load")
			}
			require.Empty(t, f.instances)
			resume()
			if action == "retry" {
				require.NoError(t, blocked.lifetime.Err())
				require.Equal(t, resOK, (<-done).status)
				require.Same(t, blocked, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
			} else {
				// Admission of the successor survives the cancellation of its RPC.
				require.ErrorIs(t, blocked.lifetime.Err(), context.Canceled)
				require.Equal(t, resStaleIncarnation, (<-done).status)
				require.Equal(t, resStaleIncarnation, f.execute("r", commandInit, first).status)
				require.Equal(t, resOK, f.execute("r", commandInit, arg).status)
				require.Len(t, f.instances, 1)
				require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationB, 0)))
			}
		})
	}
}

// Observing Done lets the test release the hook only after the retry has
// reached its cancellable wait.
type initRetryContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *initRetryContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func TestResourceStoreCanceledUpdateAfterSlotHandoff(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	parent := defaultInitSpec()
	parent.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, parent)).status)

	// Recovery and keep-alive both hold this permit while checking generation 0.
	permit := f.store.entries["dep"].lifecycleMu
	permit <- struct{}{}
	update := defaultInitSpec()
	update.configurationGeneration = 1
	arg := initArg(t, update)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	retry := &initRetryContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan resourceCommandOutcome, 1)
	go func() { done <- f.store.execute(retry, "dep", commandInit, arg) }()
	select {
	case <-retry.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Let the update win the select, but hold off its publication lookup.
	func() {
		f.store.mu.Lock()
		defer f.store.mu.Unlock()
		<-permit
		require.Eventually(t, func() bool { return len(permit) == 1 }, time.Second, time.Millisecond)
		cancel()
	}()
	outcome := <-done
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, context.Canceled.Error())
	require.Zero(t, f.instances[0].reconfigureCount)
	for i, id := range []string{"dep", "r"} {
		require.NoError(t, f.instances[i].rctx.Lifetime.Err())
		require.Same(t, f.instances[i], acquiredResource(t, f.store, storeReference(t, id, incarnationA, 0)))
	}
}

func TestResourceStoreRetrySpansLoadCompletion(t *testing.T) {
	loading := make(chan struct{})
	proceed := make(chan struct{})
	resume := sync.OnceFunc(func() { close(proceed) })
	defer resume()
	loads := 0
	store := newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			loads++
			return &blockingResource{loading: loading, proceed: proceed}
		},
	}, nopLogger())
	defer store.shutdown()
	argument := initArg(t, defaultInitSpec())
	first, cancel := context.WithCancel(context.Background())
	defer cancel()
	outcomes := make(chan resourceCommandOutcome, 2)
	run := func(ctx context.Context) { outcomes <- store.execute(ctx, "r", commandInit, argument) }
	go run(first)
	select {
	case <-loading:
	case out := <-outcomes:
		t.Fatalf("first load failed: %v", out)
	}
	cancel()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	retry := &initRetryContext{Context: ctx, waiting: make(chan struct{})}
	go run(retry)
	select {
	case <-retry.waiting:
	case out := <-outcomes:
		t.Fatalf("retry returned before load: %v", out)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	resume()
	for range 2 {
		select {
		case out := <-outcomes:
			require.Equal(t, resOK, out.status)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Equal(t, 1, loads)
}

type rpcBoundResource struct {
	trackingResource
	reconfigure bool
	onDeadline  func()
	failure     error
	cleanup     chan struct{}
	resume      chan struct{}
}

func (r *rpcBoundResource) Load(ctx context.Context, rctx *ResourceContext) error {
	if r.reconfigure {
		return r.trackingResource.Load(ctx, rctx)
	}
	<-ctx.Done()
	if r.onDeadline != nil {
		r.onDeadline()
	}
	if r.failure != nil {
		return r.failure
	}
	return xerrors.Errorf("loading: %w", ctx.Err())
}

func (r *rpcBoundResource) Reconfigure(ctx context.Context, _ *ResourceContext) error {
	<-ctx.Done()
	return xerrors.Errorf("reconfiguring: %w", status.FromContextError(ctx.Err()).Err())
}

func (r *rpcBoundResource) Unload() {
	close(r.cleanup)
	<-r.resume
}

func TestResourceStoreInitWaitsForSynchronousUnload(t *testing.T) {
	for _, action := range []string{"replace", "unload"} {
		t.Run(action, func(t *testing.T) {
			first := &rpcBoundResource{reconfigure: true, cleanup: make(chan struct{}), resume: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(first.resume) })
			created := 0
			store := newResourceStore(map[string]func() Resource{
				"First": func() Resource { return first },
				"TrackingResource": func() Resource {
					created++
					return &trackingResource{}
				},
			}, nopLogger())
			defer store.shutdown()
			defer resume()
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			spec := defaultInitSpec()
			spec.resourceClass = "First"
			require.Equal(t, resOK, store.execute(ctx, "r", commandInit, initArg(t, spec)).status)
			next := defaultInitSpec()
			next.incarnationID = incarnationB
			next.incarnationGeneration = 2
			arg := initArg(t, next)
			owner, cancel := context.WithCancel(ctx)
			defer cancel()
			original := make(chan resourceCommandOutcome, 1)
			command, argument := commandInit, arg
			want := resError
			if action == "unload" {
				command, argument = commandUnload, unloadArg(t, incarnationA)
				want = resOK
			}
			go func() { original <- store.execute(owner, "r", command, argument) }()
			select {
			case <-first.cleanup:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.ErrorIs(t, first.rctx.Lifetime.Err(), context.Canceled)
			cancel()
			// The first RPC is gone, but its synchronous unload still owns the slot.
			retry, expire := context.WithTimeout(ctx, 100*time.Millisecond)
			defer expire()
			out := store.execute(retry, "r", commandInit, arg)
			require.Equal(t, resError, out.status)
			require.Contains(t, out.errorMessage, context.DeadlineExceeded.Error())
			require.Zero(t, created)
			require.Nil(t, acquiredResource(t, store, storeReference(t, "r", incarnationB, 0)))
			resume()
			require.Equal(t, want, (<-original).status)
			require.Equal(t, resOK, store.execute(ctx, "r", commandInit, arg).status)
			require.Equal(t, 1, created)
			require.NotNil(t, acquiredResource(t, store, storeReference(t, "r", incarnationB, 0)))
		})
	}
}

func TestResourceStoreUnloadDuringRebuildSkipsFactory(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	arg := initArg(t, defaultInitSpec())
	require.Equal(t, resOK, f.execute("dep", commandInit, arg).status)
	require.Equal(t, resOK, f.execute("r", commandInit, arg).status)
	first := f.instances[1]
	first.onUnload = func() {
		require.ErrorIs(t, first.rctx.Lifetime.Err(), context.Canceled)
		require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	}

	// A new dependency forces a rebuild within the same incarnation.
	parent := defaultInitSpec()
	parent.configurationGeneration++
	parent.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resStaleIncarnation, f.execute("r", commandInit, initArg(t, parent)).status)
	require.Equal(t, 1, first.unloadCount)
	require.Len(t, f.instances, 2)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
}

func TestResourceStoreRetryAfterOwnerDeadline(t *testing.T) {
	for _, scenario := range []string{"load", "reconfigure", "failure", "retired", "dependency"} {
		t.Run(scenario, func(t *testing.T) {
			first := &rpcBoundResource{reconfigure: scenario == "reconfigure", cleanup: make(chan struct{}), resume: make(chan struct{})}
			if scenario == "failure" {
				first.failure = xerrors.New("resource failed")
			}
			resume := sync.OnceFunc(func() { close(first.resume) })
			loads := 0
			store := newResourceStore(map[string]func() Resource{
				"Dependency": func() Resource { return &trackingResource{} },
				"TrackingResource": func() Resource {
					loads++
					if loads == 1 {
						return first
					}
					return &trackingResource{}
				},
			}, nopLogger())
			defer store.shutdown()
			defer resume()
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			spec := defaultInitSpec()
			if first.reconfigure {
				require.Equal(t, resOK, store.execute(ctx, "r", commandInit, initArg(t, spec)).status)
				spec.configurationGeneration++
			}
			if scenario == "dependency" {
				dep := defaultInitSpec()
				dep.resourceClass = "Dependency"
				require.Equal(t, resOK, store.execute(ctx, "dep", commandInit, initArg(t, dep)).status)
				spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
				unload := unloadArg(t, incarnationA)
				first.onDeadline = func() { store.execute(ctx, "dep", commandUnload, unload) }
			}
			argument := initArg(t, spec)
			owner, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			original := make(chan resourceCommandOutcome, 1)
			go func() { original <- store.execute(owner, "r", commandInit, argument) }()
			select {
			case <-first.cleanup:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case out := <-original:
				t.Fatalf("hook not reached: %v", out)
			}
			retry := &initRetryContext{Context: ctx, waiting: make(chan struct{})}
			response := make(chan resourceCommandOutcome, 1)
			go func() { response <- store.execute(retry, "r", commandInit, argument) }()
			select {
			case <-retry.waiting:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case out := <-response:
				t.Fatalf("retry did not wait for cleanup: %v", out)
			}
			if scenario == "retired" {
				require.Equal(t, resOK, store.execute(ctx, "r", commandUnload, unloadArg(t, incarnationA)).status)
			}
			resume()
			require.Equal(t, resError, (<-original).status)
			out := <-response
			require.NoError(t, ctx.Err())
			switch scenario {
			case "dependency":
				require.Equal(t, resNotInitialized, out.status)
				require.Equal(t, 1, loads)
			case "retired":
				require.Equal(t, resStaleIncarnation, out.status)
				require.Equal(t, 1, loads)
			default:
				// The retry waits for the owner's cleanup, then runs a hook of its own.
				require.Equal(t, resOK, out.status)
				require.Equal(t, 2, loads)
				require.NotNil(t, acquiredResource(t, store, storeReference(t, "r", incarnationA, spec.configurationGeneration)))
			}
		})
	}
}

type waitingResource struct {
	trackingResource
	started chan *ResourceContext
	failure func(context.Context) error
}

func (r *waitingResource) Load(_ context.Context, rctx *ResourceContext) error {
	r.started <- rctx
	select {
	case <-rctx.Lifetime.Done():
		if r.failure != nil {
			return r.failure(rctx.Lifetime)
		}
		return nil
	case <-time.After(5 * time.Second):
		return xerrors.New("load was not canceled")
	}
}

func TestResourceStoreCancelsPendingLoad(t *testing.T) {
	for _, action := range []string{
		"unload", "replace", "dependency", "dependency-canceled", "dependency-grpc", "dependency-failed", "stop", "shutdown",
	} {
		t.Run(action, func(t *testing.T) {
			blocked := &waitingResource{started: make(chan *ResourceContext, 1)}
			switch action {
			case "dependency-canceled":
				blocked.failure = func(lifetime context.Context) error { return xerrors.Errorf("initializing: %w", lifetime.Err()) }
			case "dependency-grpc":
				blocked.failure = func(lifetime context.Context) error { return status.FromContextError(lifetime.Err()).Err() }
			case "dependency-failed":
				blocked.failure = func(context.Context) error { return xerrors.New("unrelated failure") }
			}
			store := newResourceStore(map[string]func() Resource{
				"TrackingResource": func() Resource { return &trackingResource{failReconfigure: true} },
				"Waiting":          func() Resource { return blocked },
			}, nopLogger())
			defer store.shutdown()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.Equal(t, resOK, store.execute(ctx, "dep", commandInit, initArg(t, defaultInitSpec())).status)
			spec := defaultInitSpec()
			spec.resourceClass = "Waiting"
			spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
			arg := initArg(t, spec)
			original := make(chan resourceCommandOutcome, 1)
			go func() { original <- store.execute(ctx, "r", commandInit, arg) }()
			var rctx *ResourceContext
			select {
			case rctx = <-blocked.started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			next := defaultInitSpec()
			next.incarnationID = incarnationB
			next.incarnationGeneration = 2
			successor := initArg(t, next)
			expired, expire := context.WithCancel(ctx)
			expire()
			require.Equal(t, resError, store.execute(expired, "r", commandInit, successor).status)
			require.Equal(t, resOK, store.execute(ctx, "r", commandUnload, unloadArg(t, incarnationC)).status)
			next.incarnationGeneration = 1
			require.Equal(t, resStaleIncarnation, store.execute(ctx, "r", commandInit, initArg(t, next)).status)
			malformed := []byte("{incarnation_id=\"" + incarnationB + "\";incarnation_generation=2;}")
			require.Equal(t, resError, store.execute(ctx, "r", commandInit, malformed).status)
			require.NoError(t, rctx.Lifetime.Err())

			retry := &initRetryContext{Context: ctx, waiting: make(chan struct{})}
			response := make(chan resourceCommandOutcome, 1)
			go func() { response <- store.execute(retry, "r", commandInit, arg) }()
			select {
			case <-retry.waiting:
			case out := <-response:
				t.Fatalf("retry returned before cancellation: %v", out)
			case out := <-original:
				t.Fatalf("init returned before cancellation: %v", out)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			want := resStaleIncarnation
			switch action {
			case "unload":
				require.Equal(t, resOK, store.execute(expired, "r", commandUnload, unloadArg(t, incarnationA)).status)
			case "replace":
				// The successor cancels the pending load, waits for it to unwind and loads.
				require.Equal(t, resOK, store.execute(ctx, "r", commandInit, successor).status)
			case "dependency-grpc":
				update := defaultInitSpec()
				update.configurationGeneration++
				require.Equal(t, resError, store.execute(ctx, "dep", commandInit, initArg(t, update)).status)
				want = resNotInitialized
			case "dependency", "dependency-canceled", "dependency-failed":
				require.Equal(t, resOK, store.execute(ctx, "dep", commandUnload, unloadArg(t, incarnationA)).status)
				want = resNotInitialized
			case "stop":
				store.stop()
				// An accepted batch without resources can still finish during drain.
				require.Same(t, emptyResourceLease, store.acquire(nil))
				want = resError
			case "shutdown":
				store.shutdown()
				want = resError
			}
			require.ErrorIs(t, rctx.Lifetime.Err(), context.Canceled)
			check := func(result <-chan resourceCommandOutcome, expected companion.EResourceExecuteStatus) {
				t.Helper()
				select {
				case out := <-result:
					require.Equal(t, expected, out.status)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			// Only the owner sees the hook failure; the retry sees the missing dependency.
			if action == "dependency-failed" {
				check(original, resError)
			} else {
				check(original, want)
			}
			check(response, want)
			require.NoError(t, ctx.Err())
			require.Equal(t, 1, blocked.unloadCount)
			if action == "replace" {
				require.Equal(t, resStaleIncarnation, store.execute(ctx, "r", commandInit, arg).status)
				require.Equal(t, resOK, store.execute(ctx, "r", commandInit, successor).status)
			}
		})
	}
}

func TestResourceStoreDependencyReconfiguredDuringLoad(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	dependency := f.instances[0]
	first := &trackingResource{}
	second := &trackingResource{}
	created := 0
	f.store.factories["Parent"] = func() Resource {
		created++
		if created == 1 {
			return first
		}
		return second
	}
	first.onLoad = func() {
		update := defaultInitSpec()
		update.configurationGeneration++
		require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, update)).status)
		require.Equal(t, 1, dependency.reconfigureCount)
		require.NoError(t, first.rctx.Lifetime.Err())
	}
	parent := defaultInitSpec()
	parent.resourceClass = "Parent"
	parent.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, parent)).status)
	require.True(t, first.loaded)
	require.NoError(t, first.rctx.Lifetime.Err())
	require.Zero(t, first.unloadCount)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))

	parent.configurationGeneration++
	parent.dependencies = []map[string]any{dependencyNode("dep", 1, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, parent)).status)
	require.ErrorIs(t, first.rctx.Lifetime.Err(), context.Canceled)
	require.Equal(t, 1, first.unloadCount)
	require.Equal(t, 2, created)
	require.Same(t, second, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
	require.Same(t, dependency, second.rctx.Dependencies["dep"])
	require.NoError(t, second.rctx.Lifetime.Err())
}

func TestResourceStoreLifetimeFollowsPhysicalInstance(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	first := initArg(t, defaultInitSpec())
	ctx, cancel := context.WithCancel(context.Background())
	require.Equal(t, resOK, f.store.execute(ctx, "leaf", commandInit, first).status)
	cancel()
	leaf := f.instances[0]
	lifetime := leaf.rctx.Lifetime
	next := defaultInitSpec()
	next.configurationGeneration = 1
	require.Equal(t, resOK, f.execute("leaf", commandInit, initArg(t, next)).status)
	require.Same(t, lifetime, leaf.rctx.Lifetime)
	require.NoError(t, lifetime.Err())

	middle := defaultInitSpec()
	middle.dependencies = []map[string]any{dependencyNode("leaf", 1, "")}
	root := defaultInitSpec()
	root.dependencies = []map[string]any{dependencyNode("middle", 0, "")}
	require.Equal(t, resOK, f.execute("middle", commandInit, initArg(t, middle)).status)
	require.Equal(t, resOK, f.execute("root", commandInit, initArg(t, root)).status)
	refs := []CompanionResourceReference{
		storeReference(t, "root", incarnationA, 0),
		storeReference(t, "middle", incarnationA, 0),
		storeReference(t, "leaf", incarnationA, 1),
	}
	lease := f.store.acquire(refs)
	require.NotNil(t, lease)
	defer lease.Release()
	leaf.failReconfigure = true
	next.configurationGeneration = 2
	require.Equal(t, resError, f.execute("leaf", commandInit, initArg(t, next)).status)
	for _, r := range f.instances {
		require.ErrorIs(t, r.rctx.Lifetime.Err(), context.Canceled)
		require.False(t, r.unloaded)
	}
	require.Nil(t, f.store.acquire(refs))
	next.configurationGeneration = 1
	require.Equal(t, resOK, f.execute("leaf", commandInit, initArg(t, next)).status)
	require.Equal(t, resOK, f.execute("middle", commandInit, initArg(t, middle)).status)
	require.Equal(t, resOK, f.execute("root", commandInit, initArg(t, root)).status)
	lease.Release()
	for _, r := range f.instances[:3] {
		require.Equal(t, 1, r.unloadCount)
	}
	for _, r := range f.instances[3:] {
		require.NoError(t, r.rctx.Lifetime.Err())
	}
}

func TestResourceStoreAcquireResolvesAliases(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)

	lease := f.store.acquire([]CompanionResourceReference{
		aliasedReference(t, "r", incarnationA, 0, "view"),
		storeReference(t, "r", incarnationA, 0),
	})
	require.NotNil(t, lease)
	require.Len(t, lease.Resources(), 1)
	require.Same(t, f.instances[0], lease.Resources()["view"])
	lease.Release()

	// A stale transitive dependency rejects the batch and releases the
	// direct resource acquired earlier in the same attempt.
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	require.Nil(t, f.store.acquire([]CompanionResourceReference{
		aliasedReference(t, "r", incarnationA, 0, "view"),
		storeReference(t, "dep", incarnationA, 7),
	}))
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.Equal(t, 1, f.instances[0].unloadCount)
}

func TestResourceStoreUnloadWaitsForBatchesHoldingTheInstance(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	resource := f.instances[0]

	view := aliasedReference(t, "r", incarnationA, 0, "view")
	lease := f.store.acquire([]CompanionResourceReference{view})
	require.NotNil(t, lease)
	require.Same(t, resource, lease.Resources()["view"])

	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.Nil(t, f.store.acquire([]CompanionResourceReference{view}))
	require.ErrorIs(t, resource.rctx.Lifetime.Err(), context.Canceled)
	next := defaultInitSpec()
	next.incarnationID = incarnationB
	next.incarnationGeneration = 2
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.Same(t, f.instances[1], acquiredResource(t, f.store, storeReference(t, "r", incarnationB, 0)))
	require.False(t, resource.unloaded)

	lease.Release()
	require.True(t, resource.unloaded)
}

func TestResourceStoreReplacingInstanceWaitsForBatchesHoldingIt(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	old := f.instances[0]

	lease := f.store.acquire([]CompanionResourceReference{
		aliasedReference(t, "r", incarnationA, 0, "view"),
	})
	require.NotNil(t, lease)

	// A fresh incarnation replaces the instance under a running batch.
	next := defaultInitSpec()
	next.incarnationID = incarnationB
	next.incarnationGeneration = 2
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.ErrorIs(t, old.rctx.Lifetime.Err(), context.Canceled)
	require.False(t, old.unloaded)
	require.Same(t, old, lease.Resources()["view"])

	lease.Release()
	require.True(t, old.unloaded)
}

func TestResourceStoreDependencyOutlivesItsDependent(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)

	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	dependency, dependent := f.instances[0], f.instances[1]

	// Retiring the dependency must not tear it down while a dependent that
	// captured it is still alive.
	require.Equal(t, resOK, f.execute("dep", commandUnload, unloadArg(t, incarnationA)).status)
	require.ErrorIs(t, dependent.rctx.Lifetime.Err(), context.Canceled)
	require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 0)))
	require.False(t, dependency.unloaded)

	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.True(t, dependent.unloaded)
	require.True(t, dependency.unloaded)
}

// unloadOrder records the ids of the resources unloaded so far.
type unloadOrder struct {
	mu  sync.Mutex
	ids []string
}

func (o *unloadOrder) record(resourceID string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ids = append(o.ids, resourceID)
}

func (o *unloadOrder) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.ids)
}

// orderRecordingResource reports its own teardown into a shared order log.
type orderRecordingResource struct {
	trackingResource
	order *unloadOrder
	id    string
}

func (r *orderRecordingResource) Unload() {
	id := r.id
	if r.rctx != nil {
		id = r.rctx.ResourceID
	}
	r.order.record(id)
	r.trackingResource.Unload()
}

func TestResourceStoreShutdownDuringFactory(t *testing.T) {
	order := &unloadOrder{}
	dependency := &orderRecordingResource{order: order}
	candidate := &orderRecordingResource{order: order, id: "candidate"}
	var store *resourceStore
	store = newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource { return dependency },
		"Candidate": func() Resource {
			store.shutdown()
			return candidate
		},
	}, nopLogger())
	ctx := context.Background()
	require.Equal(t, resOK, store.execute(ctx, "dep", commandInit, initArg(t, defaultInitSpec())).status)
	spec := defaultInitSpec()
	spec.resourceClass = "Candidate"
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resError, store.execute(ctx, "r", commandInit, initArg(t, spec)).status)
	require.False(t, candidate.loaded)
	require.Nil(t, candidate.rctx)
	require.Equal(t, []string{"candidate", "dep"}, order.snapshot())
}

func TestResourceStoreDependencyIsUnloadedAfterItsDependentWhateverTheLeaseOrder(t *testing.T) {
	order := &unloadOrder{}
	store := newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			return &orderRecordingResource{order: order}
		},
	}, nopLogger())
	ctx := context.Background()

	// "a_pool" sorts before "z_service", and the worker sorts a job's references
	// by resource id, so the lease releases the dependency first.
	require.Equal(t, resOK, store.execute(ctx, "a_pool", commandInit, initArg(t, defaultInitSpec())).status)

	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("a_pool", 0, "")}
	require.Equal(t, resOK, store.execute(ctx, "z_service", commandInit, initArg(t, spec)).status)

	lease := store.acquire([]CompanionResourceReference{
		aliasedReference(t, "a_pool", incarnationA, 0, "dep"),
		aliasedReference(t, "z_service", incarnationA, 0, "svc"),
	})
	require.NotNil(t, lease)

	require.Equal(t, resOK, store.execute(ctx, "z_service", commandUnload, unloadArg(t, incarnationA)).status)
	require.Equal(t, resOK, store.execute(ctx, "a_pool", commandUnload, unloadArg(t, incarnationA)).status)
	require.Empty(t, order.snapshot())

	lease.Release()
	// The dependent must be torn down before the dependency it was built from,
	// however the lease happened to walk its handles.
	require.Equal(t, []string{"z_service", "a_pool"}, order.snapshot())
}

func TestResourceStoreFailedLoadUnloadsTheHalfBuiltInstance(t *testing.T) {
	resource := &trackingResource{failLoad: true}
	var errAtUnload error
	resource.onUnload = func() { errAtUnload = resource.rctx.Lifetime.Err() }
	store := newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource { return resource },
	}, nopLogger())
	defer store.shutdown()
	require.Equal(t, resError, store.execute(context.Background(), "r", commandInit, initArg(t, defaultInitSpec())).status)

	// The worker retries init forever, so anything the failed load opened has
	// to be released instead of piling up per attempt.
	require.Equal(t, 1, resource.unloadCount)
	require.ErrorIs(t, errAtUnload, context.Canceled)
}

func TestResourceStorePanickingFactoryDoesNotStrandDependencyReferences(t *testing.T) {
	f := newResourceFixture()
	f.store.factories["PanickingResource"] = func() Resource {
		panic("factory failed")
	}
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	dependency := f.instances[0]

	spec := defaultInitSpec()
	spec.resourceClass = "PanickingResource"
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "dep")}
	// The worker retries init forever, so a construction that never gets as far
	// as a loaded instance must still give the dependency references back.
	for attempt := 0; attempt < 3; attempt++ {
		require.Equal(t, resError, f.execute("r", commandInit, initArg(t, spec)).status)
	}

	require.Equal(t, resOK, f.execute("dep", commandUnload, unloadArg(t, incarnationA)).status)
	require.True(t, dependency.unloaded)
}

type panickingResource struct {
	trackingResource
	hook string
}

func (r *panickingResource) Load(ctx context.Context, rctx *ResourceContext) error {
	err := r.trackingResource.Load(ctx, rctx)
	if r.hook == "Load" {
		panic("partial load")
	}
	return err
}

func (r *panickingResource) Reconfigure(context.Context, *ResourceContext) error {
	panic("failed switch")
}

func (r *panickingResource) Unload() {
	r.trackingResource.Unload()
	if r.hook == "Unload" {
		panic("failed cleanup")
	}
}

func TestResourceStoreRecoversHookPanics(t *testing.T) {
	for _, hook := range []string{"Load", "Reconfigure", "Unload"} {
		t.Run(hook, func(t *testing.T) {
			f := newResourceFixture()
			require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
			broken := &panickingResource{hook: hook}
			f.store.factories["Panicking"] = func() Resource { return broken }
			spec := defaultInitSpec()
			spec.resourceClass = "Panicking"
			spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
			result := f.execute("r", commandInit, initArg(t, spec))
			switch hook {
			case "Load":
				require.Equal(t, resError, result.status)
				require.Contains(t, result.errorMessage, "partial load")
			case "Reconfigure":
				require.Equal(t, resOK, result.status)
				spec.configurationGeneration = 1
				result = f.execute("r", commandInit, initArg(t, spec))
				require.Equal(t, resError, result.status)
				require.Contains(t, result.errorMessage, "failed switch")
				refs := []CompanionResourceReference{
					aliasedReference(t, "r", incarnationA, 0, "view"),
					storeReference(t, "dep", incarnationA, 0),
				}
				require.Nil(t, f.store.acquire(refs))
				f.store.factories["Panicking"] = f.store.factories["TrackingResource"]
				require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
				refs[0].ConfigurationGeneration = 1
				lease := f.store.acquire(refs)
				require.NotNil(t, lease)
				require.Same(t, f.instances[1], lease.Resources()["view"])
				lease.Release()
			case "Unload":
				require.Equal(t, resOK, result.status)
			}
			require.Equal(t, resOK, f.execute("dep", commandUnload, unloadArg(t, incarnationA)).status)
			require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
			require.Equal(t, 1, broken.unloadCount)
			require.Equal(t, 1, f.instances[0].unloadCount)
			require.Equal(t, resOK, f.execute("other", commandInit, initArg(t, defaultInitSpec())).status)
		})
	}
}

func TestResourceStoreShutdownUnloadsEveryHostedResource(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)

	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "dep")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	require.Len(t, f.instances, 2)
	dependency, dependent := f.instances[0], f.instances[1]

	f.store.shutdown()
	require.True(t, dependent.unloaded)
	require.True(t, dependency.unloaded)
	require.Nil(t, f.store.acquire([]CompanionResourceReference{
		storeReference(t, "r", incarnationA, 0),
	}))

	// Idempotent: a second shutdown finds nothing left to release, so no
	// reference is dropped twice and no hook runs again.
	f.store.shutdown()
	require.Equal(t, 1, dependent.unloadCount)
	require.Equal(t, 1, dependency.unloadCount)
}

func TestResourceStoreShutdownWaitsForBatchesHoldingTheInstance(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	resource := f.instances[0]

	lease := f.store.acquire([]CompanionResourceReference{
		aliasedReference(t, "r", incarnationA, 0, "view"),
	})
	require.NotNil(t, lease)

	// The batch still holding the instance keeps a usable object; shutdown does
	// not wait for it.
	f.store.shutdown()
	require.False(t, resource.unloaded)
	require.Same(t, resource, lease.Resources()["view"])

	lease.Release()
	require.True(t, resource.unloaded)
}

func TestResourceStoreDependencyRetiredBeforeCommit(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	dependency := f.instances[0]
	candidate := &trackingResource{}
	retired := make(chan struct{})
	candidate.onLoad = func() {
		// Let dependency retirement win the store mutex. The hook can finish
		// successfully, but publication must observe the cancellation.
		f.store.mu.Lock()
		go func() {
			detached := f.store.entries["dep"].detachLocked()
			f.store.mu.Unlock()
			detached.release()
			close(retired)
		}()
	}
	f.store.factories["Candidate"] = func() Resource { return candidate }
	spec := defaultInitSpec()
	spec.resourceClass = "Candidate"
	spec.configurationGeneration = 1
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	outcome := f.execute("r", commandInit, initArg(t, spec))
	<-retired
	require.True(t, candidate.loaded)
	require.Equal(t, resNotInitialized, outcome.status)
	entry := f.store.entries["r"]
	require.Nil(t, entry.handle)
	require.Nil(t, entry.applied)
	require.Zero(t, entry.configurationGeneration)
	require.Equal(t, 1, candidate.unloadCount)
	require.Equal(t, 1, dependency.unloadCount)
}

func TestResourceStoreInitFinishingAfterShutdownDoesNotStrandTheInstance(t *testing.T) {
	var store *resourceStore
	var instances []*trackingResource
	drained := false

	store = newResourceStore(map[string]func() Resource{
		"TrackingResource": func() Resource {
			r := &trackingResource{}
			// Stands in for a command still running user code when the serving
			// generation is torn down: the transport does not wait for handlers.
			r.onLoad = func() {
				store.shutdown()
				drained = true
			}
			instances = append(instances, r)
			return r
		},
	}, nopLogger())

	outcome := store.execute(context.Background(), "r", commandInit, initArg(t, defaultInitSpec()))
	require.True(t, drained)
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "shut down")

	// The entry is unreachable by then, so publishing would strand the instance:
	// it must be torn down instead.
	require.Len(t, instances, 1)
	require.True(t, instances[0].unloaded)
	require.Nil(t, store.acquire([]CompanionResourceReference{
		storeReference(t, "r", incarnationA, 0),
	}))
}

func TestResourceStoreCommandsAreRefusedOnceTheStoreIsShutDown(t *testing.T) {
	f := newResourceFixture()
	f.store.shutdown()

	// A late command must not repopulate the store it was just drained from.
	outcome := f.execute("r", commandInit, initArg(t, defaultInitSpec()))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "shut down")
	require.Equal(t, resError, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)

	require.Empty(t, f.instances)
	require.Empty(t, f.store.entries)
	require.Nil(t, f.store.acquire([]CompanionResourceReference{
		storeReference(t, "r", incarnationA, 0),
	}))
}

func TestResourceStoreReconfigureBarsAcquisitionsWhileItRuns(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	f.instances[0].onReconfigure = func() error {
		// No batch may start against half-applied parameters, at either generation.
		for _, generation := range []uint64{0, 1} {
			require.Nil(t, acquiredResource(t, f.store, storeReference(t, "r", incarnationA, generation)))
		}
		return nil
	}
	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
	require.Equal(t, 1, f.instances[0].reconfigureCount)
	require.Same(t, f.instances[0], acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1)))
}

func TestCompanionResourceGUIDTextProtoMapping(t *testing.T) {
	// INCARNATION_A = "1-2-3-4": Parts32[3]=1, [2]=2, [1]=3, [0]=4;
	// proto halves are first=(3<<32)|4, second=(1<<32)|2.
	parsed := mustParseGUID(t, incarnationA)
	fromProto := misc.NewGUIDFromProto(&misc.TGuid{
		First:  proto.Uint64(3<<32 | 4),
		Second: proto.Uint64(1<<32 | 2),
	})
	require.Equal(t, parsed, fromProto)
}

func TestResourceStoreUnloadDropsTheRetiredContext(t *testing.T) {
	f := newResourceFixture()
	defer f.store.shutdown()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	entry := f.store.entries["r"]
	require.NotNil(t, entry.publishedContext)
	retired := entry.handle
	dependency := f.store.entries["dep"].handle
	require.Contains(t, dependency.dependents, retired)

	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.NotContains(t, dependency.dependents, retired)

	// The entry outlives the instance, so a retained context would keep the retired
	// dependency instances and parsed parameters reachable for the process's life.
	require.Nil(t, entry.publishedContext)
	require.Nil(t, entry.applied)
	require.Nil(t, entry.dependencies)
}

func TestResourceStoreFailedReplacementDropsTheRetiredContext(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("dep", commandInit, initArg(t, defaultInitSpec())).status)
	spec := defaultInitSpec()
	spec.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, spec)).status)
	entry := f.store.entries["r"]
	require.NotNil(t, entry.publishedContext)

	// Same incarnation, changed dependency references: the entry detaches its
	// instance and then fails on the unavailable dependency, so it must keep
	// nothing of it.
	absent := defaultInitSpec()
	absent.dependencies = []map[string]any{dependencyNode("absent", 0, "")}
	require.Equal(t, resNotInitialized, f.execute("r", commandInit, initArg(t, absent)).status)

	require.Nil(t, entry.publishedContext)
	// The static-spec history survives: the immutability check needs it even when
	// a replacement fails.
	require.NotNil(t, entry.applied)
}

func TestResourceStoreFailedReconfigureDropsTheQuarantinedContext(t *testing.T) {
	f := newResourceFixture()
	f.failReconfigure = true
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	entry := f.store.entries["r"]
	require.NotNil(t, entry.publishedContext)

	next := defaultInitSpec()
	next.configurationGeneration = 1
	next.dynamicParameters = map[string]any{"v": "2"}
	require.Equal(t, resError, f.execute("r", commandInit, initArg(t, next)).status)

	// The failed hook detached the instance, so the entry serves nothing and must
	// not keep the quarantined generation's dependencies and parameters reachable.
	require.Nil(t, entry.publishedContext)
	require.Nil(t, entry.dependencies)
	changed := next
	changed.parameters = map[string]any{"new": "static"}
	outcome := f.execute("r", commandInit, initArg(t, changed))
	require.Equal(t, resError, outcome.status)
	require.Contains(t, outcome.errorMessage, "Static resource spec changed")
	require.Len(t, f.instances, 1)
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, next)).status)
}

func TestResourceStoreRetirementDuringReconfigure(t *testing.T) {
	for _, action := range []string{"stop", "shutdown", "unload"} {
		t.Run(action, func(t *testing.T) {
			f := newResourceFixture()
			store := f.store
			defer store.shutdown()
			require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
			resource := f.instances[0]
			lifetime := resource.rctx.Lifetime
			resource.onReconfigure = func() error {
				switch action {
				case "stop":
					store.stop()
				case "shutdown":
					store.shutdown()
				case "unload":
					require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
				}
				require.ErrorIs(t, lifetime.Err(), context.Canceled)
				require.False(t, resource.unloaded)
				return nil
			}
			next := defaultInitSpec()
			next.configurationGeneration = 1
			next.dynamicParameters = map[string]any{"v": "2"}
			outcome := f.execute("r", commandInit, initArg(t, next))
			require.Len(t, f.instances, 1)
			require.Equal(t, 1, resource.reconfigureCount)
			if action != "unload" {
				require.Equal(t, resError, outcome.status)
				require.Contains(t, outcome.errorMessage, "shut down")
			} else {
				require.Equal(t, resStaleIncarnation, outcome.status)
			}
			require.Same(t, lifetime, resource.rctx.Lifetime)
			require.Equal(t, 1, resource.unloadCount)
			require.Nil(t, acquiredResource(t, store, storeReference(t, "r", incarnationA, 1)))
		})
	}
}

func TestResourceStoreDependencyRetiredDuringReconfigure(t *testing.T) {
	failure := errors.New("reconfigure failed")
	grpcCanceled := status.FromContextError(context.Canceled).Err()
	for _, tc := range []struct {
		name string
		err  error
		want companion.EResourceExecuteStatus
	}{
		{"return", nil, resNotInitialized},
		{"fail", failure, resError},
		{"mixed", errors.Join(failure, context.Canceled), resError},
		{"wrapped-mixed-grpc", xerrors.Errorf("applying: %w", errors.Join(grpcCanceled, failure)), resError},
		{"canceled", errors.Join(context.Canceled, grpcCanceled), resNotInitialized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newResourceFixture()
			defer f.store.shutdown()
			dep := initArg(t, defaultInitSpec())
			require.Equal(t, resOK, f.execute("dep", commandInit, dep).status)
			f.instances[0].failReconfigure = true
			initial := defaultInitSpec()
			initial.dependencies = []map[string]any{dependencyNode("dep", 0, "")}
			require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, initial)).status)
			parent := f.instances[1]
			parent.onReconfigure = func() error {
				update := defaultInitSpec()
				update.configurationGeneration++
				require.Equal(t, resError, f.execute("dep", commandInit, initArg(t, update)).status)
				require.ErrorIs(t, parent.rctx.Lifetime.Err(), context.Canceled)
				require.False(t, parent.unloaded)
				return tc.err
			}
			next := initial
			next.configurationGeneration++
			update := initArg(t, next)
			outcome := f.execute("r", commandInit, update)
			require.Equal(t, tc.want, outcome.status)
			if tc.want == resError {
				require.Contains(t, outcome.errorMessage, failure.Error())
			}
			require.Equal(t, 1, parent.unloadCount)

			// Restore generation 0 for a batch, then retry the target. Only
			// the parent's own hook failure requires another clean load.
			require.Equal(t, resOK, f.execute("dep", commandInit, dep).status)
			require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, initial)).status)
			require.Len(t, f.instances, 4)
			restored := f.instances[3]
			require.Equal(t, resOK, f.execute("r", commandInit, update).status)
			current := acquiredResource(t, f.store, storeReference(t, "r", incarnationA, 1))
			if tc.want == resError {
				require.Equal(t, 1, restored.unloadCount)
				require.Zero(t, restored.reconfigureCount)
				require.Len(t, f.instances, 5)
				require.Same(t, f.instances[4], current)
			} else {
				require.Equal(t, 1, restored.reconfigureCount)
				require.Same(t, restored, current)
			}
		})
	}
}

func TestResourceStoreShutdownRacingALifecycleCommand(t *testing.T) {
	// Exercise a converged init racing shutdown under the race detector.
	for attempt := 0; attempt < 200; attempt++ {
		f := newResourceFixture()
		require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
		argument := initArg(t, defaultInitSpec())

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			f.execute("r", commandInit, argument)
		}()
		go func() {
			defer wg.Done()
			f.store.shutdown()
		}()
		wg.Wait()
	}
}
