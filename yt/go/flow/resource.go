package flow

import (
	"context"
	"reflect"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/yson"
)

// companionResourceClassKey is the key inside the resource spec's parameters
// naming the companion-side class; mirrors TCompanionResourceParameters on the
// worker side.
const companionResourceClassKey = "companion_resource_class"

// ErrResourceNotAvailable reports a companion resource the request does not carry.
var ErrResourceNotAvailable = xerrors.NewSentinel("companion resource is not available")

// ResourceRevision is a target prepared by the worker for a resource.
type ResourceRevision struct {
	RevisionID int64 `yson:"revision_id"`
	// Spec is the optional YSON value prepared by the worker, not necessarily a map.
	Spec yson.RawValue `yson:"spec"`
}

// ResourceContext is everything a resource sees at load and reconfigure time.
type ResourceContext struct {
	// ResourceID is the id of the resource in the pipeline spec.
	ResourceID string

	// Parameters are the resource spec parameters, including the
	// companion_resource_class key naming the companion-side class.
	Parameters Parameters

	// DynamicParameters are the parameters of the resource's dynamic spec.
	DynamicParameters Parameters

	// Dependencies are the required companion resources by alias
	// (the resource id when no alias is set).
	Dependencies map[string]Resource

	// IncarnationID identifies the worker-side instance. Recovery can create
	// a new companion object with the same ID and generation.
	IncarnationID guid.GUID
	// IncarnationGeneration orders incarnations of this resource in the worker's resource manager.
	IncarnationGeneration uint64

	// TargetRevision is nil when the worker supplied no target. Resources
	// that use revisions must apply the target before Load or Reconfigure
	// returns successfully.
	TargetRevision *ResourceRevision

	// Lifetime outlives the request and successful in-place updates. The SDK
	// cancels it on retirement or failure of this instance or a dependency,
	// and during graceful server shutdown. If the worker kills the process,
	// neither cancellation nor Unload is guaranteed.
	Lifetime context.Context
}

// Resource is a companion-hosted resource. The worker drives the lifecycle,
// and the instance is shared by every job that requires it, so it must
// tolerate concurrent use.
//
// Load builds the instance from the spec parameters and the dependencies.
type Resource interface {
	Load(ctx context.Context, rctx *ResourceContext) error
}

// Reconfigurable applies the dynamic spec and target revision to the live instance; a
// resource that does not implement it is left as is. A failed Reconfigure
// quarantines the instance, and the worker's retry rebuilds it cleanly.
type Reconfigurable interface {
	Reconfigure(ctx context.Context, rctx *ResourceContext) error
}

// Unloadable releases whatever the instance holds outside the process.
//
// Unload runs after the last reference is released, including after a failed
// Load. If cancellation overtakes the factory, Unload can run without any
// call to Load. Cleanup must tolerate missing context and partial initialization.
// A panic it raises is recovered and logged.
type Unloadable interface {
	Unload()
}

// CompanionResourceReference is the exact resource instance required by a job
// or another companion resource.
type CompanionResourceReference struct {
	ResourceID              string
	IncarnationID           guid.GUID
	ConfigurationGeneration uint64

	// Alias is set only for resources directly exposed to the job or resource.
	Alias    string
	HasAlias bool
}

// aliasOrID returns the alias the reference is exposed under, defaulting to
// the resource id.
func (r CompanionResourceReference) aliasOrID() string {
	if r.HasAlias {
		return r.Alias
	}
	return r.ResourceID
}

// UseResource returns the companion-hosted resource bound to the alias from
// the computation's required_resource_ids entry, typed.
//
// Call it on every batch: the instance is served per batch, and one cached
// across batches keeps being used after the worker retired it and its unload
// hook ran.
func UseResource[T Resource](rt Runtime, alias string) (resource T, err error) {
	var zero T
	raw, err := rt.GetResource(alias)
	if err != nil {
		return zero, err
	}
	resource, ok := raw.(T)
	if !ok {
		return zero, xerrors.Errorf("flow: companion resource %q is %T, want %v", alias, raw, reflect.TypeFor[T]())
	}
	return resource, nil
}
