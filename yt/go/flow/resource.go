package flow

import (
	"context"
	"reflect"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/guid"
)

// companionResourceClassKey is the key inside the resource spec's parameters
// naming the companion-side class; mirrors TCompanionResourceParameters on the
// worker side.
const companionResourceClassKey = "companion_resource_class"

// ErrResourceNotAvailable reports a companion resource the request does not carry.
var ErrResourceNotAvailable = xerrors.NewSentinel("companion resource is not available")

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
}

// Resource is a companion-hosted resource. The worker drives the lifecycle,
// and the instance is shared by every job that requires it, so it must
// tolerate concurrent use.
//
// Load builds the instance from the spec parameters and the dependencies.
type Resource interface {
	Load(ctx context.Context, rctx *ResourceContext) error
}

// Reconfigurable applies an updated dynamic spec to the live instance; a
// resource that does not implement it is left as is. A failed Reconfigure
// quarantines the instance, and the worker's retry rebuilds it cleanly.
type Reconfigurable interface {
	Reconfigure(ctx context.Context, rctx *ResourceContext) error
}

// Unloadable releases whatever the instance holds outside the process.
//
// Unload runs once nothing holds the instance any more, and on an instance
// whose Load failed partway, so it must tolerate partial initialization. A
// panic it raises is recovered and logged.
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
func UseResource[T Resource](rt Runtime, alias string) (T, error) {
	var zero T
	resource, err := rt.GetResource(alias)
	if err != nil {
		return zero, err
	}
	typed, ok := resource.(T)
	if !ok {
		return zero, xerrors.Errorf("flow: companion resource %q is %T, want %v", alias, resource, reflect.TypeFor[T]())
	}
	return typed, nil
}
