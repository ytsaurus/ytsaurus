package flow

import (
	"context"
	"os"
	"os/signal"
	"reflect"
	"syscall"
	"time"

	"go.ytsaurus.tech/yt/go/flow/runner"
	"go.ytsaurus.tech/yt/go/schema"
)

// Pipeline is the entry point of a Go Flow pipeline binary.
type Pipeline struct {
	computations []*Computation
	streams      []Stream
	resources    []resourceRegistration
}

type resourceRegistration struct {
	className string
	factory   func() Resource
}

// NewPipeline returns a pipeline with no computations.
func NewPipeline() *Pipeline {
	return &Pipeline{}
}

// Add registers computations to serve. Duplicate ids are reported when the server is built.
func (p *Pipeline) Add(computations ...*Computation) {
	p.computations = append(p.computations, computations...)
}

// AddResource declares a companion-hosted resource class this pipeline can
// build. The factory must return a fresh instance on every call: an earlier
// instance may still be in use and will be unloaded independently.
// Duplicate class names are reported when the server is built.
func (p *Pipeline) AddResource(className string, factory func() Resource) {
	p.resources = append(p.resources, resourceRegistration{className: className, factory: factory})
}

// AddResource declares a companion-hosted resource class named by its derived
// class name — the package path joined with the type name — with instances
// built as new(T). Use Pipeline.AddResource to pick the name and the factory
// explicitly.
func AddResource[T any, PT interface {
	*T
	Resource
}](p *Pipeline) {
	t := reflect.TypeFor[T]()
	p.AddResource(t.PkgPath()+"."+t.Name(), func() Resource { return PT(new(T)) })
}

// AddStreams registers schemas that the runner adds to the pipeline spec.
func (p *Pipeline) AddStreams(streams ...Stream) {
	p.streams = append(p.streams, streams...)
}

// Computations returns the registered computations in registration order.
func (p *Pipeline) Computations() []*Computation {
	return p.computations
}

// Server builds the configured companion server.
func (p *Pipeline) Server(opts ...ServerOption) (*Server, error) {
	config, err := LoadConfig()
	if err != nil {
		return nil, err
	}

	server := NewServer(config, opts...)
	if err := server.Register(p.computations...); err != nil {
		return nil, err
	}
	for _, registration := range p.resources {
		if err := server.RegisterResource(registration.className, registration.factory); err != nil {
			return nil, err
		}
	}
	return server, nil
}

// Run launches the pipeline or serves it as a companion, based on the environment.
func (p *Pipeline) Run(opts ...ServerOption) error {
	_, modeSet := os.LookupEnv(ModeEnvVar)
	_, configSet := os.LookupEnv(ConfigEnvVar)

	if !modeSet && !configSet {
		args, err := runner.ParseArgs(os.Args)
		if err != nil {
			return err
		}
		streamSchemas := make(map[string]schema.Schema, len(p.streams))
		for _, stream := range p.streams {
			streamSchemas[stream.ID] = stream.Schema.Table()
		}
		return runner.Launch(args, streamSchemas)
	}

	server, err := p.Server(opts...)
	if err != nil {
		return err
	}
	if len(p.resources) == 0 && server.config.WorkerPID == 0 {
		return server.Start()
	}

	// Only the companion entry point owns signal handling. Embedded servers
	// are stopped explicitly by their callers.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return server.runUntilShutdown(ctx, 20*time.Second)
}
