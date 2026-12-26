package flow

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/flow/runner"
)

func noopRow(context.Context, Runtime, ExtendedMessage, OutputCollector) error { return nil }

func TestPipelineKeepsRegistrationOrder(t *testing.T) {
	p := NewPipeline()
	require.Empty(t, p.Computations())

	mapper := NewRowComputation("mapper", RowFunc(noopRow))
	reader := NewRowSourceComputation("reader", RowFunc(noopRow))
	p.Add(mapper)
	p.Add(reader)

	require.Equal(t, []*Computation{mapper, reader}, p.Computations())
}

// A field keeps the type non-zero-sized, so distinct instances get distinct addresses.
type derivedNameResource struct {
	value string //nolint:unused
}

func (*derivedNameResource) Load(context.Context, *ResourceContext) error { return nil }

func TestAddResourceDerivesTheQualifiedClassName(t *testing.T) {
	p := NewPipeline()
	AddResource[derivedNameResource](p)

	require.Len(t, p.resources, 1)
	require.Equal(t, reflect.TypeFor[Pipeline]().PkgPath()+".derivedNameResource", p.resources[0].className)
}

func TestAddResourceFactoryBuildsAFreshInstancePerCall(t *testing.T) {
	p := NewPipeline()
	AddResource[derivedNameResource](p)

	first := p.resources[0].factory()
	second := p.resources[0].factory()
	require.IsType(t, &derivedNameResource{}, first)
	require.NotSame(t, first, second)
}

func TestPipelineAddAcceptsSeveralAtOnce(t *testing.T) {
	p := NewPipeline()
	first := NewRowComputation("first", RowFunc(noopRow))
	second := NewBatchComputation("second", BatchFunc(func(context.Context, Runtime, []ExtendedMessage, OutputCollector) error {
		return nil
	}))

	p.Add(first, second)

	require.Equal(t, []*Computation{first, second}, p.Computations())
}

func TestPipelineCarriesComputationTypes(t *testing.T) {
	p := NewPipeline()
	p.Add(
		NewRowComputation("mapper", RowFunc(noopRow)),
		NewRowSourceComputation("reader", RowFunc(noopRow)),
	)

	computations := p.Computations()
	require.Equal(t, computationTypeTransform, computations[0].typ)
	require.Equal(t, computationTypeSource, computations[1].typ)
}

func TestPipelineServerRegistersComputations(t *testing.T) {
	t.Setenv(ModeEnvVar, WorkerMode)
	t.Setenv(ConfigEnvVar, fullConfigYSON)

	p := NewPipeline()
	p.Add(NewRowComputation("mapper", RowFunc(noopRow)))

	server, err := p.Server()
	require.NoError(t, err)
	require.Equal(t, 4242, server.Config().Port)
}

func TestPipelineServerRejectsDuplicateIDs(t *testing.T) {
	t.Setenv(ModeEnvVar, WorkerMode)
	t.Setenv(ConfigEnvVar, fullConfigYSON)

	p := NewPipeline()
	p.Add(
		NewRowComputation("mapper", RowFunc(noopRow)),
		NewRowComputation("mapper", RowFunc(noopRow)),
	)

	_, err := p.Server()
	require.Error(t, err)
}

func TestPipelineServerPropagatesConfigError(t *testing.T) {
	unsetEnv(t, ModeEnvVar)
	unsetEnv(t, ConfigEnvVar)
	t.Setenv(ModeEnvVar, "Controller")
	t.Setenv(ConfigEnvVar, fullConfigYSON)

	p := NewPipeline()
	p.Add(NewRowComputation("mapper", RowFunc(noopRow)))

	_, err := p.Server()
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestRunWithoutCompanionEnvironmentLaunches(t *testing.T) {
	unsetEnv(t, ModeEnvVar)
	unsetEnv(t, ConfigEnvVar)

	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"my_pipeline"}

	err := NewPipeline().Run()
	require.ErrorIs(t, err, runner.ErrMissingConfig)
}

func TestRunRefusesAHalfConfiguredCompanion(t *testing.T) {
	unsetEnv(t, ModeEnvVar)
	unsetEnv(t, ConfigEnvVar)
	t.Setenv(ModeEnvVar, WorkerMode)

	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"my_pipeline"}

	err := NewPipeline().Run()
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.NotErrorIs(t, err, runner.ErrMissingConfig)
}

func TestRunRejectsWrongUnixSocketParent(t *testing.T) {
	t.Setenv(ModeEnvVar, WorkerMode)
	t.Setenv(ConfigEnvVar, fmt.Sprintf(`{transport=yt_rpc;unix_domain_socket_path=%q;worker_pid=%d}`,
		filepath.Join(t.TempDir(), "missing", "rpc.sock"), os.Getpid()))
	err := NewPipeline().Run()
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "use exec")
}

func TestRunExitsWhenUnixSocketParentDies(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("The C++ Bus does not support Unix sockets on this platform")
	}
	const role = "FLOW_TEST_PARENT_LOSS_ROLE"
	if os.Getenv(role) == "companion" {
		require.NoError(t, NewPipeline().Run(withoutCPUAccounting(), withoutMemoryAccounting()))
		fmt.Println("companion stopped")
		return
	}

	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(binary, "-test.run=^"+t.Name()+"$", "-test.timeout=15s")
	if os.Getenv(role) == "worker" {
		dir, err := os.Getwd()
		require.NoError(t, err)
		path := filepath.Join(dir, "rpc.sock")
		config := fmt.Sprintf(`{transport=yt_rpc;unix_domain_socket_path=%q;worker_pid=%d}`, path, os.Getpid())
		cmd.Env = append(os.Environ(), role+"=companion", ModeEnvVar+"="+WorkerMode, ConfigEnvVar+"="+config)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		require.NoError(t, cmd.Start())
		// Exit only after the companion has checked our PID and bound the socket.
		require.Eventually(t, func() bool {
			info, err := os.Stat(path)
			return err == nil && info.Mode()&os.ModeSocket != 0
		}, 5*time.Second, 10*time.Millisecond)
		return
	}

	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), role+"=worker")
	// The companion inherits the output pipe, keeping it open after the worker exits.
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "companion stopped")
	require.NoFileExists(t, filepath.Join(cmd.Dir, "rpc.sock"))
}
