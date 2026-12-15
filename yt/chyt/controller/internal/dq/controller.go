package dq

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/chyt/controller/internal/discovery"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

const (
	envActorPort     = "ACTOR_PORT"
	envActorNodeID   = "ACTOR_NODE_ID"
	envOperationSize = "OPERATION_SIZE"
)

type Controller struct {
	ytc     yt.Client
	dc      yt.DiscoveryClient
	l       log.Logger
	root    ypath.Path
	cluster string
	config  Config

	// API requests may update and read controller state concurrently.
	stateMu     sync.RWMutex
	credentials *resolvedCredentials
	snapshot    controllerSnapshot
}

func (c *Controller) UpdateState() (bool, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	credentials, err := c.config.loadCredentials(c.cluster)
	if err != nil {
		return false, err
	}
	previous := c.snapshot
	if err := c.updateSnapshot(credentials); err != nil {
		return false, err
	}
	return previous != c.snapshot, nil
}

func (c *Controller) GetControllerSnapshot() (yson.RawValue, error) {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	// An empty byte slice is omitted from persistent state, causing Strawberry
	// to add it and flush the state on every pass instead of tracking operation status.
	return yson.MarshalFormat(c.snapshot, yson.FormatBinary)
}

func (c *Controller) IsControllerSnapshotOutdated(snapshot yson.RawValue, _ *strawberry.Oplet) (bool, error) {
	if len(snapshot) == 0 {
		return true, nil
	}
	var previous controllerSnapshot
	if err := yson.Unmarshal(snapshot, &previous); err != nil {
		return false, fmt.Errorf("failed to parse stored DQ controller snapshot: %w", err)
	}
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return previous != c.snapshot, nil
}

func (c *Controller) proxyAddress(speclet Speclet) (string, error) {
	if speclet.YTProxy != nil {
		return *speclet.YTProxy, nil
	}
	config := yt.Config{Proxy: c.cluster}
	clusterURL, err := config.GetClusterURL()
	if err != nil {
		return "", fmt.Errorf("failed to resolve DQ cluster proxy: %w", err)
	}
	return clusterURL.Address, nil
}

// Application settings are passed through as YSON, without Go protobuf types.
func (c *Controller) appendOperationConfigs(ctx context.Context, oplet *strawberry.Oplet, speclet Speclet, user string) ([]ypath.Rich, error) {
	if err := c.ensureArtifactDir(ctx, oplet.Alias()); err != nil {
		return nil, err
	}
	config, err := c.buildServiceConfig(speclet, oplet.Alias(), user)
	if err != nil {
		return nil, err
	}
	uploaded, err := c.uploadTextArtifact(ctx, oplet.Alias(), serviceConfigFile, string(config))
	if err != nil {
		return nil, err
	}
	return []ypath.Rich{uploaded}, nil
}

func (c *Controller) buildServiceConfig(speclet Speclet, alias string, user string) ([]byte, error) {
	proxy, err := c.proxyAddress(speclet)
	if err != nil {
		return nil, err
	}
	// Copy the application section before filling launcher-owned defaults.
	service := make(map[string]any, len(speclet.Service)+1)
	for key, value := range speclet.Service {
		service[key] = value
	}
	service["clique_alias"] = alias
	coordinator := make(map[string]any, len(speclet.Coordinator)+4)
	for key, value := range speclet.Coordinator {
		coordinator[key] = value
	}
	backend := make(map[string]any, len(speclet.Backend)+5)
	for key, value := range speclet.Backend {
		backend[key] = value
	}
	for _, section := range []map[string]any{coordinator, backend} {
		for key, fallback := range map[string]string{
			"cluster_name": c.cluster, "proxy_address": proxy,
		} {
			if _, ok := section[key]; !ok {
				section[key] = fallback
			}
		}
		// Keep the controller's user and vault token paired.
		section["user"] = user
		if speclet.YTProxy != nil {
			section["proxy_address"] = proxy
		}
		// Keep coordination inside the opaque directory prepared by the controller.
		section["prefix"] = c.coordinatorDir(alias).String()
	}
	if _, ok := backend["upload_prefix"]; !ok {
		backend["upload_prefix"] = speclet.YTPrefixOrDefault(c.config.DefaultYTPrefixOrDefault().String())
	}
	config := make(map[string]any, len(speclet.RawConfig)+2)
	for key, value := range speclet.RawConfig {
		config[key] = value
	}
	config["service"] = service
	config["coordinator"] = coordinator
	config["backend"] = backend
	return yson.MarshalFormat(config, yson.FormatText)
}

func buildBinaryFilePath(cypressPath string) ypath.Rich {
	return ypath.Rich{
		Path:     ypath.Path(cypressPath),
		FileName: "dq_service_process",
	}
}

func (c *Controller) buildTaskSpec(speclet Speclet, strawberrySpeclet strawberry.Speclet, alias string, nodeID int, binaryPath string, configPaths []ypath.Rich) map[string]any {
	interconnectPort := speclet.InterconnectPortOrDefault()
	if !speclet.SameActorPortsOrDefault() {
		interconnectPort += nodeID - speclet.MinNodeIDOrDefault()
	}

	environment := map[string]string{
		envActorPort:     fmt.Sprintf("%d", interconnectPort),
		envActorNodeID:   fmt.Sprintf("%d", nodeID),
		envOperationSize: fmt.Sprintf("%d", speclet.InstanceCountOrDefault()),
	}
	for key, value := range speclet.ExtraEnv {
		environment[key] = value
	}

	filePaths := make([]ypath.Rich, 0, 1+len(configPaths))
	filePaths = append(filePaths, buildBinaryFilePath(binaryPath))
	filePaths = append(filePaths, configPaths...)
	for _, layer := range speclet.PortoLayers {
		filePaths = append(filePaths, ypath.Rich{Path: ypath.Path(layer), FileName: path.Base(layer)})
	}

	task := map[string]any{
		"command":      "./dq_service_process",
		"job_count":    1,
		"file_paths":   filePaths,
		"cpu_limit":    speclet.CPULimitOrDefault(),
		"memory_limit": speclet.MemoryLimitOrDefault(),
		"environment":  environment,
		"port_count":   1,
	}

	if len(speclet.OperationLayers) > 0 {
		task["layer_paths"] = speclet.OperationLayers
	}
	if speclet.ContainerCPULimit != nil {
		task["set_container_cpu_limit"] = *speclet.ContainerCPULimit
	}
	if speclet.UseTmpfs != nil && *speclet.UseTmpfs {
		task["tmpfs_path"] = speclet.FileCacheDirOrDefault()
		if speclet.TmpfsSize != nil {
			task["tmpfs_size"] = *speclet.TmpfsSize
		}
	}

	extraSpec := map[string]any{}

	if enabled, _ := speclet.needsRPCProxy(); enabled {
		extraSpec["enable_rpc_proxy_in_job_proxy"] = true
	}
	if speclet.RPCProxyWorkerThreadPoolSize != nil {
		extraSpec["rpc_proxy_worker_thread_pool_size"] = *speclet.RPCProxyWorkerThreadPoolSize
	}
	if speclet.EnablePorto != nil {
		extraSpec["enable_porto"] = *speclet.EnablePorto
	}
	if strawberrySpeclet.DiskRequest != nil {
		extraSpec["disk_request"] = strawberrySpeclet.DiskRequest
	}
	if len(extraSpec) > 0 {
		for k, v := range extraSpec {
			task[k] = v
		}
	}

	return task
}

func (c *Controller) Prepare(ctx context.Context, oplet *strawberry.Oplet) (*strawberry.PrepareResult, error) {
	result := &strawberry.PrepareResult{}
	alias := oplet.Alias()
	speclet := oplet.ControllerSpeclet().(Speclet)
	strawberrySpeclet := oplet.StrawberrySpeclet()
	credentials, err := c.resolveCredentials()
	if err != nil {
		return nil, err
	}

	if err := c.prepareCoordinatorDir(ctx, alias); err != nil {
		return nil, err
	}

	binaryPath := speclet.BinaryCypressPathOrDefault(c.config.DefaultBinaryCypressPathOrDefault().String())

	configPaths, err := c.appendOperationConfigs(ctx, oplet, speclet, credentials.User)
	if err != nil {
		return nil, err
	}

	instanceCount := speclet.InstanceCountOrDefault()
	minNodeID := speclet.MinNodeIDOrDefault()

	tasks := make(map[string]any, instanceCount)
	for i := 0; i < instanceCount; i++ {
		nodeID := minNodeID + i
		taskName := fmt.Sprintf("yql_worker_%d", nodeID)
		tasks[taskName] = c.buildTaskSpec(speclet, strawberrySpeclet, alias, nodeID, binaryPath, configPaths)
	}

	result.Spec = map[string]any{
		"tasks":                      tasks,
		"try_avoid_duplicating_jobs": true,
		"max_failed_job_count":       5,
		"title":                      "DQ clique *" + alias,
	}

	if speclet.SchedulingTagFilter != nil {
		result.Spec["scheduling_tag_filter"] = *speclet.SchedulingTagFilter
	}
	if speclet.EnableRuntimeDataOrDefault(c.config.EnableRuntimeDataOrDefault()) {
		runtimePaths, prepareErr := c.prepareRuntime(
			ctx,
			speclet.RuntimeDataSpecOrDefault(c.config.DefaultRuntimeDataPathOrDefault(c.root).String()),
			alias,
			oplet.NextIncarnationIndex(),
		)
		if prepareErr != nil {
			return nil, prepareErr
		}
		result.Spec["stderr_table_path"] = runtimePaths.StderrTable
		result.Spec["core_table_path"] = runtimePaths.CoreTable
	}

	result.Description = map[string]any{
		"dq_clique_alias": alias,
		"instance_count":  instanceCount,
		"binary_path":     binaryPath,
	}
	result.Annotations = map[string]any{
		"is_clique": true,
		"expose":    true,
	}

	result.RunAsUser = false
	// TODO: Authorize use of controller credentials separately and restrict
	// connection endpoints through controller config.
	oplet.SetSecret(ytTokenVaultKey, credentials.Token)
	return result, nil
}

func (c *Controller) Family() string {
	return "dq"
}

func (c *Controller) Root() ypath.Path {
	return c.root
}

func (c *Controller) ParseSpeclet(specletYson yson.RawValue) (any, error) {
	speclet, err := c.parseSpecletWithDefaults(specletYson)
	if err != nil {
		return nil, yterrors.Err("failed to parse dq speclet", err)
	}
	return speclet, nil
}

func (c *Controller) checkHealth(ctx context.Context, oplet *strawberry.Oplet) (strawberry.OpletHealth, string) {
	if !oplet.Active() || !c.config.EnableDiscoveryHealthCheckOrDefault() {
		return strawberry.OpletHealthGood, ""
	}
	if c.dc == nil {
		return strawberry.OpletHealthUnknown, "discovery client is not initialized"
	}

	members, err := listDiscoveryMembers(ctx, c.dc, oplet.Alias())
	if err != nil {
		return strawberry.OpletHealthUnknown, fmt.Sprintf("failed to discover instances: %s", err)
	}
	if len(members) == 0 {
		return strawberry.OpletHealthPending, "There are no active instances yet."
	}

	speclet := oplet.ControllerSpeclet().(Speclet)
	expected := speclet.InstanceCountOrDefault()
	if len(members) < expected {
		return strawberry.OpletHealthPending, fmt.Sprintf(
			"discovered %d instances, expected %d",
			len(members),
			expected,
		)
	}

	return strawberry.OpletHealthGood, ""
}

func (c *Controller) CheckState(ctx context.Context, oplet *strawberry.Oplet) (state strawberry.ControllerOpletState, err error) {
	state.Health, state.Reason = c.checkHealth(ctx, oplet)
	return
}

func (c *Controller) ListDiscoveryInstances(ctx context.Context, alias string) ([]map[string]any, error) {
	members, err := listDiscoveryMembers(ctx, c.dc, alias)
	if err != nil {
		return nil, err
	}

	result := make([]map[string]any, 0, len(members))
	for _, member := range members {
		entry := map[string]any{
			"id":       member.ID,
			"priority": member.Priority,
			"revision": member.Revision,
		}
		for _, attr := range member.Attributes {
			var decoded any
			if err := yson.Unmarshal(attr.Value, &decoded); err == nil {
				entry[attr.Key] = decoded
			} else {
				entry[attr.Key] = string(attr.Value)
			}
		}
		result = append(result, entry)
	}
	return result, nil
}

func (c *Controller) DescribeOptions(parsedSpeclet any) []strawberry.OptionGroupDescriptor {
	speclet := parsedSpeclet.(Speclet)
	defaults, _ := c.parseSpecletWithDefaults(nil) // Validated when loading the controller config.
	current := speclet.RawConfig
	// Application defaults mirror dq_service_process and its protobuf config.
	applicationDefault := func(section map[string]any, name string, fallback any) any {
		if value, ok := section[name]; ok && value != nil {
			return value
		}
		return fallback
	}

	groups := []strawberry.OptionGroupDescriptor{
		{
			Title: "Resources",
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Instance count",
					Name:         "instance_count",
					Type:         strawberry.TypeInt64,
					DefaultValue: defaults.InstanceCountOrDefault(),
					MinValue:     1,
					MaxValue:     100,
					Description:  "Number of dq_service_process instances.",
				},
				{
					Title:        "CPU limit",
					Name:         "cpu_limit",
					Type:         strawberry.TypeInt64,
					DefaultValue: defaults.CPULimitOrDefault(),
					MinValue:     1,
					Description:  "CPU limit per instance.",
				},
				{
					Title:        "Worker capacity",
					Name:         "worker_capacity", // Keep the name recognized by the existing DQ UI adapter.
					Type:         strawberry.TypeInt64,
					DefaultValue: applicationDefault(defaults.Backend, "worker_capacity", 1),
					MinValue:     1,
					Description:  "Number of task slots per instance, independent of its CPU limit.",
				},
				{
					Title:        "Memory limit",
					Name:         "memory_limit",
					Type:         strawberry.TypeByteCount,
					DefaultValue: defaults.MemoryLimitOrDefault(),
					MinValue:     1 * gib,
					MaxValue:     300 * gib,
					Description:  "Memory limit per instance in bytes.",
				},
			},
		},
		{
			Title:  "DQ runtime",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Binary Cypress path",
					Name:         "binary_cypress_path",
					Type:         strawberry.TypePath,
					DefaultValue: defaults.BinaryCypressPathOrDefault(c.config.DefaultBinaryCypressPathOrDefault().String()),
				},
				{
					Title:        "RPC proxy worker thread pool size",
					Name:         "rpc_proxy_worker_thread_pool_size",
					Type:         strawberry.TypeInt64,
					DefaultValue: defaults.RPCProxyWorkerThreadPoolSize,
					MinValue:     1,
					Description:  "RPC proxy worker threads per job proxy. Omit to use the YT default; does not enable the RPC proxy.",
				},
				{
					Title:        "Set container CPU limit",
					Name:         "set_container_cpu_limit",
					Type:         strawberry.TypeBool,
					DefaultValue: defaults.ContainerCPULimit,
					Description:  "Apply the job CPU limit to its container. Omit to use the YT default.",
				},
				{
					Title:        "Use tmpfs",
					Name:         "use_tmpfs",
					Type:         strawberry.TypeBool,
					DefaultValue: defaults.UseTmpfs != nil && *defaults.UseTmpfs,
					Description:  "Store the file cache in tmpfs, using the instance's memory.",
				},
				{
					Title:        "Tmpfs size",
					Name:         "tmpfs_size",
					Type:         strawberry.TypeByteCount,
					DefaultValue: defaults.TmpfsSize,
					MinValue:     0,
					Description:  "Tmpfs size per instance in bytes. Applies when use_tmpfs is enabled.",
				},
				{
					Title:        "File cache size",
					Name:         "backend/cache_size",
					Type:         strawberry.TypeByteCount,
					DefaultValue: applicationDefault(defaults.Backend, "cache_size", int64(16_000_000_000)),
					MinValue:     0,
					Description:  "File cache limit per instance in bytes. Account for tmpfs size when using a memory-backed cache.",
				},
			},
		},
		{
			Title:  "Service",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Log level",
					Name:         "service/log_level",
					Type:         strawberry.TypeString,
					DefaultValue: applicationDefault(defaults.Service, "log_level", "INFO"),
					Choices:      []any{"ERROR", "WARN", "INFO", "DEBUG", "TRACE"},
					Description:  "Logging verbosity of dq_service_process.",
				},
				{
					Title:        "Service config",
					Name:         "service",
					Type:         strawberry.TypeYson,
					DefaultValue: defaults.Service,
					Description:  "Service settings. Missing fields inherit controller defaults.",
				},
			},
		},
		{
			Title:  "Coordinator",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Coordinator config",
					Name:         "coordinator",
					Type:         strawberry.TypeYson,
					DefaultValue: defaults.Coordinator,
					Description:  "Coordinator settings. The controller supplies credentials and the coordination prefix.",
				},
			},
		},
		{
			Title:  "Backend",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Use local job proxy for table reads",
					Name:         "backend/use_local_job_proxy_for_table_reads",
					Type:         strawberry.TypeBool,
					DefaultValue: applicationDefault(defaults.Backend, "use_local_job_proxy_for_table_reads", false),
					Description:  "Read tables through the local job proxy. Enables the RPC proxy in job proxy.",
				},
				{
					Title:        "Use local job proxy for table writes",
					Name:         "backend/use_local_job_proxy_for_table_writes",
					Type:         strawberry.TypeBool,
					DefaultValue: applicationDefault(defaults.Backend, "use_local_job_proxy_for_table_writes", false),
					Description:  "Write tables through the local job proxy. Enables the RPC proxy in job proxy.",
				},
				{
					Title:        "Use local job proxy for resource downloads",
					Name:         "backend/use_local_job_proxy_for_resource_downloads",
					Type:         strawberry.TypeBool,
					DefaultValue: applicationDefault(defaults.Backend, "use_local_job_proxy_for_resource_downloads", false),
					Description:  "Download task resources through the local job proxy. Enables the RPC proxy in job proxy.",
				},
				{
					Title:        "Backend config",
					Name:         "backend",
					Type:         strawberry.TypeYson,
					DefaultValue: defaults.Backend,
					Description:  "YT backend settings. Missing fields inherit controller defaults; credentials are supplied by the controller.",
				},
			},
		},
		{
			Title:  "Scheduler",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Keep reserve for literal requests",
					Name:         "scheduler/keep_reserve_for_literal_requests",
					Type:         strawberry.TypeBool,
					DefaultValue: applicationDefault(defaults.Scheduler, "keep_reserve_for_literal_requests", true),
					Description:  "Reserve free slots for small requests when scheduling larger requests.",
				},
				{
					Title:        "Max queued operations",
					Name:         "scheduler/max_operations",
					Type:         strawberry.TypeInt64,
					DefaultValue: applicationDefault(defaults.Scheduler, "max_operations", 1000),
					MinValue:     0,
					Description:  "Maximum number of queued requests for more than one worker. Does not limit running queries.",
				},
				{
					Title:        "Max queued operations per user",
					Name:         "scheduler/max_operations_per_user",
					Type:         strawberry.TypeInt64,
					DefaultValue: applicationDefault(defaults.Scheduler, "max_operations_per_user", 100),
					MinValue:     0,
					Description:  "Maximum number of queued requests for more than one worker per user. Does not limit running queries.",
				},
				{
					Title:        "Enable per-user metrics",
					Name:         "scheduler/enable_per_user_metrics",
					Type:         strawberry.TypeBool,
					DefaultValue: applicationDefault(defaults.Scheduler, "enable_per_user_metrics", false),
					Description:  "Export scheduler metrics for individual users.",
				},
				{
					Title:        "Scheduler config",
					Name:         "scheduler",
					Type:         strawberry.TypeYson,
					DefaultValue: defaults.Scheduler,
					Description:  "Scheduler settings. Missing fields inherit controller defaults.",
				},
			},
		},
	}
	for i := range groups {
		for j := range groups[i].Options {
			option := &groups[i].Options[j]
			optionPath := option.Name
			if optionPath == "worker_capacity" {
				optionPath = "backend/worker_capacity"
			}
			section, name, nested := strings.Cut(optionPath, "/")
			if nested {
				values, _ := current[section].(map[string]any)
				option.CurrentValue = values[name]
			} else {
				option.CurrentValue = current[optionPath]
			}
		}
	}
	return groups
}

func (c *Controller) GetOpBriefAttributes(parsedSpeclet any, opletInfo yson.RawValue) map[string]any {
	speclet := parsedSpeclet.(Speclet)
	return map[string]any{
		"instance_count": speclet.InstanceCountOrDefault(),
		"cpu_limit":      speclet.CPULimitOrDefault(),
		"memory_limit":   speclet.MemoryLimitOrDefault(),
	}
}

func (c *Controller) GetScalerTarget(ctx context.Context, opletInfo strawberry.OpletInfoForScaler) (*strawberry.ScalerTarget, error) {
	return nil, nil
}

func parseConfig(rawConfig yson.RawValue) Config {
	var controllerConfig Config
	if rawConfig != nil {
		if err := yson.Unmarshal(rawConfig, &controllerConfig); err != nil {
			panic(err)
		}
	}
	if err := controllerConfig.validateCredentials(); err != nil {
		panic(err)
	}
	if err := controllerConfig.validatePathPrefixes(); err != nil {
		panic(err)
	}
	if controllerConfig.DefaultSpeclet != nil {
		rawDefaults, err := yson.Marshal(controllerConfig.DefaultSpeclet)
		if err != nil {
			panic(err)
		}
		if _, err := parseSpeclet(rawDefaults); err != nil {
			panic(err)
		}
	}
	return controllerConfig
}

func NewController(l log.Logger, ytc yt.Client, root ypath.Path, cluster string, rawConfig yson.RawValue) strawberry.Controller {
	config := parseConfig(rawConfig)

	dc, err := discovery.CreateClient(context.Background(), ytc)
	if err != nil {
		l.Warn("failed to create discovery client", log.Error(err))
	}

	return &Controller{
		l:       l,
		ytc:     ytc,
		dc:      dc,
		root:    root,
		cluster: cluster,
		config:  config,
	}
}
