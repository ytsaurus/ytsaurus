package chyt

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/chyt/controller/internal/discovery"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type LogRotationModeType string

const (
	LogRotationModeDisabled LogRotationModeType = "disabled"
	LogRotationModeBuiltin  LogRotationModeType = "builtin"

	DefaultLogRotationMode = LogRotationModeBuiltin
)

type ResourcesConfig struct {
	DefaultInstanceCPU    *uint64 `yson:"default_instance_cpu"`
	DefaultInstanceMemory *uint64 `yson:"default_instance_memory"`
}

type Config struct {
	// LocalBinariesDir is set if we want to execute local binaries on the clique.
	// This directory should contain trampoline and chyt binaries.
	LocalBinariesDir *string `yson:"local_binaries_dir"`
	// LocalLogsDir persists local clique logs outside job sandboxes.
	LocalLogsDir                              *string                             `yson:"local_logs_dir"`
	LogRotationMode                           *LogRotationModeType                `yson:"log_rotation_mode"`
	AddressResolver                           map[string]any                      `yson:"address_resolver"`
	BusServer                                 map[string]any                      `yson:"bus_server"`
	ServerConfig                              map[string]any                      `yson:"server_config"`
	EnableYandexSpecificLinks                 *bool                               `yson:"enable_yandex_specific_links"`
	ExportSystemLogTables                     *bool                               `yson:"export_system_log_tables"`
	EnableGeodata                             *bool                               `yson:"enable_geodata"`
	EnableRuntimeData                         *bool                               `yson:"enable_runtime_data"`
	ResourcesConfig                           *ResourcesConfig                    `yson:"resources_config"`
	SecureVaultFiles                          map[string]string                   `yson:"secure_vault_files"`
	DefaultSpeclet                            *Speclet                            `yson:"default_speclet"`
	SpecletConfigExclusionTree                map[string]any                      `yson:"speclet_config_exclusion_tree"`
	DefaultOpletHealth                        *strawberry.OpletHealth             `yson:"default_oplet_health"`
	EnableDiscoveryHealthCheck                *bool                               `yson:"enable_discovery_health_check"`
	DefaultCHYTVersion                        *string                             `yson:"default_chyt_version"`
	DefaultRestartOnVersionDrift              bool                                `yson:"default_restart_on_version_drift"`
	DefaultClusterConnectionDynamicConfigMode *ClusterConnectionDynamicConfigMode `yson:"default_cluster_connection_dynamic_config_mode"`
}

type controllerSnapshot struct {
	ClusterConnectionHash string `yson:"cluster_connection_hash,omitempty"`
	SecureVaultFilesHash  string `yson:"secure_vault_files_hash,omitempty"`
}

const (
	DefaultCHYTVersion                                       = "ytserver-clickhouse"
	DefaultEnableYandexSpecificLinks                         = false
	DefaultExportSystemLogTables                             = false
	DefaultEnableGeodata                                     = false
	DefaultEnableRuntimeData                                 = false
	DefaultEnableDiscoveryHealthCheck                        = false
	DefaultDefaultOpletHealth         strawberry.OpletHealth = strawberry.OpletHealthUnknown
)

func (c *Config) LogRotationModeOrDefault() LogRotationModeType {
	if c.LogRotationMode != nil {
		return *c.LogRotationMode
	}
	return DefaultLogRotationMode
}

func (c *Config) CHYTVersionOrDefault() string {
	if c.DefaultCHYTVersion != nil {
		return *c.DefaultCHYTVersion
	}
	return DefaultCHYTVersion
}

func (c *Config) DefaultClusterConnectionDynamicConfigModeOrDefault() ClusterConnectionDynamicConfigMode {
	if c.DefaultClusterConnectionDynamicConfigMode != nil {
		return *c.DefaultClusterConnectionDynamicConfigMode
	}
	return ClusterConnectionFromStaticConfig
}

func (c *Config) EnableYandexSpecificLinksOrDefault() bool {
	if c.EnableYandexSpecificLinks != nil {
		return *c.EnableYandexSpecificLinks
	}
	return DefaultEnableYandexSpecificLinks
}

func (c *Config) ExportSystemLogTablesOrDefault() bool {
	if c.ExportSystemLogTables != nil {
		return *c.ExportSystemLogTables
	}
	return DefaultExportSystemLogTables
}

func (c *Config) EnableGeodataOrDefault() bool {
	if c.EnableGeodata != nil {
		return *c.EnableGeodata
	}
	return DefaultEnableGeodata
}

func (c *Config) EnableRuntimeDataOrDefault() bool {
	if c.EnableRuntimeData != nil {
		return *c.EnableRuntimeData
	}
	return DefaultEnableRuntimeData
}

func (c *Config) DefaultOpletHealthOrDefault() strawberry.OpletHealth {
	if c.DefaultOpletHealth != nil {
		return *c.DefaultOpletHealth
	}
	return DefaultDefaultOpletHealth
}

func (c *Config) EnableDiscoveryHealthCheckOrDefault() bool {
	if c.EnableDiscoveryHealthCheck != nil {
		return *c.EnableDiscoveryHealthCheck
	}
	return DefaultEnableDiscoveryHealthCheck
}

func (c *Config) getDefaultInstanceCPU() uint64 {
	if c.ResourcesConfig != nil && c.ResourcesConfig.DefaultInstanceCPU != nil {
		return *c.ResourcesConfig.DefaultInstanceCPU
	}
	return defaultInstanceCPU
}

func (c *Config) getDefaultMemory() uint64 {
	if c.ResourcesConfig != nil && c.ResourcesConfig.DefaultInstanceMemory != nil {
		return *c.ResourcesConfig.DefaultInstanceMemory
	}
	return (&InstanceMemory{}).totalMemory()
}

type chytOpletInfo struct {
	CHYTRunningVersion                 string                             `yson:"chyt_running_version"`
	CHYTRunningVersionPath             string                             `yson:"chyt_running_version_path"`
	BinaryNodeId                       *string                            `yson:"binary_node_id"`
	BinaryRevision                     *yt.Revision                       `yson:"binary_revision"`
	ClusterConnectionDynamicConfigMode ClusterConnectionDynamicConfigMode `yson:"cluster_connection_dynamic_config_mode,omitempty"`
}

type Controller struct {
	ytc                         yt.Client
	dc                          atomic.Value // yt.DiscoveryClient
	l                           log.Logger
	cachedClusterConnection     map[string]any
	root                        ypath.Path
	cluster                     string
	tvmSecret                   string
	config                      Config
	secrets                     map[string][]byte
	snapshot                    controllerSnapshot
	lastClusterSecretCleanup    time.Time
	clusterSecretCleanupRunning atomic.Bool
}

func (c *Controller) prepareTvmSecret() {
	clusterName := strings.ReplaceAll(strings.ToUpper(c.cluster), "-", "_")
	envVar := "CHYT_TVM_SECRET_" + clusterName
	secret, ok := os.LookupEnv(envVar)
	if !ok {
		return
	}
	c.tvmSecret = strings.TrimSpace(secret)
}

func (c *Controller) getTvmID() (int64, bool) {
	rawTvmID, ok := c.cachedClusterConnection["tvm_id"]
	if !ok {
		return 0, false
	}
	tvmID, ok := rawTvmID.(int64)
	if !ok {
		c.l.Warn("tvm id must have int64 type")
		return 0, false
	}
	return tvmID, true
}

var clusterConnectionFields = []string{
	"bus_client",
	"discovery_connection",
	"master_cache",
	"primary_master",
	"secondary_masters",
	"timestamp_provider",
	"tvm_id",
	"chyt",
}

func (c *Controller) updateClusterConnection(ctx context.Context) (changed bool, err error) {
	var clusterConnection map[string]any
	err = c.ytc.GetNode(ctx, ypath.Path("//sys/@cluster_connection"), &clusterConnection, nil)
	if err != nil {
		c.l.Error("failed to update cluster connection", log.Error(err))
		return false, err
	}
	if _, ok := clusterConnection["block_cache"]; ok {
		c.l.Error("failed to update cluster connection: cluster connection contains block_cache section")
		return false, fmt.Errorf("chyt: cluster connection contains block_cache section; looks like a misconfiguration")
	}
	encoder := strawberry.NewYsonHashEncoder()
	for _, field := range clusterConnectionFields {
		if value, ok := clusterConnection[field]; ok {
			if err := encoder.Encode(field); err != nil {
				return false, err
			}
			if err := encoder.Encode(value); err != nil {
				return false, err
			}
		}
	}
	connectionHash := encoder.Sum()
	changed = c.snapshot.ClusterConnectionHash != connectionHash
	c.snapshot.ClusterConnectionHash = connectionHash
	if changed {
		c.cachedClusterConnection = clusterConnection
	}
	c.l.Info("cluster connection updated", log.Bool("changed", changed), log.String("hash", c.snapshot.ClusterConnectionHash))
	return changed, nil
}

func (c *Controller) updateSecrets() (changed bool, err error) {
	encoder := strawberry.NewYsonHashEncoder()
	for _, secret := range slices.Sorted(maps.Keys(c.config.SecureVaultFiles)) {
		var value []byte
		if value, err = os.ReadFile(c.config.SecureVaultFiles[secret]); err != nil {
			c.l.Error("failed to read secret", log.Error(err))
			return false, err
		}
		if !bytes.Equal(c.secrets[secret], value) {
			c.secrets[secret] = value
			changed = true
		}
		if err := encoder.Encode(secret); err != nil {
			return false, err
		}
		if err := encoder.Encode(value); err != nil {
			return false, err
		}
	}
	c.snapshot.SecureVaultFilesHash = encoder.Sum()
	c.l.Info("secrets updated", log.Bool("changed", changed), log.String("hash", c.snapshot.SecureVaultFilesHash))
	return changed, nil
}

func (c *Controller) buildCommand(speclet *Speclet) string {
	binariesDir := "./"
	if c.config.LocalBinariesDir != nil {
		binariesDir = *c.config.LocalBinariesDir + "/"
	}
	trampolinePath := binariesDir + "clickhouse-trampoline"
	chytPath := binariesDir + "ytserver-clickhouse"

	var args []string
	args = append(args, trampolinePath, chytPath)
	if speclet.EnableGeodataOrDefault(c.config.EnableGeodataOrDefault()) {
		args = append(args, "--prepare-geodata")
	}
	if speclet.ODBCConfig.EnableOrDefault() {
		args = append(args, "--prepare-odbc")
	}
	if speclet.JDBCConfig.EnableOrDefault() {
		jdbcTrampolinePath := binariesDir + "jdbc-trampoline"
		args = append(args, "--prepare-jdbc", "--jdbc-trampoline-bin", jdbcTrampolinePath)
	}

	if speclet.logsDir != nil {
		args = append(
			args,
			"--log-file", filepath.Join(*speclet.logsDir, "trampoline-$YT_JOB_INDEX.debug.log"),
			"--stderr-file", filepath.Join(*speclet.logsDir, "stderr.clickhouse-$YT_JOB_INDEX"),
		)
	}
	return strings.Join(args, " ")
}

func (c *Controller) prepareLocalLogs(oplet *strawberry.Oplet) (*string, error) {
	if c.config.LocalLogsDir == nil {
		return nil, nil
	}

	dir := filepath.Join(
		*c.config.LocalLogsDir,
		oplet.Alias(),
		fmt.Sprint(oplet.NextIncarnationIndex()),
	)
	if err := os.MkdirAll(dir, 0777); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0777); err != nil {
		return nil, err
	}
	return &dir, nil
}

func (c *Controller) Root() ypath.Path {
	return c.root
}

func (c *Controller) Prepare(ctx context.Context, oplet *strawberry.Oplet) (*strawberry.PrepareResult, error) {
	result := &strawberry.PrepareResult{}
	alias := oplet.Alias()

	result.Description = buildDescription(c.cluster, alias, c.config.EnableYandexSpecificLinksOrDefault())
	speclet := oplet.ControllerSpeclet().(Speclet)

	var info chytOpletInfo
	var filePaths []ypath.Rich

	// Populate resources.
	err := c.populateResources(&speclet)
	if err != nil {
		return nil, err
	}

	err = c.prepareCypressDirectories(ctx, oplet.Alias())
	if err != nil {
		return nil, err
	}

	if speclet.ODBCConfig.EnableOrDefault() {
		if speclet.ODBCConfig == nil {
			speclet.ODBCConfig = &ODBCConfig{}
		}
		odbcCfg, err := c.loadODBCDriversConfig(ctx)
		if err != nil || odbcCfg == nil {
			c.l.Warn("failed to load ODBC drivers config, no default drivers will be added", log.Error(err))
		} else {
			speclet.ODBCConfig.Drivers = append(speclet.ODBCConfig.Drivers, odbcCfg.Drivers...)
			speclet.ODBCConfig.ExtraFiles = append(speclet.ODBCConfig.ExtraFiles, odbcCfg.ExtraFiles...)
		}
	}

	// Build artifacts if there are no local binaries.
	if c.config.LocalBinariesDir == nil {
		err = c.appendOpArtifacts(ctx, &speclet, &filePaths, &result.Description, &info)
		if err != nil {
			return nil, err
		}
	} else {
		info.CHYTRunningVersion = "LocalVersion"
		info.CHYTRunningVersionPath = filepath.Join(*c.config.LocalBinariesDir, "ytserver-clickhouse")
	}
	speclet.logsDir, err = c.prepareLocalLogs(oplet)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare local logs directory: %w", err)
	}

	// Build configs.
	info.ClusterConnectionDynamicConfigMode = speclet.ClusterConnectionDynamicConfigModeOrDefault(c.config.DefaultClusterConnectionDynamicConfigModeOrDefault())
	err = c.appendConfigs(ctx, oplet, &speclet, &filePaths)
	if err != nil {
		return nil, err
	}

	// Upload odbcinst.ini and odbc.ini as Cypress file artifacts so they land in the job sandbox.
	if speclet.ODBCConfig.EnableOrDefault() {
		err = c.appendODBCConfigs(ctx, oplet, &speclet, &filePaths)
		if err != nil {
			return nil, err
		}
	}

	if speclet.JDBCConfig.EnableOrDefault() {
		err = c.appendJDBCConfig(ctx, oplet, &speclet, &filePaths)
		if err != nil {
			return nil, err
		}
	}

	// Build command.
	command := c.buildCommand(&speclet)
	portCount := 5
	if speclet.JDBCConfig.EnableOrDefault() {
		portCount++
	}

	result.Spec = map[string]any{
		"tasks": map[string]any{
			"instances": map[string]any{
				"command":                            command,
				"job_count":                          speclet.Resources.InstanceCount,
				"file_paths":                         filePaths,
				"memory_limit":                       speclet.Resources.InstanceMemory.totalMemory(),
				"cpu_limit":                          speclet.Resources.InstanceCPU,
				"port_count":                         portCount,
				"max_stderr_size":                    1024 * 1024 * 1024,
				"user_job_memory_digest_lower_bound": 1.0,
				"restart_completed_jobs":             true,
				"interruption_signal":                "SIGINT",
			},
		},
		"max_failed_job_count": 10 * 1000,
		"max_stderr_count":     150,
		"title":                "CHYT clique *" + alias,
	}
	result.Annotations = map[string]any{
		"is_clique": true,
		"expose":    true,
	}

	if c.tvmSecret != "" {
		oplet.SetSecret("TVM_SECRET", c.tvmSecret)
	}

	for secret, value := range c.secrets {
		oplet.SetSecret(secret, value)
	}

	// Persist launch credentials before starting the operation so retries and
	// adoption after a controller crash use the original operation's secret.
	secret, err := c.prepareClusterSecret(ctx, oplet)
	if err != nil {
		return nil, err
	}
	oplet.SetSecret("CHYT_CLUSTER_SECRET", secret)
	result.Annotations["chyt_cluster_secret_required"] = true

	// Prepare runtime stuff if need: stderr/core-table, etc.
	if speclet.EnableRuntimeDataOrDefault(c.config.EnableRuntimeDataOrDefault()) {
		runtimeSpec := speclet.RuntimeDataSpecOrDefault(c.root.Child(alias))
		if speclet.RuntimeDataPath != nil {
			runtimeSpec.RuntimeDataPath = speclet.RuntimeDataPath.Child(alias)
		}
		var runtimePaths runtimePaths
		runtimePaths, err = c.prepareRuntime(ctx, runtimeSpec, oplet.NextIncarnationIndex())
		if err != nil {
			return nil, err
		}
		result.Spec["stderr_table_path"] = runtimePaths.StderrTable
		result.Spec["core_table_path"] = runtimePaths.CoreTable
	}

	result.RunAsUser = false

	opletInfo, err := yson.Marshal(info)
	if err != nil {
		return nil, err
	}
	result.OpletInfo = opletInfo
	return result, nil
}

func (c *Controller) Family() string {
	return "chyt"
}

func (c *Controller) ParseSpeclet(specletYson yson.RawValue) (any, error) {
	var speclet Speclet
	err := yson.Unmarshal(specletYson, &speclet)
	if err != nil {
		return nil, yterrors.Err("failed to parse speclet", err)
	}
	mode := speclet.ClusterConnectionDynamicConfigModeOrDefault(c.config.DefaultClusterConnectionDynamicConfigModeOrDefault())
	if mode != ClusterConnectionFromStaticConfig && mode != ClusterConnectionFromDirectory {
		return nil, fmt.Errorf("unsupported cluster_connection_dynamic_config_mode %q", mode)
	}
	return speclet, nil
}

func (c *Controller) needsRestart(ctx context.Context, oplet *strawberry.Oplet) (bool, error) {
	if !oplet.Active() {
		return false, nil
	}

	speclet := oplet.ControllerSpeclet().(Speclet)
	if !speclet.RestartOnVersionDriftOrDefault(c.config.DefaultRestartOnVersionDrift) {
		return false, nil
	}

	if len(oplet.OpletInfo()) == 0 {
		return false, nil
	}

	info, err := c.getChytBinaryInfo(ctx, CHYTBinaryDirectory.Child(speclet.CHYTVersionOrDefault(c.config.CHYTVersionOrDefault())))
	if err != nil {
		return false, err
	}

	briefInfo := oplet.GetBriefInfo()
	var controllerInfo chytOpletInfo
	err = yson.Unmarshal(briefInfo.OpletInfo, &controllerInfo)
	if err != nil {
		return false, err
	}

	if controllerInfo.BinaryNodeId != nil && *controllerInfo.BinaryNodeId != info.NodeId {
		return true, nil
	}
	if controllerInfo.BinaryRevision != nil && *controllerInfo.BinaryRevision != info.ContentRevision {
		return true, nil
	}

	return false, nil
}

func (c *Controller) initDiscoveryClient(ctx context.Context) {
	if !c.config.EnableDiscoveryHealthCheckOrDefault() || c.dc.Load() != nil {
		return
	}

	dc, err := discovery.CreateClient(ctx, c.ytc)
	if err != nil {
		c.l.Warn("failed to create discovery client", log.Error(err))
		return
	}
	c.dc.Store(dc)
}

func (c *Controller) checkHealth(ctx context.Context, oplet *strawberry.Oplet) (strawberry.OpletHealth, string) {
	if !oplet.Active() || !c.config.EnableDiscoveryHealthCheckOrDefault() {
		return strawberry.OpletHealthGood, ""
	}

	// If discovery client hasn't been initialized for any reason, we consider this as the default case.
	dc, ok := c.dc.Load().(yt.DiscoveryClient)
	if !ok {
		return c.config.DefaultOpletHealthOrDefault(), ""
	}

	group := "/chyt/" + oplet.Alias()
	// NB: Strawberry doesn't limit the number of instances, but ListMember requires an explicit limit.
	members, err := dc.ListMembers(ctx, group, &yt.ListMembersOptions{Limit: ptr.Int32(math.MaxInt32)})
	if err != nil && !yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchGroup) {
		return strawberry.OpletHealthUnknown, fmt.Sprintf("failed to discover instances: %s", err)
	}

	if yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchGroup) || len(members) == 0 {
		return strawberry.OpletHealthPending, "There are no active instances yet."
	}

	return strawberry.OpletHealthGood, ""
}

const (
	versionDriftRestartReason = "Current clique version and version from speclet are differ. The restart was scheduled."
)

func (c *Controller) CheckState(ctx context.Context, oplet *strawberry.Oplet) (state strawberry.ControllerOpletState, err error) {
	operationID, operationState := oplet.OperationInfo()
	if err = c.reconcileClusterSecret(ctx, oplet.CypressNode(), operationID, operationState); err != nil {
		if yterrors.ContainsErrorCode(err, codeClusterSecretMissing) {
			state.Health = strawberry.OpletHealthGood
			if oplet.Active() {
				state.NeedsRestart = true
				state.Health = strawberry.OpletHealthPending
				state.Reason = "Operation credentials are missing; replacing the operation."
			}
			err = nil
		}
		return
	}
	state.NeedsRestart, err = c.needsRestart(ctx, oplet)
	if err != nil {
		return
	}
	if state.NeedsRestart {
		state.Health = strawberry.OpletHealthPending
		state.Reason = versionDriftRestartReason
		return
	}

	state.Health, state.Reason = c.checkHealth(ctx, oplet)
	return
}

func (c *Controller) UpdateState() (changed bool, err error) {
	c.scheduleClusterSecretCleanup()
	c.initDiscoveryClient(context.Background())
	connectionChanged, err := c.updateClusterConnection(context.Background())
	if err != nil {
		return false, err
	}
	secretsChanged, err := c.updateSecrets()
	if err != nil {
		return false, err
	}
	return connectionChanged || secretsChanged, nil
}

func (c *Controller) GetControllerSnapshot() (yson.RawValue, error) {
	// NOTE: Must use same yson format as cypress node get response to match.
	return yson.MarshalFormat(c.snapshot, yson.FormatBinary)
}

func (c *Controller) IsControllerSnapshotOutdated(snapshot yson.RawValue, oplet *strawberry.Oplet) (bool, error) {
	if len(snapshot) == 0 {
		return true, nil
	}
	var previousSnapshot controllerSnapshot
	if err := yson.Unmarshal(snapshot, &previousSnapshot); err != nil {
		return false, fmt.Errorf("failed to parse stored controller snapshot: %w", err)
	}
	currentSnapshot := c.snapshot
	if previousSnapshot == currentSnapshot {
		return false, nil
	}

	var info chytOpletInfo
	if rawInfo := oplet.OpletInfo(); len(rawInfo) != 0 {
		if err := yson.Unmarshal(rawInfo, &info); err != nil {
			return false, fmt.Errorf("failed to parse oplet info: %w", err)
		}
	}
	if info.ClusterConnectionDynamicConfigMode == ClusterConnectionFromDirectory {
		previousSnapshot.ClusterConnectionHash = ""
		currentSnapshot.ClusterConnectionHash = ""
	}
	return previousSnapshot != currentSnapshot, nil
}

func (c *Controller) DescribeOptions(parsedSpeclet any) []strawberry.OptionGroupDescriptor {
	speclet := parsedSpeclet.(Speclet)

	return []strawberry.OptionGroupDescriptor{
		{
			Title: "Resources",
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Instance count",
					Name:         "instance_count",
					Type:         strawberry.TypeInt64,
					CurrentValue: speclet.InstanceCount,
					DefaultValue: defaultInstanceCount,
					MinValue:     1,
					MaxValue:     100,
					Description:  "Clique instance count.",
				},
				{
					Title:        "Instance CPU",
					Name:         "instance_cpu",
					Type:         strawberry.TypeInt64,
					CurrentValue: speclet.InstanceCPU,
					DefaultValue: c.config.getDefaultInstanceCPU(),
					MinValue:     1,
					MaxValue:     100,
					Description:  "Number of CPU cores per instance.",
				},
				{
					Title:        "Instance total memory",
					Name:         "instance_total_memory",
					Type:         strawberry.TypeByteCount,
					CurrentValue: speclet.InstanceTotalMemory,
					DefaultValue: c.config.getDefaultMemory(),
					MinValue:     memNonElastic,
					MaxValue:     300 * gib,
					Description:  "Amount of RAM per instance in bytes.",
				},
			},
		},
		{
			Title:  "Advanced",
			Hidden: true,
			Options: []strawberry.OptionDescriptor{
				{
					Title:        "Cluster connection dynamic config mode",
					Name:         "cluster_connection_dynamic_config_mode",
					Type:         strawberry.TypeString,
					CurrentValue: speclet.ClusterConnectionDynamicConfigMode,
					DefaultValue: c.config.DefaultClusterConnectionDynamicConfigModeOrDefault(),
					Choices:      []any{ClusterConnectionFromStaticConfig, ClusterConnectionFromDirectory},
					Description:  "In from_cluster_directory mode, cluster connection changes do not trigger restarts; a server-side configured synchronizer is required.",
				},
				{
					Title:        "CHYT version",
					Name:         "chyt_version",
					Type:         strawberry.TypeString,
					CurrentValue: speclet.CHYTVersion,
					DefaultValue: c.config.CHYTVersionOrDefault(),
				},
				{
					Title:        "Restart on version drift",
					Name:         "restart_on_version_drift",
					Type:         strawberry.TypeBool,
					CurrentValue: speclet.RestartOnVersionDrift,
					DefaultValue: c.config.DefaultRestartOnVersionDrift,
				},
				{
					Title:        "Enable geodata",
					Name:         "enable_geodata",
					Type:         strawberry.TypeBool,
					CurrentValue: speclet.EnableGeodata,
					DefaultValue: c.config.EnableGeodataOrDefault(),
					Description:  "If true, system dictionaries for geo-functions are set up automatically.",
				},
				{
					Title:        "Geodata path",
					Name:         "geodata_path",
					Type:         strawberry.TypePath,
					CurrentValue: speclet.GeodataPath,
					DefaultValue: DefaultGeodataPath,
				},
				{
					Title:        "Export system log tables",
					Name:         "export_system_log_tables",
					Type:         strawberry.TypeBool,
					CurrentValue: speclet.ExportSystemLogTables,
					DefaultValue: c.config.ExportSystemLogTablesOrDefault(),
					Description:  "If true, system log tables (e.g. system.query_log) configured with SystemLogTableExporter engine are exported to cypress.",
				},
				{
					Title:        "Query settings",
					Name:         "query_settings",
					Type:         strawberry.TypeYson,
					CurrentValue: speclet.QuerySettings,
					DefaultValue: map[string]any{},
					Description:  "Map with default query settings.",
				},
				{
					Title:        "ClickHouse config",
					Name:         "clickhouse_config",
					Type:         strawberry.TypeYson,
					CurrentValue: speclet.ClickHouseConfig,
					DefaultValue: map[string]any{},
				},
				{
					Title:        "YT config",
					Name:         "yt_config",
					Type:         strawberry.TypeYson,
					CurrentValue: speclet.YTConfig,
					DefaultValue: map[string]any{},
				},
				{
					Title:        "Instance memory",
					Name:         "instance_memory",
					Type:         strawberry.TypeYson,
					CurrentValue: speclet.InstanceMemory,
					DefaultValue: nil,
				},
				{
					Title:        "Enable sticky query distribution",
					Name:         "enable_sticky_query_distribution",
					Type:         strawberry.TypeBool,
					CurrentValue: speclet.EnableStickyQueryDistribution,
					DefaultValue: false,
					Description:  "Enables query distribution based on query hash for better query cache hit rate.",
				},
				{
					Title:        "Query sticky group size",
					Name:         "query_sticky_group_size",
					Type:         strawberry.TypeInt64,
					CurrentValue: speclet.QueryStickyGroupSize,
					DefaultValue: DefaultQueryStickyGroupSize,
					MinValue:     1,
					MaxValue:     100,
					Description:  "Identical queries are distributed uniformly among the group of |QueryStickyGroupSize|-instances, different queries correspond to different groups. This has effect only if sticky query distribution is enabled.",
				},
			},
		},
	}
}

func (c *Controller) GetOpBriefAttributes(parsedSpeclet any, opletInfo yson.RawValue) map[string]any {
	speclet := parsedSpeclet.(Speclet)
	var instanceCount, totalCPU, totalMemory any
	if err := c.populateResources(&speclet); err == nil {
		instanceCount = speclet.InstanceCount
		totalCPU = speclet.CliqueCPU
		totalMemory = speclet.CliqueMemory
	}

	var runningVersion any
	var info chytOpletInfo
	if err := yson.Unmarshal(opletInfo, &info); err == nil {
		runningVersion = info.CHYTRunningVersion
	}

	return map[string]any{
		"instance_count":       instanceCount,
		"total_cpu":            totalCPU,
		"total_memory":         totalMemory,
		"chyt_running_version": runningVersion,
	}
}

func (c *Controller) GetScalerTarget(ctx context.Context, opletInfo strawberry.OpletInfoForScaler) (*strawberry.ScalerTarget, error) {
	return nil, nil
}

func (c *Controller) GetMetrics(oplet *strawberry.Oplet) []strawberry.Metric {
	if !oplet.HasYTOperation() {
		return nil
	}

	metric, ok := getVersionMetric(oplet.GetBriefInfo().OpletInfo)
	if !ok {
		return nil
	}
	return []strawberry.Metric{metric}
}

func getVersionMetric(opletInfo yson.RawValue) (strawberry.Metric, bool) {
	var info chytOpletInfo
	if err := yson.Unmarshal(opletInfo, &info); err != nil || info.CHYTRunningVersion == "" {
		return strawberry.Metric{}, false
	}

	return strawberry.Metric{
		Name: "chyt_server_version",
		Tags: map[string]string{
			"version": info.CHYTRunningVersion,
		},
		Value: 1,
	}, true
}

func (c *Controller) RunAsUser() bool {
	return false
}

func parseConfig(rawConfig yson.RawValue) Config {
	var controllerConfig Config
	if rawConfig != nil {
		if err := yson.Unmarshal(rawConfig, &controllerConfig); err != nil {
			panic(err)
		}
	}
	return controllerConfig
}

func NewController(l log.Logger, ytc yt.Client, root ypath.Path, cluster string, rawConfig yson.RawValue) strawberry.Controller {
	config := parseConfig(rawConfig)

	c := &Controller{
		l:       l,
		ytc:     ytc,
		root:    root,
		cluster: cluster,
		secrets: make(map[string][]byte),
		config:  config,
	}
	c.prepareTvmSecret()
	return c
}
