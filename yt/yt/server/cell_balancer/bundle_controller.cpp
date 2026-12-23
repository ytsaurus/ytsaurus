#include "bundle_controller.h"

#include "bootstrap.h"
#include "bundle_scheduler.h"
#include "bundle_sensors.h"
#include "cell_downtime_tracker.h"
#include "chaos_scheduler.h"
#include "config.h"
#include "dynamic_config_manager.h"
#include "cypress_bindings.h"
#include "input_state.h"
#include "mutations.h"
#include "node_tracker.h"
#include "orchid_bindings.h"

#include <yt/yt/library/cypress_election/election_manager.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/transaction.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NCellBalancer {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NProfiling;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NTracing;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = BundleControllerLogger;
static const TYPath TabletCellBundlesPath("//sys/tablet_cell_bundles");
static const TYPath ChaosCellBundlesPath("//sys/chaos_cell_bundles");

static const TYPath TabletCellBundlesDynamicConfigPath("//sys/tablet_cell_bundles/@config");
static const TYPath TabletNodesPath("//sys/tablet_nodes");
static const TYPath DataNodesPath("//sys/data_nodes");
static const TYPath TabletCellsPath("//sys/tablet_cells");
static const TYPath RpcProxiesPath("//sys/rpc_proxies");
static const TYPath BundleSystemQuotasPath("//sys/account_tree/bundle_system_quotas");
static const TYPath GlobalCellRegistryPath("//sys/global_cell_registry");

static const TYPath BundleAttributeClockClusterTag("options/clock_cluster_tag");
static const TYPath BundleAttributeMetadataCellIds("metadata_cell_ids");

static const TYPath BundleAttributeMuteTabletCellSnapshotCheck("mute_tablet_cell_snapshots_check");
static const TYPath BundleAttributeMuteTabletCellsCheck("mute_tablet_cells_check");

static const std::string SensorTagInstanceSize = "instance_size";

static constexpr int DefaultMaxSize = 1'000'000;
static constexpr i64 DefaultValueListMaxSize = 32 * 1024 * 1024;
static const std::string ValueAttributeName = "value";

////////////////////////////////////////////////////////////////////////////////

struct TBundleAlertCounters
{
    THashMap<TAlert::TKey, TCounter> IdToCounter;
};

////////////////////////////////////////////////////////////////////////////////

struct TZoneSensors final
{
    TProfiler Profiler;

    TGauge OfflineNodeCount;
    TGauge OfflineNodeThreshold;

    TGauge OfflineProxyCount;
    TGauge OfflineProxyThreshold;

    TGauge FreeSpareNodeCount;
    TGauge ScheduledForMaintenanceSpareNodeCount;
    TGauge ExternallyDecommissionedNodeCount;
    TGauge FreeSpareProxyCount;
    TGauge ScheduledForMaintenanceSpareProxyCount;
    TGauge RequiredSpareNodeCount;
};

using TZoneSensorsPtr = TIntrusivePtr<TZoneSensors>;

////////////////////////////////////////////////////////////////////////////////

class TForeignClientProvider
{
public:
    explicit TForeignClientProvider(IBootstrap* bootstrap)
        : Bootstrap_(bootstrap)
    { }

    IClientPtr Get(const std::string& clusterName)
    {
        if (const auto& client = Clients_[clusterName]; client) {
            return client;
        }

        auto localConnection = Bootstrap_->GetClient()->GetNativeConnection();
        auto foreignConnection = localConnection->GetClusterDirectory()->GetConnectionOrThrow(clusterName);
        auto client = foreignConnection->CreateClient(Bootstrap_->GetClient()->GetOptions());
        Clients_[clusterName] = client;

        return client;
    }

private:
    IBootstrap* const Bootstrap_;
    THashMap<std::string, IClientPtr> Clients_;
};

////////////////////////////////////////////////////////////////////////////////

class TBundleController
    : public IBundleController
{
public:
    TBundleController(IBootstrap* bootstrap, TBundleControllerConfigPtr config)
        : Bootstrap_(bootstrap)
        , Config_(std::move(config))
        , Profiler(BundleControllerProfiler())
        , SuccessfulScanBundleCounter_(Profiler.Counter("/successful_scan_bundles_count"))
        , FailedScanBundleCounter_(Profiler.Counter("/failed_scan_bundles_count"))
        , SuccessfulScanChaosBundleCounter_(Profiler.Counter("/succesful_scan_chaos_bundles_count"))
        , FailedScanChaosBundleCounter_(Profiler.Counter("/failed_scan_chaos_bundles_count"))
        , DynamicConfigUpdateCounter_(Profiler.Counter("/dynamic_config_update_counter"))
        , InstanceAllocationCounter_(Profiler.Counter("/instance_allocation_counter"))
        , InstanceDeallocationCounter_(Profiler.Counter("/instance_deallocation_counter"))
        , CellCreationCounter_(Profiler.Counter("/cell_creation_counter"))
        , CellRemovalCounter_(Profiler.Counter("/cell_removal_counter"))
        , InstanceCypressNodeRemovalCounter_(Profiler.Counter("/instance_cypress_node_removal_counter"))
        , ChangedNodeUserTagCounter_(Profiler.Counter("/changed_node_user_tag_counter"))
        , ChangedDecommissionedFlagCounter_(Profiler.Counter("/changed_decommissioned_flag_counter"))
        , ChangedBannedFlagCounter_(Profiler.Counter("/changed_banned_flag_counter"))
        , ChangedEnableBundleBalancerFlagCounter_(Profiler.Counter("/changed_enable_bundle_balancer_flag_counter"))
        , ChangedNodeAnnotationCounter_(Profiler.Counter("/changed_node_annotation_counter"))
        , ChangedBundleShortNameCounter_(Profiler.Counter("/changed_bundle_short_name_counter"))
        , ChangedProxyRoleCounter_(Profiler.Counter("/changed_proxy_role_counter"))
        , InitializedNodeTagFilterCounter_(Profiler.Counter("/initialized_node_tag_filters_counter"))
        , InitializedBundleTargetConfigCounter_(Profiler.Counter("/initialized_bundle_target_config_counter"))
        , ChangedProxyAnnotationCounter_(Profiler.Counter("/changed_proxy_annotation_counter"))
        , ChangedSystemAccountLimitCounter_(Profiler.Counter("/changed_system_account_limit_counter"))
        , ChangedResourceLimitCounter_(Profiler.Counter("/changed_resource_limits_counter"))
        , OrchidScanBundleCounter_(New<NOrchid::TScanBundleCounter>())
    {
        Bootstrap_->GetDynamicConfigManager()->SubscribeBeforeConfigChanged(
            BIND(&TBundleController::OnDynamicConfigChanged, MakeWeak(this)));
    }

    void Start() override
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        StartTime_ = TInstant::Now();

        YT_VERIFY(!PeriodicExecutor_);
        PeriodicExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetControlInvoker(),
            BIND(&TBundleController::ScanBundles, MakeWeak(this), /*dryRun*/ false, /*ignoreGlobalDisabledSwitch*/ false),
            Config_->BundleScanPeriod);
        PeriodicExecutor_->Start();
    }

    void ExecuteIteration(bool dryRun) override
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        ScanBundles(dryRun, /*ignoreGlobalDisabledSwitch*/ true);
    }

    void OnDynamicConfigChanged(
        const TBundleControllerDynamicConfigPtr& oldConfig,
        const TBundleControllerDynamicConfigPtr& newConfig)
    {
        // May be null in dry run.
        if (PeriodicExecutor_) {
            PeriodicExecutor_->SetPeriod(newConfig->BundleScanPeriod.value_or(Config_->BundleScanPeriod));
        }

        Bootstrap_->GetNodeTracker()->OnDynamicConfigChanged(oldConfig->NodeTracker, newConfig->NodeTracker);

        YT_TLOG_DEBUG("Updated bundle controller dynamic config")
            .With("OldConfig", ConvertToYsonString(oldConfig, EYsonFormat::Text))
            .With("NewConfig", ConvertToYsonString(newConfig, EYsonFormat::Text));
    }

private:
    IBootstrap* const Bootstrap_;
    const TBundleControllerConfigPtr Config_;

    TCellTrackerImplPtr CellTrackerImpl_;

    TInstant StartTime_;
    TPeriodicExecutorPtr PeriodicExecutor_;

    const TProfiler Profiler;
    TCounter SuccessfulScanBundleCounter_;
    TCounter FailedScanBundleCounter_;
    TCounter SuccessfulScanChaosBundleCounter_;
    TCounter FailedScanChaosBundleCounter_;

    TCounter DynamicConfigUpdateCounter_;
    TCounter InstanceAllocationCounter_;
    TCounter InstanceDeallocationCounter_;
    TCounter CellCreationCounter_;
    TCounter CellRemovalCounter_;
    TCounter InstanceCypressNodeRemovalCounter_;

    TCounter ChangedNodeUserTagCounter_;
    TCounter ChangedDecommissionedFlagCounter_;
    TCounter ChangedBannedFlagCounter_;
    TCounter ChangedEnableBundleBalancerFlagCounter_;
    TCounter ChangedNodeAnnotationCounter_;

    TCounter ChangedBundleShortNameCounter_;
    TCounter ChangedProxyRoleCounter_;
    TCounter InitializedNodeTagFilterCounter_;
    TCounter InitializedBundleTargetConfigCounter_;

    TCounter ChangedProxyAnnotationCounter_;
    TCounter ChangedSystemAccountLimitCounter_;
    TCounter ChangedResourceLimitCounter_;

    THashMap<std::string, TBundleSensorsPtr> BundleSensors_;
    // (ZoneName, DataCenter) -> sensors.
    THashMap<std::pair<std::string, std::string>, TZoneSensorsPtr> ZoneSensors_;

    NOrchid::TBundlesInfo OrchidBundlesInfo_;
    NOrchid::TZonesRacksInfo OrchidRacksInfo_;

    NOrchid::TScanBundleCounterPtr OrchidScanBundleCounter_;

    // The |//bundle_controller| subtree, serialized once per iteration and replayed on every read.
    NYson::TYsonString OrchidSnapshot_;
    bool OrchidSnapshotLeader_ = false;

    THashMap<std::string, TBundleAlertCounters> BundleAlerts_;
    ICellDowntimeTrackerPtr CellDowntimeTracker_;

    // Bundles on which last iteration has failed and which should be skipped
    // on the next iteration.
    THashSet<std::string> BundleJail_;

    TFuture<void> ChaosBundlesScanFuture_;

    void ScanBundles(bool dryRun, bool ignoreGlobalDisabledSwitch)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        if (!dryRun && !IsLeader() && !ignoreGlobalDisabledSwitch) {
            ClearState();

            YT_TLOG_DEBUG("Bundle controller is not leading");
            return;
        }

        const auto& dynamicConfigManager = Bootstrap_->GetDynamicConfigManager();
        if (!dynamicConfigManager->IsConfigLoaded()) {
            YT_TLOG_INFO("Loading dynamic config for the first time");
            WaitFor(dynamicConfigManager->GetConfigLoadedFuture())
                .ThrowOnError();
            YT_TLOG_INFO("Dynamic config loaded");
        }

        ScanTabletCellBundles(dryRun, ignoreGlobalDisabledSwitch);

        if (!dryRun) {
            if (ChaosBundlesScanFuture_) {
                YT_TLOG_DEBUG("Chaos scan is already in progress, will skip new iteration");
            } else {
                ChaosBundlesScanFuture_ = BIND(
                    &TBundleController::ScanChaosCellBundles,
                    Unretained(this))
                    .AsyncVia(Bootstrap_->GetControlInvoker())
                    .Run();
            }
        }
    }

    void ScanTabletCellBundles(bool dryRun, bool ignoreGlobalDisabledSwitch)
    {
        auto traceContextGuard = TTraceContextGuard(TTraceContext::NewRoot("BundleControllerScanPass"));

        try {
            YT_PROFILE_TIMING("/bundle_controller/scan_bundles") {
                if (!dryRun && !ignoreGlobalDisabledSwitch) {
                    LinkOrchidService();
                    LinkBundleControllerService();
                }

                DoScanTabletBundles(dryRun, ignoreGlobalDisabledSwitch);
                SuccessfulScanBundleCounter_.Increment();
                OrchidScanBundleCounter_->Successful += 1;
                OrchidSnapshot_ = NYson::TYsonString();
            }
            YT_TLOG_DEBUG_UNLESS(BundleJail_.empty(), "Jail cleared")
                .With("BundleJail", BundleJail_);
            BundleJail_.clear();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Scanning tablet cell bundles failed")
                .With("BundleJail", BundleJail_)
                .With(ex);

            for (const auto& bundle : BundleJail_) {
                RegisterAlert({
                    .Id = "bundle_iteration_failed",
                    .BundleName = bundle,
                    .Description = "Last bundle iteration failed",
                });
            }

            FailedScanBundleCounter_.Increment();
            OrchidScanBundleCounter_->Failed += 1;
            OrchidSnapshot_ = NYson::TYsonString();
        }
    }

    void ScanChaosCellBundles()
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());
        YT_VERIFY(ChaosBundlesScanFuture_);

        auto traceContextGuard = TTraceContextGuard(TTraceContext::NewRoot("BundleControllerChaosScanPass"));

        try {
            DoScanChaosBundles();
            SuccessfulScanChaosBundleCounter_.Increment();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Scanning chaos cell bundles failed")
                .With(ex);
            FailedScanChaosBundleCounter_.Increment();
        }

        ChaosBundlesScanFuture_.Reset();
    }

    void ClearState()
    {
        OrchidBundlesInfo_.clear();
        OrchidRacksInfo_.clear();
        OrchidSnapshot_ = NYson::TYsonString();
        BundleAlerts_.clear();
        ZoneSensors_.clear();
        BundleSensors_.clear();
        CellDowntimeTracker_.Reset();
        if (ChaosBundlesScanFuture_) {
            ChaosBundlesScanFuture_.Cancel(TError("Bundle controller is not leading"));
        }
    }

    void LinkOrchidService() const
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        static const TYPath LeaderOrchidServicePath = "//sys/bundle_controller/orchid";
        static const std::string AttributeRemoteAddress = "remote_addresses";

        auto addresses = Bootstrap_->GetLocalAddresses();

        auto client = Bootstrap_->GetClient();
        auto exists = WaitFor(client->NodeExists(Format("%v&", LeaderOrchidServicePath)))
            .ValueOrThrow();

        if (!exists) {
            YT_TLOG_INFO("Creating bundle controller orchid node");

            TCreateNodeOptions createOptions;
            createOptions.IgnoreExisting = true;
            createOptions.Recursive = true;
            createOptions.Attributes = CreateEphemeralAttributes();
            createOptions.Attributes->Set(AttributeRemoteAddress, ConvertToYsonString(addresses));

            WaitFor(client->CreateNode(LeaderOrchidServicePath, EObjectType::Orchid, createOptions))
                .ThrowOnError();
        }

        auto remoteAddressPath = Format("%v&/@%v", LeaderOrchidServicePath, AttributeRemoteAddress);
        auto currentRemoteAddress = WaitFor(client->GetNode(remoteAddressPath))
            .ValueOrThrow();

        if (AreNodesEqual(ConvertTo<NYTree::IMapNodePtr>(currentRemoteAddress), ConvertTo<NYTree::IMapNodePtr>(addresses))) {
            return;
        }

        YT_TLOG_INFO("Setting new remote address for orchid node")
            .With("OldValue", ConvertToYsonString(currentRemoteAddress, EYsonFormat::Text))
            .With("NewValue", ConvertToYsonString(addresses, EYsonFormat::Text));

        WaitFor(client->SetNode(remoteAddressPath, ConvertToYsonString(addresses)))
            .ThrowOnError();
    }

    void LinkBundleControllerService() const
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        static const TYPath LeaderBundleControllerPath = "//sys/bundle_controller";
        static const std::string AttributeAddress = "addresses";

        auto client = Bootstrap_->GetClient();

        auto addressesPath = Format("%v&/@%v", LeaderBundleControllerPath, AttributeAddress);

        auto exists = WaitFor(client->NodeExists(addressesPath))
            .ValueOrThrow();

        auto addresses = Bootstrap_->GetLocalAddresses();

        if (exists) {
            auto currentAddresses = WaitFor(client->GetNode(addressesPath))
                .ValueOrThrow();
            if (AreNodesEqual(ConvertTo<NYTree::IMapNodePtr>(currentAddresses), ConvertTo<NYTree::IMapNodePtr>(addresses))) {
                return;
            }
        }

        YT_TLOG_INFO("Setting new address for BundleController")
            .With("NewValue", ConvertToYsonString(addresses, EYsonFormat::Text));

        WaitFor(client->SetNode(addressesPath, ConvertToYsonString(addresses)))
            .ThrowOnError();
    }

    static std::vector<std::string> GetAliveAllocationsId(const TSchedulerInputState& inputState)
    {
        std::vector<std::string> result;
        for (const auto& [_, bundleState] : inputState.BundleStates) {
            for (const auto& [allocId, _] : bundleState->NodeAllocations) {
                result.push_back(allocId);
            }
            for (const auto& [allocId, _] : bundleState->ProxyAllocations) {
                result.push_back(allocId);
            }
        }

        return result;
    }

    static std::vector<std::string> GetAliveDeallocationsId(const TSchedulerInputState& inputState)
    {
        std::vector<std::string> result;
        for (const auto& [_, bundleState] : inputState.BundleStates) {
            for (const auto& [deallocId, _] : bundleState->NodeDeallocations) {
                result.push_back(deallocId);
            }
            for (const auto& [deallocId, _] : bundleState->ProxyDeallocations) {
                result.push_back(deallocId);
            }
        }

        return result;
    }

    void ValidateConfig(const TSchedulerInputState& inputState)
    {
        const auto& config = inputState.Config;
        const auto& dynamicConfig = inputState.DynamicConfig;

        bool annotateNewNodes = dynamicConfig->AnnotateNewNodes.value_or(config->AnnotateNewNodes);
        bool annotateNewProxies = dynamicConfig->AnnotateNewProxies.value_or(config->AnnotateNewProxies);

        if ((annotateNewNodes || annotateNewProxies) && config->HasInstanceAllocatorService) {
            THROW_ERROR_EXCEPTION(
                "\"annotate_new_nodes\"/\"annotate_new_proxies\"/ cannot be used together with \"has_instance_allocator_service\"");
        }

        // Validate that zones have different spare bundle names.
        {
            THashMap<std::string, std::string> spareBundleNames;
            for (const auto& [zoneName, zoneInfo] : inputState.Zones) {
                auto [it, inserted] = spareBundleNames.emplace(zoneInfo->SpareBundleName, zoneName);
                if (!inserted) {
                    THROW_ERROR_EXCEPTION("Spare bundle name %Qv is used by multiple zones: %Qv, %Qv",
                        it->first,
                        it->second,
                        zoneName);
                }
            }
        }
    }

    void DoScanTabletBundles(bool dryRun, bool ignoreGlobalDisabledSwitch)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        YT_TLOG_DEBUG("Bundles scan started");

        auto transaction = CreateTransaction();

        TSchedulerInputState inputState;
        YT_PROFILE_TIMING("/bundle_controller/get_input_state") {
            inputState = GetInputState(transaction);
            DropJailedBundlesFromInputState(&inputState);
        }

        try {
            ValidateConfig(inputState);
        } catch (const TErrorException& ex) {
            RegisterAlert({
                .Id = "invalid_config",
                .Description = ex.Error().GetMessage(),
            });

            throw;
        }

        Bootstrap_->GetNodeTracker()->UpdateNodeStates(inputState.TabletNodes);

        TSchedulerMutations mutations;

        YT_PROFILE_TIMING("/bundle_controller/schedule_bundles") {
            ScheduleBundles(inputState, &mutations, Bootstrap_->GetNodeTracker());
        }

        if (dryRun) {
            return;
        }

        if (!inputState.SysConfig || !inputState.SysConfig->DisableBundleController || ignoreGlobalDisabledSwitch) {
            YT_PROFILE_TIMING("/bundle_controller/mutate") {
                Mutate(transaction, mutations);
            }
        } else {
            YT_TLOG_WARNING("Bundle controller is disabled");

            RegisterAlert({
                .Id = "bundle_controller_is_disabled",
                .Description = "Bundle controller is explicitly disabled",
            });
        }

        WaitFor(transaction->Commit())
            .ThrowOnError();

        ReportInflightMetrics(inputState, mutations);
        ReportResourceUsage(inputState);

        // Update input state for serving orchid requests.
        OrchidBundlesInfo_ = NOrchid::GetBundlesInfo(inputState, mutations);
        OrchidRacksInfo_ = NOrchid::GetZonesRacksInfo(inputState);

        if (!CellDowntimeTracker_) {
            CellDowntimeTracker_ = CreateCellDowntimeTracker();
        }

        CellDowntimeTracker_->HandleState(inputState, [this] (const std::string& bundleName) {
            return GetBundleSensors(bundleName);
        });

        YT_TLOG_DEBUG("Bundles scan finished");
    }

    void DoScanChaosBundles()
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        if (!GetDynamicConfig()->EnableChaosBundleManagement.value_or(
            Config_->EnableChaosBundleManagement))
        {
            return;
        }

        YT_TLOG_DEBUG("Chaos bundles scan started");

        TForeignClientProvider clientProvider(Bootstrap_);

        auto transaction = CreateTransaction();
        auto inputState = GetChaosInputState(transaction, &clientProvider);
        TChaosSchedulerMutations mutations;
        ScheduleChaosBundles(inputState, &mutations);

        if (!inputState.SysConfig || !inputState.SysConfig->DisableBundleController ) {
            Mutate(mutations, transaction, &clientProvider);
            WaitFor(transaction->Commit())
                .ThrowOnError();
        } else {
            YT_TLOG_WARNING("Bundle controller is disabled");
        }

        YT_TLOG_DEBUG("Chaos bundles scan finished");
    }

    inline static const std::string AttributeBundleControllerAnnotations = "bundle_controller_annotations";
    inline static const std::string NodeAttributeUserTags = "user_tags";
    inline static const std::string NodeAttributeEnableBundleBalancer = "enable_bundle_balancer";
    inline static const std::string ProxyAttributeRole = "role";
    inline static const std::string AccountAttributeResourceLimits = "resource_limits";
    inline static const std::string BundleTabletStaticMemoryLimits = "resource_limits/tablet_static_memory";
    inline static const std::string BundleAttributeShortName = "short_name";
    inline static const std::string BundleAttributeNodeTagFilter = "node_tag_filter";
    inline static const std::string BundleAttributeTargetConfig = "bundle_controller_target_config";

    void MoveBundleToJailAndThrowOnError(const TError& result, const std::string& bundleName)
    {
        if (result.IsOK()) {
            return;
        }
        BundleJail_.insert(bundleName);
        YT_TLOG_ERROR("Bundle moved to jail")
            .With("BundleName", bundleName)
            .With(result);
        result.ThrowOnError();
    }

    void Mutate(const ITransactionPtr& transaction, const TSchedulerMutations& mutations)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        InstanceAllocationCounter_.Increment(mutations.NewAllocations.size());
        CreateHulkRequests<TAllocationRequest>(transaction, Config_->HulkAllocationsPath, mutations.NewAllocations);

        ChangeHulkRequests<TAllocationRequest>(transaction, Config_->HulkAllocationsPath, mutations.ChangedAllocations);

        InstanceDeallocationCounter_.Increment(mutations.NewDeallocations.size());
        CreateHulkRequests<TDeallocationRequest>(transaction, Config_->HulkDeallocationsPath, mutations.NewDeallocations);

        CompleteHulkRequests(transaction, Config_->HulkAllocationsPath, mutations.CompletedAllocations);
        CypressSet(transaction, GetBundlesStatePath(), mutations.ChangedStates);
        CypressSet(transaction, GetStuckAllocationsPath(), mutations.NewStuckAllocations);

        ChangedNodeAnnotationCounter_.Increment(mutations.ChangedNodeAnnotations.size());
        SetNodeAttributes(transaction, AttributeBundleControllerAnnotations, mutations.ChangedNodeAnnotations);

        // NB: Decommission maintenance must be added before user tags. Newly assigned node must be
        // decommissioned when it receives its tags, otherwise tablet cells may prematurely occupy it.
        ChangedDecommissionedFlagCounter_.Increment(mutations.ChangedDecommissionedFlag.size());
        ApplyNodeMaintenance(
            EMaintenanceType::Decommission,
            mutations.ChangedDecommissionedFlag,
            mutations.NodeDecommissionMaintenanceComments);

        ChangedNodeUserTagCounter_.Increment(mutations.ChangedNodeUserTags.size());
        SetNodeAttributes(transaction, NodeAttributeUserTags, mutations.ChangedNodeUserTags);

        ChangedBannedFlagCounter_.Increment(mutations.ChangedBannedFlag.size());
        ApplyNodeMaintenance(
            EMaintenanceType::Ban,
            mutations.ChangedBannedFlag,
            mutations.NodeBanMaintenanceComments);

        ChangedEnableBundleBalancerFlagCounter_.Increment(mutations.ChangedEnableBundleBalancerFlag.size());
        SetNodeAttributes(transaction, NodeAttributeEnableBundleBalancer, mutations.ChangedEnableBundleBalancerFlag);

        ChangedProxyAnnotationCounter_.Increment(mutations.ChangedProxyAnnotations.size());
        SetProxyAttributes(transaction, AttributeBundleControllerAnnotations, mutations.ChangedProxyAnnotations);

        ChangedProxyRoleCounter_.Increment(mutations.ChangedProxyRole.size());
        SetProxyAttributes(transaction, ProxyAttributeRole, mutations.ChangedProxyRole);

        ChangedProxyRoleCounter_.Increment(mutations.RemovedProxyRole.size());
        RemoveInstanceAttributes(transaction, RpcProxiesPath, ProxyAttributeRole, mutations.RemovedProxyRole);

        // We should not violate RootSystemAccountLimit when changing per-bundle ones, so we apply changes in specific order.
        ChangedSystemAccountLimitCounter_.Increment(mutations.LoweredSystemAccountLimit.size() + mutations.LiftedSystemAccountLimit.size());
        SetInstanceAttributes(transaction, BundleSystemQuotasPath, AccountAttributeResourceLimits, mutations.LoweredSystemAccountLimit);
        SetRootSystemAccountLimits(transaction, mutations.ChangedRootSystemAccountLimit, mutations.LastBundleWithChangedRootSystemAccountLimit);
        SetInstanceAttributes(transaction, BundleSystemQuotasPath, AccountAttributeResourceLimits, mutations.LiftedSystemAccountLimit);

        CellCreationCounter_.Increment(mutations.CellsToCreate.size());
        CreateTabletCells(transaction, mutations.CellsToCreate);

        CellRemovalCounter_.Increment(mutations.CellsToRemove.size());
        RemoveTabletCells(transaction, mutations.CellsToRemove);

        if (mutations.BundlesDynamicConfig) {
            DynamicConfigUpdateCounter_.Increment();
            SetBundlesDynamicConfig(transaction, *mutations.BundlesDynamicConfig);
        }

        ChangedResourceLimitCounter_.Increment(mutations.ChangedTabletStaticMemory.size());
        SetBundleAttributes(transaction, TabletCellBundlesPath, BundleTabletStaticMemoryLimits, mutations.ChangedTabletStaticMemory);

        ChangedBundleShortNameCounter_.Increment(mutations.ChangedBundleShortName.size());
        SetBundleAttributes(transaction, TabletCellBundlesPath, BundleAttributeShortName, mutations.ChangedBundleShortName);

        InitializedNodeTagFilterCounter_.Increment(mutations.ChangedNodeTagFilters.size());
        SetBundleAttributes(transaction, TabletCellBundlesPath, BundleAttributeNodeTagFilter, mutations.ChangedNodeTagFilters);

        InitializedBundleTargetConfigCounter_.Increment(mutations.InitializedBundleTargetConfig.size());
        SetBundleAttributes(transaction, TabletCellBundlesPath, BundleAttributeTargetConfig, mutations.InitializedBundleTargetConfig);

        for (const auto& alert : mutations.AlertsToFire) {
            RegisterAlert(alert);
        }

        InstanceCypressNodeRemovalCounter_.Increment(mutations.ProxiesToCleanup.size() + mutations.NodesToCleanup.size());
        RemoveInstanceCypressNode(transaction, TabletNodesPath, mutations.NodesToCleanup);
        RemoveInstanceCypressNode(transaction, RpcProxiesPath, mutations.ProxiesToCleanup);

        SetInstanceAttributes(
            transaction,
            TabletCellBundlesPath,
            BundleAttributeMuteTabletCellSnapshotCheck,
            mutations.ChangedMuteTabletCellSnapshotsCheck);

        SetInstanceAttributes(
            transaction,
            TabletCellBundlesPath,
            BundleAttributeMuteTabletCellsCheck,
            mutations.ChangedMuteTabletCellsCheck);

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        for (const auto& [nodeAddress, tag] : mutations.NodeConfigUpdateRequests) {
            nodeTracker->RequestConfigUpdate(nodeAddress, tag);
        }
    }

    void Mutate(
        const TChaosSchedulerMutations& mutations,
        const ITransactionPtr& transaction,
        TForeignClientProvider* clientProvider)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        for (const auto& [cellTag, cellInfo] : mutations.CellTagsToRegister) {
            auto path = Format("%v/cell_tags/%v", GlobalCellRegistryPath, cellTag);
            CypressSetSingleNode(transaction, path, cellInfo);
        }

        for (const auto& [cellTag, cellInfo] : mutations.AdditionalCellTagsToRegister) {
            auto path = Format("%v/additional_cell_tags/%v", GlobalCellRegistryPath, cellTag);
            CypressSetSingleNode(transaction, path, cellInfo);
        }

        if (mutations.ChangedChaosCellTagLast) {
            auto path = Format("%v/cell_tag_last", GlobalCellRegistryPath);
            CypressSetSingleNode(transaction, path, mutations.ChangedChaosCellTagLast.value());
        }

        for (const auto& [cluster, accounts] : mutations.ForeignSystemAccountsToCreate) {
            auto client = clientProvider->Get(cluster);

            for (const auto& account : accounts) {
                YT_TLOG_INFO("Creating system account")
                    .With("Cluster", cluster)
                    .With("Account", account);

                CreateSystemAccount(client, account);
            }
        }

        for (const auto& [cluster, bundlesInfo] : mutations.ForeignTabletCellBundlesToCreate) {
            auto client = clientProvider->Get(cluster);

            for (const auto& [bundleName, attributes] : bundlesInfo) {
                YT_TLOG_INFO("Creating tablet cell bundle")
                    .With("Cluster", cluster)
                    .With("BundleName", bundleName);

                CreateObject(EObjectType::TabletCellBundle, client, attributes);
            }
        }

        for (const auto& [cluster, bundlesCellTag] : mutations.ForeignBundleCellTagsToSet) {
            auto client = clientProvider->Get(cluster);
            SetInstanceAttributes(
                client,
                TabletCellBundlesPath,
                BundleAttributeClockClusterTag,
                bundlesCellTag);
        }

        for (const auto& [cluster, chaosBundlesInfo] : mutations.ForeignChaosCellBundlesToCreate) {
            auto client = clientProvider->Get(cluster);

            for (const auto& [bundleName, attributes] : chaosBundlesInfo) {
                YT_TLOG_INFO("Creating chaos cell bundle")
                    .With("Cluster", cluster)
                    .With("BundleName", bundleName);

                CreateObject(EObjectType::ChaosCellBundle, client, attributes);
            }
        }

        for (const auto& [cluster, chaosAreasInfo] : mutations.ForeignChaosAreasToCreate) {
            auto client = clientProvider->Get(cluster);

            for (const auto& [bundleName, attributes] : chaosAreasInfo) {
                YT_TLOG_INFO("Creating chaos area")
                    .With("Cluster", cluster)
                    .With("BundleName", bundleName);

                CreateObject(EObjectType::Area, client, attributes);
            }
        }

        for (const auto& [cluster, chaosCellsInfo] : mutations.ForeignChaosCellsToCreate) {
            auto client = clientProvider->Get(cluster);

            for (const auto& [cellId, attributes] : chaosCellsInfo) {
                YT_TLOG_INFO("Creating chaos cell")
                    .With("Cluster", cluster)
                    .With("CellId", cellId);

                CreateObject(EObjectType::ChaosCell, client, attributes);
            }
        }

        for (const auto& [cluster, bundlesMetadataCellIds] : mutations.ForeignMetadataCellIdsToSet) {
            auto client = clientProvider->Get(cluster);
            SetInstanceAttributes(
                client,
                ChaosCellBundlesPath,
                BundleAttributeMetadataCellIds,
                bundlesMetadataCellIds);
        }
    }

    void ReportInstanceCountBySize(
        const TSchedulerInputState::TInstanceCountBySize& countBySize,
        const std::string& sensorName,
        TProfiler& profiler,
        THashMap<std::string, TGauge>& sensors)
    {
        for (auto& [sizeName, count] : countBySize) {
            auto it = sensors.find(sizeName);
            if (it != sensors.end()) {
                it->second.Update(count);
            } else {
                auto& sensor = sensors[sizeName];
                sensor = profiler.WithTag(SensorTagInstanceSize, sizeName).Gauge(sensorName);
                sensor.Update(count);
            }
        }

        for (auto& [sizeName, gauge] : sensors) {
            if (countBySize.find(sizeName) == countBySize.end()) {
                gauge.Update(0);
            }
        }
    }

    void ReportTargetInstanceCount(
        const std::string& targetSizeName,
        const std::string& sensorName,
        int instanceCount,
        TProfiler& profiler,
        THashMap<std::string, TGauge>& sensors)
    {
        auto it = sensors.find(targetSizeName);
        if (it != sensors.end()) {
            it->second.Update(instanceCount);
        } else {
            auto& sensor = sensors[targetSizeName];
            sensor = profiler.WithTag(SensorTagInstanceSize, targetSizeName).Gauge(sensorName);
            sensor.Update(instanceCount);
        }

        for (auto& [sizeName, gauge] : sensors) {
            if (sizeName != targetSizeName) {
                gauge.Update(0);
            }
        }
    }

    void ReportInflightMetrics(const TSchedulerInputState& input, const TSchedulerMutations& mutations)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        auto now = TInstant::Now();
        auto mergedBundlesState = MergeBundleStates(input, mutations);

        for (const auto& [bundleName, state] : mergedBundlesState) {
            auto sensors = GetBundleSensors(bundleName);

            sensors->InflightNodeAllocationCount.Update(state->NodeAllocations.size());
            sensors->InflightNodeDeallocationCount.Update(state->NodeDeallocations.size());
            sensors->InflightCellRemovalCount.Update(state->RemovingCells.size());
            sensors->InflightProxyAllocationCounter.Update(state->ProxyAllocations.size());
            sensors->InflightProxyDeallocationCounter.Update(state->ProxyDeallocations.size());

            TDuration nodeAllocationRequestAge;
            TDuration nodeDeallocationRequestAge;
            TDuration removingCellsAge;
            TDuration proxyAllocationRequestAge;
            TDuration proxyDeallocationRequestAge;

            for (const auto& [_, allocation] : state->NodeAllocations) {
                nodeAllocationRequestAge = std::max(nodeAllocationRequestAge, now - allocation->CreationTime);
            }

            for (const auto& [_, deallocation] : state->NodeDeallocations) {
                nodeDeallocationRequestAge = std::max(nodeDeallocationRequestAge, now - deallocation->CreationTime);
            }

            for (const auto& [_, removingCell] : state->RemovingCells) {
                removingCellsAge = std::max(removingCellsAge, now - removingCell->RemovedTime);
            }

            for (const auto& [_, allocation] : state->ProxyAllocations) {
                proxyAllocationRequestAge = std::max(proxyAllocationRequestAge, now - allocation->CreationTime);
            }

            for (const auto& [_, deallocation] : state->ProxyDeallocations) {
                proxyDeallocationRequestAge = std::max(proxyDeallocationRequestAge, now - deallocation->CreationTime);
            }

            sensors->NodeAllocationRequestAge.Update(nodeAllocationRequestAge);
            sensors->NodeDeallocationRequestAge.Update(nodeDeallocationRequestAge);
            sensors->RemovingCellsAge.Update(removingCellsAge);
            sensors->ProxyAllocationRequestAge.Update(proxyAllocationRequestAge);
            sensors->ProxyDeallocationRequestAge.Update(proxyDeallocationRequestAge);
        }
    }

    void ReportResourceUsage(TSchedulerInputState& input)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        for (const auto& [bundleName, allocated] : input.BundleResourceAllocated) {
            auto sensors = GetBundleSensors(bundleName);
            sensors->CpuAllocated.Update(allocated->Vcpu);
            sensors->MemoryAllocated.Update(allocated->Memory);
        }

        for (const auto& [bundleName, alive] : input.BundleResourceAlive) {
            auto sensors = GetBundleSensors(bundleName);
            sensors->CpuAlive.Update(alive->Vcpu);
            sensors->MemoryAlive.Update(alive->Memory);
        }

        for (const auto& [bundleName, bundleInfo] : input.Bundles) {
            const auto& quota = bundleInfo->ResourceQuota;
            if (!bundleInfo->EnableBundleController || !quota) {
                continue;
            }
            auto sensors = GetBundleSensors(bundleName);
            sensors->CpuQuota.Update(quota->Vcpu());
            sensors->MemoryQuota.Update(quota->Memory);
        }

        for (const auto& [bundleName, bundleInfo] : input.Bundles) {
            if (!bundleInfo->EnableBundleController || !bundleInfo->TargetConfig) {
                continue;
            }

            const auto& targetConfig = bundleInfo->TargetConfig;
            auto sensors = GetBundleSensors(bundleName);
            sensors->WriteThreadPoolSize.Update(targetConfig->CpuLimits->WriteThreadPoolSize.value_or(0));

            const auto& memoryLimits = targetConfig->MemoryLimits;
            sensors->TabletStaticSize.Update(memoryLimits->TabletStatic.value_or(0));
            sensors->TabletDynamicSize.Update(memoryLimits->TabletDynamic.value_or(0));
            sensors->CompressedBlockCacheSize.Update(memoryLimits->CompressedBlockCache.value_or(0));
            sensors->UncompressedBlockCacheSize.Update(memoryLimits->UncompressedBlockCache.value_or(0));
            sensors->KeyFilterBlockCacheSize.Update(memoryLimits->KeyFilterBlockCache.value_or(0));
            sensors->VersionedChunkMetaSize.Update(memoryLimits->VersionedChunkMeta.value_or(0));
            sensors->LookupRowCacheSize.Update(memoryLimits->LookupRowCache.value_or(0));
            sensors->QuerySize.Update(memoryLimits->Query.value_or(0));
        }

        for (const auto& [bundleName, bundleInfo] : input.Bundles) {
            if (!bundleInfo->EnableBundleController) {
                continue;
            }

            auto sensors = GetBundleSensors(bundleName);

            ReportInstanceCountBySize(
                input.AllocatedNodesBySize[bundleName],
                "/allocated_tablet_node_count",
                sensors->Profiler,
                sensors->AllocatedNodesBySize);

            ReportInstanceCountBySize(
                input.AliveNodesBySize[bundleName],
                "/alive_tablet_node_count",
                sensors->Profiler,
                sensors->AliveNodesBySize);

            ReportInstanceCountBySize(
                input.AllocatedProxiesBySize[bundleName],
                "/allocated_rpc_proxy_count",
                sensors->Profiler,
                sensors->AllocatedProxiesBySize);

            ReportInstanceCountBySize(
                input.AliveProxiesBySize[bundleName],
                "/alive_rpc_proxy_count",
                sensors->Profiler,
                sensors->AliveProxiesBySize);
        }

        for (const auto& [bundleName, bundleInfo] : input.Bundles) {
            if (!bundleInfo->EnableBundleController || !bundleInfo->TargetConfig) {
                continue;
            }

            const auto& targetConfig = bundleInfo->TargetConfig;
            auto sensors = GetBundleSensors(bundleName);

            ReportTargetInstanceCount(
                GetInstanceSize(targetConfig->TabletNodeResourceGuarantee),
                "/target_tablet_node_count",
                targetConfig->TabletNodeCount,
                sensors->Profiler,
                sensors->TargetTabletNodeSize);

            ReportTargetInstanceCount(
                GetInstanceSize(targetConfig->RpcProxyResourceGuarantee),
                "/target_rpc_proxy_count",
                targetConfig->RpcProxyCount,
                sensors->Profiler,
                sensors->TargetRpcProxSize);
        }

        for (const auto& [bundleName, bundleState] : input.BundleStates) {
            auto sensors = GetBundleSensors(bundleName);

            sensors->AssigningTabletNodes.Update(std::ssize(bundleState->BundleNodeAssignments));
            sensors->ReleasingTabletNodes.Update(std::ssize(bundleState->BundleNodeReleasements));
            sensors->AssigningSpareNodes.Update(std::ssize(bundleState->SpareNodeAssignments));
            sensors->ReleasingSpareNodes.Update(std::ssize(bundleState->SpareNodeReleasements));
        }

        for (const auto& [bundleName, dataCenterNodes] : input.NodesAllocatedForBundle) {
            auto sensors = GetBundleSensors(bundleName);

            THashMap<std::string, int> assignedNodesByDC;
            for (const auto& [dataCenter, _] : sensors->AssignedBundleNodesPerDC) {
                assignedNodesByDC[dataCenter] = 0;
            }

            int offlineNodeCount = 0;
            int decommissionedNodeCount = 0;
            int maintenanceRequestedNodeCount = 0;

            for (const auto& [dataCenter, nodes] : dataCenterNodes) {
                for (const auto& nodeName : nodes) {
                    const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);

                    if (!nodeInfo->IsOnline()) {
                        ++offlineNodeCount;
                        continue;
                    }

                    if (!nodeInfo->CmsMaintenanceRequests.empty()) {
                        ++maintenanceRequestedNodeCount;
                        continue;
                    }

                    if (nodeInfo->Decommissioned) {
                        ++decommissionedNodeCount;
                        continue;
                    }

                    if (!nodeInfo->UserTags.empty()) {
                        ++assignedNodesByDC[dataCenter];
                    }
                }
            }
            sensors->OfflineNodeCount.Update(offlineNodeCount);
            sensors->MaintenanceRequestedNodeCount.Update(maintenanceRequestedNodeCount);
            sensors->DecommissionedNodeCount.Update(decommissionedNodeCount);

            for (const auto& [dataCenter, nodeCount] : assignedNodesByDC) {
                auto it = sensors->AssignedBundleNodesPerDC.find(dataCenter);
                if (it == sensors->AssignedBundleNodesPerDC.end()) {
                    auto gauge = sensors->Profiler.WithTag("data_center", dataCenter).Gauge("/assigned_bundle_nodes");
                    it = sensors->AssignedBundleNodesPerDC.insert(std::pair(dataCenter, gauge)).first;
                }
                it->second.Update(nodeCount);
            }
        }

        for (const auto& [bundleName, dataCenterProxies] : input.ProxiesAllocatedForBundle) {
            int offlineProxyCount = 0;

            for (const auto& [_, proxies] : dataCenterProxies) {
                for (const auto& proxyName : proxies) {
                    const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
                    if (!proxyInfo->Alive) {
                        ++offlineProxyCount;
                    }
                }
            }

            auto sensors = GetBundleSensors(bundleName);
            sensors->OfflineProxyCount.Update(offlineProxyCount);
        }

        for (const auto& [dcPair, zoneDisrupted] : input.DataCenterDisruptionStatuses) {
            auto sensor = GetZoneSensors(dcPair.first, dcPair.second);
            sensor->OfflineNodeCount.Update(zoneDisrupted.OfflineNodeCount);
            sensor->OfflineNodeThreshold.Update(zoneDisrupted.OfflineNodeThreshold);
            sensor->OfflineProxyCount.Update(zoneDisrupted.OfflineProxyCount);
            sensor->OfflineProxyThreshold.Update(zoneDisrupted.OfflineProxyThreshold);
        }

        // Zero everything so that sensors for bundles without spare instances are cleared.
        for (const auto& [_, sensors] : BundleSensors_) {
            sensors->UsingSpareNodeCount.Update(0);
        }

        for (const auto& [zoneName, perDCSpareInfo] : input.ZoneToSpareNodes) {
            for (const auto& [dataCenter, spareInfo] : perDCSpareInfo) {
                auto zoneSensor = GetZoneSensors(zoneName, dataCenter);
                zoneSensor->FreeSpareNodeCount.Update(std::ssize(spareInfo.FreeNodes));
                zoneSensor->ScheduledForMaintenanceSpareNodeCount.Update(std::ssize(spareInfo.ScheduledForMaintenance));
                zoneSensor->ExternallyDecommissionedNodeCount.Update(std::ssize(spareInfo.ExternallyDecommissioned));

                for (const auto& [bundleName, instances] : spareInfo.UsedByBundle) {
                    // TODO: make per dc bundle sensors here
                    auto bundleSensors = GetBundleSensors(bundleName);
                    bundleSensors->UsingSpareNodeCount.Update(std::ssize(instances));
                }
            }
        }

        // Zero everything so that sensors for bundles without spare instances are cleared.
        for (const auto& [_, sensors] : BundleSensors_) {
            sensors->UsingSpareProxyCount.Update(0);
        }

        for (const auto& [zoneName, perDCSpareInfo] : input.ZoneToSpareProxies) {
            for (const auto& [dataCenter, spareInfo] : perDCSpareInfo) {
                auto zoneSensor = GetZoneSensors(zoneName, dataCenter);
                zoneSensor->FreeSpareProxyCount.Update(std::ssize(spareInfo.FreeProxies));
                zoneSensor->ScheduledForMaintenanceSpareProxyCount.Update(std::ssize(spareInfo.ScheduledForMaintenance));

                for (const auto& [bundleName, instances] : spareInfo.UsedByBundle) {
                    // TODO: make per dc bundle sensors here
                    auto bundleSensors = GetBundleSensors(bundleName);
                    bundleSensors->UsingSpareProxyCount.Update(std::ssize(instances));
                }
            }
        }

        for (const auto& [zoneName, rackInfo] : input.ZoneToRacks) {
            for (const auto& [dataCenter, dataCenterRacks] : rackInfo) {
                auto zoneSensor = GetZoneSensors(zoneName, dataCenter);
                zoneSensor->RequiredSpareNodeCount.Update(dataCenterRacks.RequiredSpareNodeCount);
            }
        }
    }

    void RegisterAlert(const TAlert& alert)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        static const std::string GenericBundleName = "all";
        static const std::string GenericDataCenterName = "all";

        auto bundleName = alert.BundleName.value_or(GenericBundleName);
        auto dataCenter = alert.DataCenter.value_or(GenericDataCenterName);

        auto& bundle = BundleAlerts_[bundleName];
        auto it = bundle.IdToCounter.find(alert.GetKey());

        if (it == bundle.IdToCounter.end()) {
            auto counter = Profiler
                .WithTag("tablet_cell_bundle", bundleName)
                .WithTag("data_center", dataCenter)
                .WithTag("alarm_id", alert.Id)
                .WithSparse()
                .Counter("/scan_bundles_alarms_count");
            it = bundle.IdToCounter.emplace(alert.GetKey(), std::move(counter)).first;
        }

        it->second.Increment(1);
    }

    TBundleSensorsPtr GetBundleSensors(const std::string& bundleName)
    {
        auto it = BundleSensors_.find(bundleName);
        if (it != BundleSensors_.end()) {
            return it->second;
        }

        auto sensors = New<TBundleSensors>();
        sensors->Profiler = Profiler.WithPrefix("/resource").WithTag("tablet_cell_bundle", bundleName);
        auto& bundleProfiler = sensors->Profiler;

        sensors->CpuAllocated = bundleProfiler.Gauge("/cpu_allocated");
        sensors->CpuAlive = bundleProfiler.Gauge("/cpu_alive");
        sensors->CpuQuota = bundleProfiler.Gauge("/cpu_quota");

        sensors->MemoryAllocated = bundleProfiler.Gauge("/memory_allocated");
        sensors->MemoryAlive = bundleProfiler.Gauge("/memory_alive");
        sensors->MemoryQuota = bundleProfiler.Gauge("/memory_quota");

        sensors->WriteThreadPoolSize = bundleProfiler.Gauge("/write_thread_pool_size");
        sensors->CompressedBlockCacheSize = bundleProfiler.Gauge("/compressed_block_cache_size");
        sensors->UncompressedBlockCacheSize = bundleProfiler.Gauge("/uncompressed_block_cache_size");
        sensors->KeyFilterBlockCacheSize = bundleProfiler.Gauge("/key_filter_block_cache_size");
        sensors->LookupRowCacheSize = bundleProfiler.Gauge("/lookup_row_cache_size");
        sensors->TabletDynamicSize = bundleProfiler.Gauge("/tablet_dynamic_size");
        sensors->TabletStaticSize = bundleProfiler.Gauge("/tablet_static_size");
        sensors->QuerySize = bundleProfiler.Gauge("/query");

        sensors->UsingSpareNodeCount = bundleProfiler.WithSparse().Gauge("/using_spare_node_count");
        sensors->UsingSpareProxyCount = bundleProfiler.WithSparse().Gauge("/using_spare_proxy_count");

        sensors->AssigningTabletNodes = bundleProfiler.Gauge("/assigning_tablet_nodes");
        sensors->ReleasingTabletNodes = bundleProfiler.Gauge("/releasing_tablet_nodes");
        sensors->AssigningSpareNodes = bundleProfiler.Gauge("/assigning_spare_nodes");
        sensors->ReleasingSpareNodes = bundleProfiler.Gauge("/releasing_spare_nodes");

        sensors->InflightNodeAllocationCount = bundleProfiler.Gauge("/inflight_node_allocations_count");
        sensors->InflightNodeDeallocationCount = bundleProfiler.Gauge("/inflight_node_deallocations_count");
        sensors->InflightCellRemovalCount = bundleProfiler.Gauge("/inflight_cell_removal_count");

        sensors->InflightProxyAllocationCounter = bundleProfiler.Gauge("/inflight_proxy_allocation_counter");
        sensors->InflightProxyDeallocationCounter = bundleProfiler.Gauge("/inflight_proxy_deallocation_counter");

        sensors->OfflineNodeCount = bundleProfiler.Gauge("/offline_node_count");
        sensors->OfflineProxyCount = bundleProfiler.Gauge("/offline_proxy_count");
        sensors->DecommissionedNodeCount = bundleProfiler.Gauge("/decommissioned_node_count");
        sensors->MaintenanceRequestedNodeCount = bundleProfiler.Gauge("/maintenance_requested_node_count");

        sensors->NodeAllocationRequestAge = bundleProfiler.TimeGauge("/node_allocation_request_age");
        sensors->NodeDeallocationRequestAge = bundleProfiler.TimeGauge("/node_deallocation_request_age");
        sensors->RemovingCellsAge = bundleProfiler.TimeGauge("/removing_cells_age");

        sensors->ProxyAllocationRequestAge = bundleProfiler.TimeGauge("/proxy_allocation_request_age");
        sensors->ProxyDeallocationRequestAge = bundleProfiler.TimeGauge("/proxy_deallocation_request_age");
        sensors->BundleCellsDowntime = bundleProfiler.TimeGauge("/bundle_cells_downtime");

        BundleSensors_[bundleName] = sensors;
        return sensors;
    }

    TZoneSensorsPtr GetZoneSensors(const std::string& zoneName, const std::string& dataCenter)
    {
        std::pair key(zoneName, dataCenter);

        auto it = ZoneSensors_.find(key);
        if (it != ZoneSensors_.end()) {
            return it->second;
        }

        auto sensors = New<TZoneSensors>();
        sensors->Profiler = Profiler.WithPrefix("/resource")
            .WithTag("zone", zoneName)
            .WithTag("data_center", dataCenter);
        auto& zoneProfiler = sensors->Profiler;

        sensors->OfflineNodeCount = zoneProfiler.Gauge("/offline_node_count");
        sensors->OfflineNodeThreshold = zoneProfiler.Gauge("/offline_node_threshold");

        sensors->OfflineProxyCount = zoneProfiler.Gauge("/offline_proxy_count");
        sensors->OfflineProxyThreshold = zoneProfiler.Gauge("/offline_proxy_threshold");

        sensors->FreeSpareNodeCount = zoneProfiler.Gauge("/free_spare_node_count");
        sensors->ScheduledForMaintenanceSpareNodeCount = zoneProfiler.Gauge("/scheduled_for_maintenance_spare_node_count");
        sensors->ExternallyDecommissionedNodeCount = zoneProfiler.Gauge("/externally_decommissioned_node_count");
        sensors->FreeSpareProxyCount = zoneProfiler.Gauge("/free_spare_proxy_count");
        sensors->ScheduledForMaintenanceSpareProxyCount = zoneProfiler.Gauge("/scheduled_for_maintenance_spare_proxy_count");
        sensors->RequiredSpareNodeCount = zoneProfiler.Gauge("/required_spare_node_count");

        ZoneSensors_[key] = sensors;
        return sensors;
    }

    ITransactionPtr CreateTransaction() const
    {
        TTransactionStartOptions transactionOptions;
        auto attributes = CreateEphemeralAttributes();
        attributes->Set("title", "Bundle controller bundles scan");
        transactionOptions.Attributes = std::move(attributes);
        transactionOptions.Timeout = Config_->BundleScanTransactionTimeout;

        return WaitFor(Bootstrap_
            ->GetClient()
            ->StartTransaction(ETransactionType::Master, transactionOptions))
            .ValueOrThrow();
    }

    void OverrideTabletNodeRacksFromDataNodes(
        const ITransactionPtr& transaction,
        TIndexedEntries<TTabletNodeInfo>* tabletNodes)
    {
        auto dataNodes = CypressList<TDataNodeInfo>(transaction, DataNodesPath).Result;

        // host -> best data node for this host.
        // "Best" means: online preferred over offline; among equal states, latest last_seen_time wins.
        THashMap<std::string, TDataNodeInfoPtr> hostToBest;
        for (const auto& [_, dataNode] : dataNodes) {
            if (dataNode->Host.empty() || dataNode->Switch.empty()) {
                continue;
            }

            auto it = hostToBest.find(dataNode->Host);
            if (it == hostToBest.end()) {
                hostToBest.emplace(dataNode->Host, dataNode);
                continue;
            }

            const auto& current = it->second;
            bool currentOnline = current->State == InstanceStateOnline;
            bool candidateOnline = dataNode->State == InstanceStateOnline;

            if (candidateOnline > currentOnline ||
                (candidateOnline == currentOnline && dataNode->LastSeenTime > current->LastSeenTime))
            {
                it->second = dataNode;
            }
        }

        std::vector<std::string> nodesWithoutSwitch;
        for (auto& [nodeName, tabletNode] : *tabletNodes) {
            auto it = hostToBest.find(tabletNode->Host);
            if (it != hostToBest.end()) {
                tabletNode->Rack = it->second->Switch;
            } else {
                tabletNode->Rack = {};
                nodesWithoutSwitch.push_back(nodeName);
            }
        }

        if (!nodesWithoutSwitch.empty()) {
            RegisterAlert({
                .Id = "tablet_nodes_without_switch",
                .Description = Format(
                    "Some tablet nodes have no corresponding data node switch "
                    "(NodeCount: %v, ExampleNode: %v)",
                    nodesWithoutSwitch.size(),
                    nodesWithoutSwitch.front()),
            });
        }
    }

    TSchedulerInputState GetInputState(const ITransactionPtr& transaction)
    {
        TSchedulerInputState inputState{
            .Config = Config_,
            .DynamicConfig = GetDynamicConfig(),
        };

        auto loadStartTime = TInstant::Now();
        const auto& parseInvoker = Bootstrap_->GetClient()->GetConnection()->GetInvoker();

        auto zonesPath = GetZonesPath();
        auto zonesFuture = inputState.DynamicConfig->UseZoneDocuments
            ? CypressListWithValuesAsync<TZoneInfo>(transaction, zonesPath, parseInvoker)
                .AsUnique()
                .Apply(BIND([zonesPath] (TListWithValuesResult<TZoneInfo>&& zones) {
                    if (zones.Incomplete) {
                        THROW_ERROR_EXCEPTION("Cypress list received incomplete results")
                            .With("path", zonesPath);
                    }

                    return TListResult<TZoneInfo>{
                        .Result = std::move(zones.Entries),
                    };
                }))
            : CypressListAsync<TZoneInfo>(transaction, zonesPath, parseInvoker);
        auto bundlesFuture = CypressListAsync<TBundleInfo>(
            transaction,
            TabletCellBundlesPath,
            parseInvoker,
            /*timeout*/ std::nullopt,
            /*failOnError*/ false);
        auto bundleStatesFuture = CypressListAsync<TBundleControllerState>(
            transaction,
            GetBundlesStatePath(),
            parseInvoker);
        auto stuckAllocationsFuture = CypressListAsync<TStuckAllocation>(
            transaction,
            GetStuckAllocationsPath(),
            parseInvoker);
        auto tabletNodesFuture = CypressListAsync<TTabletNodeInfo>(transaction, TabletNodesPath, parseInvoker);
        auto tabletCellsFuture = CypressListAsync<TTabletCellInfo>(transaction, TabletCellsPath, parseInvoker);
        auto rpcProxiesFuture = CypressGetAsync<TRpcProxyInfo>(transaction, RpcProxiesPath, parseInvoker);
        auto systemAccountsFuture = CypressListAsync<TSystemAccount>(transaction, BundleSystemQuotasPath, parseInvoker);

        inputState.RootSystemAccount = GetRootSystemAccount(transaction);
        inputState.BundlesDynamicConfig = GetBundlesDynamicConfig(transaction);
        inputState.SysConfig = GetSystemConfig(transaction);

        inputState.Zones = WaitFor(zonesFuture).ValueOrThrow().Result;

        auto bundles = WaitFor(bundlesFuture).ValueOrThrow();
        inputState.Bundles = std::move(bundles.Result);

        inputState.BundleStates = WaitFor(bundleStatesFuture).ValueOrThrow().Result;

        try {
            inputState.StuckAllocations = WaitFor(stuckAllocationsFuture)
                .ValueOrThrow().Result;
        } catch (const TErrorException& ex) {
            if (!ex.Error().FindMatching(NYTree::EErrorCode::ResolveError)) {
                throw;
            }
        }

        inputState.TabletNodes = WaitFor(tabletNodesFuture).ValueOrThrow().Result;
        inputState.TabletCells = WaitFor(tabletCellsFuture).ValueOrThrow().Result;
        inputState.RpcProxies = WaitFor(rpcProxiesFuture).ValueOrThrow();
        inputState.SystemAccounts = WaitFor(systemAccountsFuture).ValueOrThrow().Result;

        for (const auto& [bundle, error] : bundles.UnparsedEntries) {
            inputState.BundleStates.erase(bundle);

            YT_TLOG_DEBUG("Error parsing bundle configuration")
                .With("Bundle", bundle)
                .With(error);

            RegisterAlert({
                .Id = "invalid_bundle_config",
                .BundleName = bundle,
                .Description = "Error parsing bundle configuration: " + error.GetMessage()});
        }

        if (inputState.DynamicConfig->UseDataNodeRacks) {
            OverrideTabletNodeRacksFromDataNodes(transaction, &inputState.TabletNodes);
        }

        inputState.AllocationRequests = LoadHulkRequests<TAllocationRequest>(
            transaction,
            {Config_->HulkAllocationsPath, Config_->HulkAllocationsHistoryPath},
            GetAliveAllocationsId(inputState),
            parseInvoker);

        inputState.DeallocationRequests = LoadHulkRequests<TDeallocationRequest>(
            transaction,
            {Config_->HulkDeallocationsPath, Config_->HulkDeallocationsHistoryPath},
            GetAliveDeallocationsId(inputState),
            parseInvoker);

        YT_TLOG_DEBUG("Bundle controller input state loaded")
            .With("ZoneCount", inputState.Zones.size())
            .With("BundleCount", inputState.Bundles.size())
            .With("BundleStateCount", inputState.BundleStates.size())
            .With("TabletNodeCount", inputState.TabletNodes.size())
            .With("TabletCellCount", inputState.TabletCells.size())
            .With("NodeAllocationRequestCount", inputState.AllocationRequests.size())
            .With("NodeDeallocationRequestCount", inputState.DeallocationRequests.size())
            .With("RpcProxyCount", inputState.RpcProxies.size())
            .With("SystemAccounts", inputState.SystemAccounts.size())
            .With("LoadTime", TInstant::Now() - loadStartTime);

        return inputState;
    }

    void DropJailedBundlesFromInputState(TSchedulerInputState* inputState) const
    {
        if (!Config_->SkipJailedBundles) {
            YT_TLOG_WARNING_UNLESS(BundleJail_.empty(), "Jailed bundles filtration explicitly turned off in config")
                .With("BundleJail", BundleJail_);
            return;
        }

        for (const auto& bundleName : BundleJail_) {
            inputState->Bundles.erase(bundleName);
            inputState->BundleStates.erase(bundleName);
        }

        YT_TLOG_DEBUG_UNLESS(BundleJail_.empty(), "Removed bundles from input state")
            .With("BundleJail", BundleJail_);
    }

    TChaosSchedulerInputState GetChaosInputState(ITransactionPtr& transaction, TForeignClientProvider* clientProvider) const
    {
        TChaosSchedulerInputState inputState{
            .Config = Config_,
        };

        inputState.TabletCellBundles = CypressList<TBundleInfo>(transaction, TabletCellBundlesPath).Result;
        inputState.SysConfig = GetSystemConfig(transaction);

        const auto& chaosConfig = Config_->ChaosConfig;
        const auto& dynamicConfig = GetDynamicConfig();

        for (const auto& cluster : chaosConfig->TabletCellClusters) {
            YT_TLOG_DEBUG("Loading tablet cell bundles for foreign cluster")
                .With("Cluster", cluster);

            auto foreignClient = clientProvider->Get(cluster);
            try {
                inputState.ForeignTabletCellBundles.emplace(cluster, CypressList<TBundleInfo>(
                    foreignClient,
                    TabletCellBundlesPath,
                    dynamicConfig->ForeignClusterRequestTimeout)
                    .Result);
            } catch (const TErrorException& ex) {
                if (ex.Error().FindMatching(NYT::EErrorCode::Timeout)) {
                    YT_TLOG_WARNING("Failed to load tablet cell bundles for foreign cluster, will ignore")
                        .With("Cluster", cluster)
                        .With(ex);
                    continue;
                }
                throw;
            }
        }

        for (const auto& cluster : chaosConfig->ChaosCellClusters) {
            YT_TLOG_DEBUG("Loading chaos cell bundles for foreign cluster")
                .With("Cluster", cluster);

            auto foreignClient = clientProvider->Get(cluster);
            try {
                inputState.ForeignChaosCellBundles.emplace(cluster, CypressList<TChaosBundleInfo>(
                    foreignClient,
                    ChaosCellBundlesPath,
                    dynamicConfig->ForeignClusterRequestTimeout)
                    .Result);
            } catch (const TErrorException& ex) {
                if (ex.Error().FindMatching(NYT::EErrorCode::Timeout)) {
                    YT_TLOG_WARNING("Failed to load chaos cell bundles for foreign cluster, will ignore")
                        .With("Cluster", cluster)
                        .With(ex);
                    continue;
                }
                throw;
            }
        }

        inputState.GlobalRegistry = CypressGetSingleNode<TGlobalCellRegistryPtr>(transaction, GlobalCellRegistryPath);

        return inputState;
    }

    template <class TEntryInfo>
    struct TListResult
    {
        TIndexedEntries<TEntryInfo> Result;
        std::vector<std::pair<std::string, TError>> UnparsedEntries;
    };

    template <class TEntryInfo>
    static TListNodeOptions MakeListNodeOptions()
    {
        TListNodeOptions options;
        options.MaxSize = DefaultMaxSize;

        auto attributeSet = New<TEntryInfo>()->GetRegisteredKeys();
        options.Attributes = std::vector(attributeSet.begin(), attributeSet.end());

        return options;
    }

    template <class TEntryInfo>
    static TGetNodeOptions MakeGetNodeOptions()
    {
        TGetNodeOptions options;
        options.MaxSize = DefaultMaxSize;

        auto attributeSet = New<TEntryInfo>()->GetRegisteredKeys();
        options.Attributes = std::vector(attributeSet.begin(), attributeSet.end());

        return options;
    }

    template <class TEntryInfo>
    static TListResult<TEntryInfo> ParseListNode(const TYPath& path, const TYsonString& yson, bool failOnError)
    {
        auto entryList = ConvertTo<IListNodePtr>(yson);

        if (entryList->Attributes().Get("incomplete", false)) {
            THROW_ERROR_EXCEPTION("Cypress list received incomplete results")
                .With("path", path);
        }

        TListResult<TEntryInfo> result;
        for (const auto& entry : entryList->GetChildren()) {
            if (entry->GetType() != ENodeType::String) {
                THROW_ERROR_EXCEPTION("Unexpected entry type")
                    .With("parent_path", path)
                    .With("expected_type", ENodeType::String)
                    .With("actual_type", entry->GetType());
            }
            const auto& name = entry->AsString()->GetValue();

            try {
                result.Result[name] = ConvertTo<TIntrusivePtr<TEntryInfo>>(&entry->Attributes());
            } catch (const std::exception& ex) {
                if (failOnError) {
                    throw;
                }

                result.UnparsedEntries.push_back({name, ex});
            }
        }

        return result;
    }

    template <class TEntryInfo>
    static TIndexedEntries<TEntryInfo> ParseMapNode(const TYPath& path, const TYsonString& yson)
    {
        auto entryMap = ConvertTo<IMapNodePtr>(yson);

        if (entryMap->Attributes().Get("incomplete", false)) {
            THROW_ERROR_EXCEPTION("Cypress get received incomplete results")
                .With("path", path);
        }

        TIndexedEntries<TEntryInfo> result;
        for (const auto& [name, entry] : entryMap->GetChildren()) {
            // Merging Cypress node attributes with node value.
            auto entryInfo = ConvertTo<TIntrusivePtr<TEntryInfo>>(&entry->Attributes());
            result[name] = UpdateYsonStruct(entryInfo, entry);
        }

        return result;
    }

    template <class TEntryInfo>
    static TListResult<TEntryInfo> CypressList(
        const IClientBasePtr& transaction,
        const TYPath& path,
        std::optional<TDuration> timeout = {},
        bool failOnError = true)
    {
        auto options = MakeListNodeOptions<TEntryInfo>();
        if (timeout) {
            options.Timeout = timeout;
        }

        auto yson = WaitFor(transaction->ListNode(path, options))
            .ValueOrThrow();
        return ParseListNode<TEntryInfo>(path, yson, failOnError);
    }

    template <class TEntryInfo>
    static TIndexedEntries<TEntryInfo> CypressGet(const ITransactionPtr& transaction, const TYPath& path)
    {
        auto yson = WaitFor(transaction->GetNode(path, MakeGetNodeOptions<TEntryInfo>()))
            .ValueOrThrow();
        return ParseMapNode<TEntryInfo>(path, yson);
    }

    template <class TEntryInfo>
    static TFuture<TListResult<TEntryInfo>> CypressListAsync(
        const IClientBasePtr& client,
        const TYPath& path,
        const IInvokerPtr& parseInvoker,
        std::optional<TDuration> timeout = {},
        bool failOnError = true)
    {
        auto options = MakeListNodeOptions<TEntryInfo>();
        if (timeout) {
            options.Timeout = timeout;
        }

        return client->ListNode(path, options).Apply(
            BIND([path, failOnError] (const TYsonString& yson) {
                return ParseListNode<TEntryInfo>(path, yson, failOnError);
            }).AsyncVia(parseInvoker));
    }

    template <class TEntryInfo>
    static TFuture<TIndexedEntries<TEntryInfo>> CypressGetAsync(
        const ITransactionPtr& transaction,
        const TYPath& path,
        const IInvokerPtr& parseInvoker)
    {
        return transaction->GetNode(path, MakeGetNodeOptions<TEntryInfo>()).Apply(
            BIND([path] (const TYsonString& yson) {
                return ParseMapNode<TEntryInfo>(path, yson);
            }).AsyncVia(parseInvoker));
    }

    template <class TEntryInfo>
    struct TListWithValuesResult
    {
        TIndexedEntries<TEntryInfo> Entries;
        bool Incomplete = false;
    };

    template <class TEntryInfo>
    static TFuture<TListWithValuesResult<TEntryInfo>> CypressListWithValuesAsync(
        const IClientBasePtr& client,
        const TYPath& path,
        const IInvokerPtr& parseInvoker)
    {
        TListNodeOptions options;
        options.ComplexityLimits.ResultSize = DefaultValueListMaxSize;
        options.Attributes = TAttributeFilter(std::vector<IAttributeDictionary::TKey>{ValueAttributeName});

        return client->ListNode(path, options).Apply(
            BIND([path] (const TYsonString& yson) {
                auto entryList = ConvertTo<IListNodePtr>(yson);

                TListWithValuesResult<TEntryInfo> result;
                result.Incomplete = entryList->Attributes().Get("incomplete", false);

                for (const auto& entry : entryList->GetChildren()) {
                    if (entry->GetType() != ENodeType::String) {
                        THROW_ERROR_EXCEPTION("Unexpected entry type")
                            .With("parent_path", path)
                            .With("expected_type", ENodeType::String)
                            .With("actual_type", entry->GetType());
                    }

                    const auto& key = entry->AsString()->GetValue();
                    auto value = entry->Attributes().FindYson(ValueAttributeName);
                    if (!value) {
                        THROW_ERROR_EXCEPTION("Entry value is missing in the Cypress list response")
                            .With("parent_path", path)
                            .With("key", key);
                    }

                    result.Entries[key] = ConvertTo<TIntrusivePtr<TEntryInfo>>(value);
                }

                return result;
            }).AsyncVia(parseInvoker));
    }

    template <class TEntryInfoPtr>
    static TEntryInfoPtr CypressGetSingleNode(const ITransactionPtr& transaction, const TYPath& path)
    {
        auto yson = WaitFor(transaction->GetNode(path))
            .ValueOrThrow();
        return ConvertTo<TEntryInfoPtr>(yson);
    }

    template <class TEntryValue>
    static void CypressSetSingleNode(
        const ITransactionPtr& transaction,
        const TYPath& path,
        TEntryValue value)
    {
        WaitFor(transaction->SetNode(path, ConvertToYsonString(value)))
            .ThrowOnError();
    }

    template <class TEntryInfo>
    static void CypressSet(
        const ITransactionPtr& transaction,
        const TYPath& basePath,
        const TIndexedEntries<TEntryInfo>& entries)
    {
        for (const auto& [name, entry] : entries) {
            CypressSet(transaction, basePath, name, entry);
        }
    }

    template <class TEntryInfoPtr>
    static void CypressSet(
        const ITransactionPtr& transaction,
        const TYPath& basePath,
        const std::string& name,
        const TEntryInfoPtr& entry)
    {
        auto path = Format("%v/%v", basePath, NYPath::ToYPathLiteral(name));

        TCreateNodeOptions createOptions;
        createOptions.IgnoreExisting = true;
        createOptions.Recursive = true;
        WaitFor(transaction->CreateNode(path, EObjectType::MapNode, createOptions))
            .ThrowOnError();

        TMultisetAttributesNodeOptions options;
        WaitFor(transaction->MultisetAttributesNode(
            path + "/@",
            ConvertTo<IMapNodePtr>(entry),
            options))
            .ThrowOnError();
    }

    static void CreateSystemAccount(
        const IClientBasePtr& client,
        const std::string& accountName)
    {
        TCreateObjectOptions createOptions;
        createOptions.Attributes = CreateEphemeralAttributes();
        createOptions.Attributes->Set("parent_name", "bundle_system_quotas");
        createOptions.Attributes->Set("name", accountName);

        WaitFor(client->CreateObject(EObjectType::Account, createOptions))
            .ThrowOnError();
    }

    static void CreateObject(
        EObjectType objectType,
        const IClientBasePtr& client,
        const NYTree::IAttributeDictionaryPtr& attributes)
    {
        TCreateObjectOptions createOptions;
        createOptions.Attributes = attributes;

        WaitFor(client->CreateObject(objectType, createOptions))
            .ThrowOnError();
    }

    template <class TEntryInfo>
    requires requires (TEntryInfo& entryInfo) {
        { entryInfo.BundleName } -> std::convertible_to<std::string>;
    }
    void CreateHulkRequests(
        const ITransactionPtr& transaction,
        const TYPath& basePath,
        const TIndexedEntries<TEntryInfo>& requests)
    {
        for (const auto& [requestId, requestBody] : requests) {
            auto path = Format("%v/%v", basePath, NYPath::ToYPathLiteral(requestId));

            TCreateNodeOptions createOptions;
            createOptions.Attributes = CreateEphemeralAttributes();
            createOptions.Attributes->Set("value", ConvertToYsonString(requestBody));
            createOptions.Recursive = true;
            auto result = WaitFor(transaction->CreateNode(path, EObjectType::Document, createOptions));
            MoveBundleToJailAndThrowOnError(result, requestBody->BundleName);
        }
    }

    template <class TEntryInfo>
    requires requires (TEntryInfo& entryInfo) {
        { entryInfo.BundleName } -> std::convertible_to<std::string>;
    }
    void ChangeHulkRequests(
        const ITransactionPtr& transaction,
        const TYPath& basePath,
        const TIndexedEntries<TEntryInfo>& requests)
    {
        for (const auto& [requestId, requestBody] : requests) {
            auto path = Format("%v/%v", basePath, NYPath::ToYPathLiteral(requestId));

            auto result = WaitFor(transaction->SetNode(path, ConvertToYsonString(requestBody)));
            MoveBundleToJailAndThrowOnError(result, requestBody->BundleName);
        }
    }

    void CompleteHulkRequests(
        const ITransactionPtr& transaction,
        const TYPath& basePath,
        const THashSet<TBundleMutation<std::string>>& requestIds)
    {
        for (const auto& requestId : requestIds) {
            auto path = Format("%v/%v", basePath, NYPath::ToYPathLiteral(requestId.Mutation));

            auto result = WaitFor(transaction->RemoveNode(path, {}));
            MoveBundleToJailAndThrowOnError(result, requestId.BundleName);
        }
    }

    template <class TAttribute>
    void SetInstanceAttributes(
        const IClientBasePtr& client,
        const TYPath& instanceBasePath,
        const std::string& attributeName,
        const THashMap<std::string, TAttribute>& attributes)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        for (const auto& [instanceName, attribute] : attributes) {
            auto path = Format("%v/%v/@%v",
                instanceBasePath,
                NYPath::ToYPathLiteral(instanceName),
                attributeName);

            callbacks.push_back(BIND([=] {
                return client->SetNode(path, ConvertToYsonString(attribute));
            }));
        }

        WaitFor(RunWithAllSucceededBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ThrowOnError();
    }

    template <class TAttribute>
    void SetInstanceAttributes(
        const IClientBasePtr& client,
        const TYPath& instanceBasePath,
        const std::string& attributeName,
        const THashMap<std::string, TBundleMutation<TAttribute>>& attributes)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& [instanceName, attribute] : attributes) {
            auto path = Format("%v/%v/@%v",
                instanceBasePath,
                NYPath::ToYPathLiteral(instanceName),
                attributeName);

            callbacks.push_back(BIND([=] {
                return client->SetNode(path, ConvertToYsonString(attribute.Mutation));
            }));
            bundleNames.push_back(attribute.BundleName);
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    template <class TAttribute>
    void SetBundleAttributes(
        const IClientBasePtr& client,
        const TYPath& bundleBasePath,
        const std::string& attributeName,
        const THashMap<std::string, TAttribute>& attributes)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& [bundleName, attribute] : attributes) {
            auto path = Format("%v/%v/@%v",
                bundleBasePath,
                NYPath::ToYPathLiteral(bundleName),
                attributeName);

            callbacks.push_back(BIND([=] {
                return client->SetNode(path, ConvertToYsonString(attribute));
            }));
            bundleNames.push_back(bundleName);
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    void RemoveInstanceAttributes(
        const ITransactionPtr& transaction,
        const TYPath& instanceBasePath,
        const std::string& attributeName,
        const THashSet<TBundleMutation<std::string>>& instances)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& instanceName : instances) {
            auto path = Format("%v/%v/@%v",
                instanceBasePath,
                NYPath::ToYPathLiteral(instanceName.Mutation),
                attributeName);

            YT_TLOG_DEBUG("Removing attribute")
                .With("Path", path);
            callbacks.push_back(BIND([=] {
                return transaction->RemoveNode(path);
            }));

            bundleNames.push_back(instanceName.BundleName);
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    template <class TAttribute>
    void SetNodeAttributes(
        const ITransactionPtr& transaction,
        const std::string& attributeName,
        const THashMap<std::string, TAttribute>& attributes)
    {
        SetInstanceAttributes(transaction, TabletNodesPath, attributeName, attributes);
    }

    void ApplyNodeMaintenance(
        EMaintenanceType maintenanceType,
        const THashMap<std::string, TBundleMutation<bool>>& changes,
        const THashMap<std::string, std::string>& comments)
    {
        const auto& client = Bootstrap_->GetClient();

        TMaintenanceFilter removeFilter;
        removeFilter.Type = maintenanceType;
        if (GetDynamicConfig()->RemoveMaintenanceRequestsOnlyByCurrentUser) {
            removeFilter.User = TMaintenanceFilter::TByUser::TMine{};
        } else {
            removeFilter.User = TMaintenanceFilter::TByUser::TAll{};
        }

        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& [nodeAddress, change] : changes) {
            if (change.Mutation) {
                auto comment = GetOrCrash(comments, nodeAddress);
                callbacks.push_back(BIND([=] {
                    return client->AddMaintenance(
                        EMaintenanceComponent::ClusterNode,
                        nodeAddress,
                        maintenanceType,
                        comment)
                        .AsVoid();
                }));
            } else {
                callbacks.push_back(BIND([=] {
                    return client->RemoveMaintenance(
                        EMaintenanceComponent::ClusterNode,
                        nodeAddress,
                        removeFilter)
                        .AsVoid();
                }));
            }

            bundleNames.push_back(change.BundleName);
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    template <class TAttribute>
    void SetProxyAttributes(
        const ITransactionPtr& transaction,
        const std::string& attributeName,
        const THashMap<std::string, TAttribute>& attributes)
    {
        SetInstanceAttributes(transaction, RpcProxiesPath, attributeName, attributes);
    }

    template <class TEntryInfo>
    static TIndexedEntries<TEntryInfo> LoadHulkRequests(
        const ITransactionPtr& transaction,
        const std::vector<TYPath>& basePaths,
        const std::vector<std::string>& requests,
        const IInvokerPtr& parseInvoker)
    {
        TIndexedEntries<TEntryInfo> results;
        using TEntryInfoPtr = TIntrusivePtr<TEntryInfo>;

        THashSet<std::string> pendingIds(requests.begin(), requests.end());
        if (pendingIds.empty()) {
            return results;
        }

        try {
            auto loadedRequests = WaitFor(CypressListWithValuesAsync<TEntryInfo>(transaction, basePaths.front(), parseInvoker))
                .ValueOrThrow();

            if (loadedRequests.Incomplete) {
                YT_TLOG_WARNING("Non-archived Hulk requests were cut off by the response size limit")
                    .With("Path", basePaths.front());
            }

            for (const auto& [requestId, request] : loadedRequests.Entries) {
                if (pendingIds.erase(requestId) > 0) {
                    results[requestId] = request;
                }
            }
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to load non-archived Hulk requests in bulk")
                .With("Path", basePaths.front())
                .With(ex);
        }

        for (const auto& requestId : pendingIds) {
            auto request = LoadHulkRequest<TEntryInfoPtr>(transaction, basePaths, requestId);
            if (request) {
                results[requestId] = request;
            }
        }
        return results;
    }

    template <class TEntryInfoPtr>
    static TEntryInfoPtr LoadHulkRequest(
        const ITransactionPtr& transaction,
        const std::vector<TYPath>& basePaths,
        const std::string& id)
    {
        for (const auto& basePath : basePaths) {
            auto path = Format("%v/%v", basePath, NYPath::ToYPathLiteral(id));

            if (!WaitFor(transaction->NodeExists(path)).ValueOrThrow()) {
                continue;
            }

            auto yson = WaitFor(transaction->GetNode(path))
                .ValueOrThrow();

            return ConvertTo<TEntryInfoPtr>(yson);
        }

        return {};
    }

    static TSystemAccountPtr GetRootSystemAccount(const ITransactionPtr& transaction)
    {
        auto path = Format("%v/@", BundleSystemQuotasPath);
        auto yson = WaitFor(transaction->GetNode(path))
            .ValueOrThrow();
        return ConvertTo<TSystemAccountPtr>(yson);
    }

    static TSysConfigPtr GetSystemConfig(const IClientBasePtr& client)
    {
        auto yson = WaitFor(client->GetNode("//sys/@"))
            .ValueOrThrow();
        return ConvertTo<TSysConfigPtr>(yson);
    }

    void SetRootSystemAccountLimits(const ITransactionPtr& transaction, const TAccountResourcesPtr& limits, const std::string& lastBundle)
    {
        if (!limits) {
            return;
        }

        auto path = Format("%v/@%v", BundleSystemQuotasPath, AccountAttributeResourceLimits);
        auto result = WaitFor(transaction->SetNode(path, ConvertToYsonString(limits)));
        MoveBundleToJailAndThrowOnError(result, lastBundle);
    }

    void CreateTabletCells(const ITransactionPtr& transaction, const THashMap<std::string, int>& cellsToCreate)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& [bundleName, cellCount] : cellsToCreate) {
            TCreateObjectOptions createOptions;
            createOptions.Attributes = CreateEphemeralAttributes();
            createOptions.Attributes->Set("tablet_cell_bundle", bundleName);

            for (int index = 0; index < cellCount; ++index) {
                callbacks.push_back(BIND([=] {
                    return transaction->CreateObject(EObjectType::TabletCell, createOptions).AsVoid();
                }));
                bundleNames.push_back(bundleName);
            }
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    void RemoveTabletCells(const ITransactionPtr& transaction, const std::vector<TBundleMutation<std::string>>& cellsToRemove)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        std::vector<std::string> bundleNames;
        for (const auto& cellId : cellsToRemove) {
            auto path = TYPath(Format("%v/%v", TabletCellsPath, cellId.Mutation));

            YT_TLOG_INFO("Removing tablet cell")
                .With("CellId", cellId.Mutation)
                .With("Path", path);

            callbacks.push_back(BIND([=] {
                return transaction->RemoveNode(path);
            }));
            bundleNames.push_back(cellId.BundleName);
        }

        auto results = WaitFor(CancelableRunWithBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();

        for (const auto& [result, bundleName] : Zip(results, bundleNames)) {
            MoveBundleToJailAndThrowOnError(result, bundleName);
        }
    }

    void RemoveInstanceCypressNode(const ITransactionPtr& transaction, const TYPath& basePath, const THashSet<std::string>& instancesToRemove)
    {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        for (const auto& instanceName : instancesToRemove) {
            auto path = Format("%v/%v", basePath, instanceName);
            callbacks.push_back(BIND([=] {
                return transaction->RemoveNode(path);
            }));
        }

        WaitFor(RunWithAllSucceededBoundedConcurrency(
            callbacks,
            GetDynamicConfig()->MaxConcurrentCypressWriteRequests))
            .ValueOrThrow();
    }

    static void SetBundlesDynamicConfig(
        const ITransactionPtr& transaction,
        const TBundlesDynamicConfig& config)
    {
        WaitFor(transaction->SetNode(TabletCellBundlesDynamicConfigPath, ConvertToYsonString(config)))
            .ThrowOnError();
    }

    static TBundlesDynamicConfig GetBundlesDynamicConfig(const ITransactionPtr& transaction)
    {
        bool exists = WaitFor(transaction->NodeExists(TabletCellBundlesDynamicConfigPath))
            .ValueOrThrow();

        if (!exists) {
            return {};
        }

        auto yson = WaitFor(transaction->GetNode(TabletCellBundlesDynamicConfigPath))
            .ValueOrThrow();

        return ConvertTo<TBundlesDynamicConfig>(yson);
    }

    bool IsLeader() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Bootstrap_->GetElectionManager()->IsLeader();
    }

    TYPath GetZonesPath() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Format("%v/zones", Config_->RootPath);
    }

    TYPath GetBundlesStatePath() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Format("%v/bundles_state", Config_->RootPath);
    }

    TYPath GetStuckAllocationsPath() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Format("%v/stuck_allocations", Config_->RootPath);
    }

    NYTree::IYPathServicePtr CreateOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IYPathService::FromProducer(BIND(&TBundleController::BuildOrchid, MakeStrong(this)))
            ->Via(Bootstrap_->GetControlInvoker());
    }

    void BuildOrchid(IYsonConsumer* consumer)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        bool isLeader = IsLeader();
        if (!OrchidSnapshot_ || OrchidSnapshotLeader_ != isLeader) {
            OrchidSnapshot_ = BuildYsonStringFluently()
                .BeginMap()
                    .Item("service").BeginMap()
                        .Item("leader").Value(isLeader)
                    .EndMap()
                    .Item("config").Value(Config_)
                    .Item("state").BeginMap()
                        .Item("bundles").Value(OrchidBundlesInfo_)
                        .Item("racks").Value(OrchidRacksInfo_)
                        .Item("iteration_count").Value(OrchidScanBundleCounter_)
                    .EndMap()
                .EndMap();
            OrchidSnapshotLeader_ = isLeader;
        }

        consumer->OnRaw(OrchidSnapshot_);
    }

    TBundleControllerDynamicConfigPtr GetDynamicConfig() const
    {
        return Bootstrap_->GetDynamicConfigManager()->GetConfig();
    }
};

////////////////////////////////////////////////////////////////////////////////

IBundleControllerPtr CreateBundleController(IBootstrap* bootstrap, TBundleControllerConfigPtr config)
{
    return New<TBundleController>(bootstrap, std::move(config));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellBalancer
