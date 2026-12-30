#include "gpu_manager.h"

#include "bootstrap.h"
#include "helpers.h"
#include "private.h"

#include <yt/yt/server/node/cluster_node/bootstrap.h>
#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/node/job_agent/job_resource_manager.h>

#include <yt/yt/server/lib/exec_node/config.h>
#include <yt/yt/server/lib/exec_node/gpu_helpers.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/chunk_client/data_source.h>

#include <yt/yt/ytlib/object_client/helpers.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/library/gpu/config.h>

#include <yt/yt/library/process/subprocess.h>

#include <yt/yt/core/logging/fluent_log.h>

#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <util/string/strip.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NClusterNode;
using namespace NApi;
using namespace NObjectClient;
using namespace NFileClient;
using namespace NChunkClient;
using namespace NJobAgent;
using namespace NGpu;
using namespace NYTree;
using namespace NCypressClient;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ExecNodeLogger;

////////////////////////////////////////////////////////////////////////////////

TGpuSlot::TGpuSlot(
    TGpuManagerPtr manager,
    int deviceIndex,
    std::string deviceName)
    : Manager_(std::move(manager))
    , DeviceIndex_(deviceIndex)
    , DeviceName_(std::move(deviceName))
{
    YT_VERIFY(Manager_);
}

std::string TGpuSlot::GetDeviceName() const
{
    return DeviceName_;
}

int TGpuSlot::GetDeviceIndex() const
{
    return DeviceIndex_;
}

void TGpuSlot::ResetState()
{ }

TGpuSlot::~TGpuSlot()
{
    Manager_->ReleaseGpuSlot(DeviceIndex_);
}

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TGpuStatistics& gpuStatistics, TStringBuf /*format*/)
{
    builder->AppendFormat(
        "{CumulativeUtilizationGpu: %v, CumulativeUtilizationMemory: %v, "
        "CumulativeMemory: %v, CumulativeMemoryMBSec: %v, "
        "MaxMemoryUsed: %v, CumulativeLoad: %v, CumulativeUtilizationPower: %v, CumulativePower: %v, "
        "CumulativeUtilizationClocksSM: %v, CumulativeSMClocks: %v, CumulativeSMUtilization: %v, CumulativeSMOccupancy: %v, "
        "NvlinkRxBytes: %v, NvlinkTxBytes: %v, PcieRxBytes: %v, PcieTxBytes: %v, "
        "CumulativeTensorActivity: %v, CumulativeDramActivity: %v, "
        "Slowdowns: %v, "
        "MaxStuckDuration: %v}",
        gpuStatistics.CumulativeUtilizationGpu,
        gpuStatistics.CumulativeUtilizationMemory,
        gpuStatistics.CumulativeMemory,
        gpuStatistics.CumulativeMemoryMBSec,
        gpuStatistics.MaxMemoryUsed,
        gpuStatistics.CumulativeLoad,
        gpuStatistics.CumulativeUtilizationPower,
        gpuStatistics.CumulativePower,
        gpuStatistics.CumulativeUtilizationClocksSM,
        gpuStatistics.CumulativeSMClocks,
        gpuStatistics.CumulativeSMUtilization,
        gpuStatistics.CumulativeSMOccupancy,
        gpuStatistics.NvlinkRxBytes,
        gpuStatistics.NvlinkTxBytes,
        gpuStatistics.PcieRxBytes,
        gpuStatistics.PcieTxBytes,
        gpuStatistics.CumulativeTensorActivity,
        gpuStatistics.CumulativeDramActivity,
        gpuStatistics.CumulativeSlowdowns,
        gpuStatistics.MaxStuckDuration);
}

////////////////////////////////////////////////////////////////////////////////

TGpuManager::TGpuManager(IBootstrap* bootstrap)
    : Bootstrap_(bootstrap)
    , StaticConfig_(Bootstrap_->GetConfig()->ExecNode->GpuManager)
    , DynamicConfig_(New<TGpuManagerDynamicConfig>())
    , HealthCheckExecutor_(New<TPeriodicExecutor>(
        Bootstrap_->GetJobInvoker(),
        BIND_NO_PROPAGATE(&TGpuManager::OnHealthCheck, MakeWeak(this)),
        DynamicConfig_.Acquire()->HealthCheckPeriod))
    , FetchDriverLayerExecutor_(New<TPeriodicExecutor>(
        Bootstrap_->GetJobInvoker(),
        BIND_NO_PROPAGATE(&TGpuManager::OnFetchDriverLayerInfo, MakeWeak(this)),
        DynamicConfig_.Acquire()->DriverLayerFetching))
    , RdmaDeviceInfoUpdateExecutor_(New<TPeriodicExecutor>(
        Bootstrap_->GetJobInvoker(),
        BIND_NO_PROPAGATE(&TGpuManager::OnRdmaDeviceInfoUpdate, MakeWeak(this)),
        DynamicConfig_.Acquire()->RdmaDeviceInfoUpdatePeriod))
    , TestGpuInfoUpdateExecutor_(New<TPeriodicExecutor>(
        Bootstrap_->GetJobInvoker(),
        BIND_NO_PROPAGATE(&TGpuManager::OnTestGpuInfoUpdate, MakeWeak(this)),
        StaticConfig_->Testing->TestGpuInfoUpdatePeriod))
    , GpuInfoProvider_(CreateGpuInfoProvider(StaticConfig_->GpuInfoProvider))
{ }

void TGpuManager::Start()
{
    YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetJobInvoker(), JobThread);

    if (!StaticConfig_->Enable) {
        return;
    }

    if (StaticConfig_->GpuFlavor != EGpuFlavor::Nvidia) {
        if (!ShouldDiscoverNewGpuDevices()) {
            YT_TLOG_FATAL("Non-Nvidia GPU flavor does not support disabled 'use_gpu_info_provider_for_device_discovery'")
                .With("GpuFlavor", StaticConfig_->GpuFlavor)
                .With("StaticConfigUseGpuInfoProviderForDeviceDiscovery", StaticConfig_->UseGpuInfoProviderForDeviceDiscovery)
                .With("DynamicConfigUseGpuInfoProviderForDeviceDiscovery", DynamicConfig_.Acquire()->UseGpuInfoProviderForDeviceDiscovery);
        }
    }

    std::vector<TGpuInfo> gpuInfos;
    bool shouldInitializeLayers;

    if (StaticConfig_->Testing->TestResource) {
        for (int index = 0; index < StaticConfig_->Testing->TestGpuCount; ++index) {
            gpuInfos.push_back(TGpuInfo{.Index = index, .Name = Format("/dev/nvidia%v", index)});
        }
        shouldInitializeLayers = StaticConfig_->Testing->TestLayers;
    } else if (ShouldDiscoverNewGpuDevices()) {
        try {
            gpuInfos = GpuInfoProvider_.Acquire()->GetGpuInfos(GetHealthCheckTimeout());
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            gpuInfos = {};
        }
        shouldInitializeLayers = !gpuInfos.empty();
    } else {
        try {
            auto descriptors = ListNvidiaGpuDevices();
            for (const auto& descriptor : descriptors) {
                gpuInfos.push_back(TGpuInfo{.Index = descriptor.DeviceIndex, .Name = descriptor.DeviceName});
            }
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            gpuInfos = {};
        }
        shouldInitializeLayers = !gpuInfos.empty();
    }

    if (StaticConfig_->GpuFlavor == EGpuFlavor::Nvidia && shouldInitializeLayers) {
        try {
            DriverVersionString_ = StaticConfig_->DriverVersion ? *StaticConfig_->DriverVersion : GetNvidiaGpuDriverVersionString();
        } catch (const std::exception& ex) {
            YT_TLOG_FATAL("Cannot determine GPU driver version")
                .With(ex);
        }
    } else {
        DriverVersionString_ = StaticConfig_->DriverVersion.value_or(GetDummyGpuDriverVersionString());
    }

    if (DriverVersionString_ != GetDummyGpuDriverVersionString()) {
        GpuManagerProfiler()
            .WithRequiredTag("version", DriverVersionString_)
            .AddFuncGauge("/driver_version", MakeStrong(this), [] { return 1.0; });
    }

    if (StaticConfig_->GpuFlavor == EGpuFlavor::Nvidia && StaticConfig_->DriverLayerDirectoryPath) {
        DriverLayerPath_ = *StaticConfig_->DriverLayerDirectoryPath + "/" + DriverVersionString_;

        YT_TLOG_INFO("GPU driver layer specified")
            .With("Path", DriverLayerPath_)
            .With("Version", DriverVersionString_);

        if (shouldInitializeLayers) {
            FetchDriverLayerExecutor_->Start();
        } else {
            Bootstrap_->GetJobInvoker()->Invoke(BIND(&TGpuManager::OnFetchDriverLayerInfo, MakeWeak(this)));
        }
    } else {
        YT_TLOG_INFO("No GPU driver layer directory specified");
    }

    // NB(severovv): Late discovery from an initially empty device set is unsupported; GPU support stays disabled until restart.
    if (gpuInfos.empty()) {
        return;
    }

    HasGpuDevices_ = true;

    {
        auto guard = Guard(SpinLock_);

        auto now = TInstant::Now();
        for (auto& info : gpuInfos) {
            GpuDevices_.emplace_back(info.Name, info.Index);
            ++GpuDeviceCount_;
            InsertOrCrash(GpuDeviceIndices_, info.Index);
            FreeSlots_.emplace_back(info.Index);

            info.UpdateTime = now;
            EmplaceOrCrash(HealthyGpuInfoMap_, info.Index, info);
        }
    }

    if (!StaticConfig_->Testing->TestResource) {
        HealthCheckExecutor_->Start();
    } else {
        TestGpuInfoUpdateExecutor_->Start();
    }

    FirstRdmaPollFinished_ = RdmaDeviceInfoUpdateExecutor_->StartAndGetFirstExecutedEvent();

    Bootstrap_->SubscribePopulateAlerts(
        BIND_NO_PROPAGATE(&TGpuManager::PopulateAlerts, MakeStrong(this)));
}

void TGpuManager::OnDynamicConfigChanged(
    const TGpuManagerDynamicConfigPtr& /*oldNodeConfig*/,
    const TGpuManagerDynamicConfigPtr& newConfig)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_ASSERT(newConfig);

    HealthCheckExecutor_->SetPeriod(newConfig->HealthCheckPeriod);
    RdmaDeviceInfoUpdateExecutor_->SetPeriod(newConfig->RdmaDeviceInfoUpdatePeriod);
    FetchDriverLayerExecutor_->SetOptions(newConfig->DriverLayerFetching);
    if (newConfig->GpuInfoProvider) {
        // XXX(ignat): avoid this hack.
        auto nvManagerDynamicConfig = newConfig->GpuInfoProvider.TryGetConcrete<EGpuInfoProviderType::NvGpuManager>();
        auto nvManagerStaticConfig = StaticConfig_->GpuInfoProvider.TryGetConcrete<EGpuInfoProviderType::NvGpuManager>();
        if (nvManagerStaticConfig && nvManagerDynamicConfig && !nvManagerDynamicConfig->DevicesCgroupPath) {
            nvManagerDynamicConfig->DevicesCgroupPath = nvManagerStaticConfig->DevicesCgroupPath;
        }
        GpuInfoProvider_.Store(CreateGpuInfoProvider(newConfig->GpuInfoProvider));
    } else {
        GpuInfoProvider_.Store(CreateGpuInfoProvider(StaticConfig_->GpuInfoProvider));
    }

    DynamicConfig_.Store(std::move(newConfig));
}

bool TGpuManager::ShouldTestResource() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_->Testing->TestResource;
}

bool TGpuManager::ShouldTestExtraGpuCheckCommandFailure() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_->Testing->TestExtraGpuCheckCommandFailure;
}

bool TGpuManager::ShouldTestLayers() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_->Testing->TestLayers;
}

bool TGpuManager::ShouldTestSetupCommands() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_->Testing->TestSetupCommands;
}

EGpuFlavor TGpuManager::GetGpuFlavor() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_->GpuFlavor;
}

TDuration TGpuManager::GetHealthCheckTimeout() const
{
    return DynamicConfig_.Acquire()->HealthCheckTimeout;
}

TDuration TGpuManager::GetHealthCheckFailureBackoff() const
{
    return DynamicConfig_.Acquire()->HealthCheckFailureBackoff;
}

THashMap<std::string, std::string> TGpuManager::GetCudaToolkitMinDriverVersion() const
{
    return DynamicConfig_.Acquire()->CudaToolkitMinDriverVersion;
}

void TGpuManager::OnHealthCheck()
{
    YT_ASSERT_THREAD_AFFINITY(JobThread);

    if (TInstant::Now() < BannedDeadline_) {
        return;
    }

    try {
        auto gpuInfos = GpuInfoProvider_.Acquire()->GetGpuInfos(GetHealthCheckTimeout());

        THashSet<int> deviceIndices;
        deviceIndices.reserve(size(gpuInfos));
        for (const auto& info : gpuInfos) {
            deviceIndices.insert(info.Index);
        }

        std::vector<int> freeDeviceIndices;
        std::vector<int> unknownDeviceIndices;

        YT_TLOG_DEBUG("Updating healthy GPU devices")
            .With("DeviceIndices", deviceIndices);

        {
            auto guard = Guard(SpinLock_);

            auto now = TInstant::Now();

            std::vector<int> deviceIndicesToAdd;
            std::vector<int> deviceIndicesToRemove;
            for (const auto& [index, _] : HealthyGpuInfoMap_) {
                if (!deviceIndices.contains(index)) {
                    deviceIndicesToRemove.push_back(index);
                    LostGpuDeviceIndices_.insert(index);
                }
            }

            for (int deviceIndex : deviceIndices) {
                if (LostGpuDeviceIndices_.contains(deviceIndex)) {
                    deviceIndicesToAdd.push_back(deviceIndex);
                }
            }

            for (int deviceIndex : deviceIndicesToRemove) {
                EraseOrCrash(HealthyGpuInfoMap_, deviceIndex);
            }

            std::vector<int> newFreeSlotIndices;
            for (int deviceIndex : deviceIndicesToAdd) {
                if (!AcquiredGpuDeviceIndices_.contains(deviceIndex)) {
                    newFreeSlotIndices.emplace_back(deviceIndex);
                }
                EraseOrCrash(LostGpuDeviceIndices_, deviceIndex);
            }

            for (auto& gpuInfo : gpuInfos) {
                bool unknownDevice = !GpuDeviceIndices_.contains(gpuInfo.Index);
                if (unknownDevice) {
                    if (!ShouldDiscoverNewGpuDevices()) {
                        YT_TLOG_WARNING("Found unknown GPU device")
                            .With("DeviceIndex", gpuInfo.Index);
                        unknownDeviceIndices.push_back(gpuInfo.Index);
                        continue;
                    }

                    GpuDevices_.emplace_back(gpuInfo.Name, gpuInfo.Index);
                    ++GpuDeviceCount_;
                    GpuDeviceIndices_.insert(gpuInfo.Index);
                    newFreeSlotIndices.emplace_back(gpuInfo.Index);
                    YT_TLOG_INFO("Discovered new GPU device")
                        .With("DeviceIndex", gpuInfo.Index)
                        .With("DeviceName", gpuInfo.Name);
                }

                gpuInfo.UpdateTime = now;
                HealthyGpuInfoMap_[gpuInfo.Index] = gpuInfo;
            }

            for (auto index : FreeSlots_) {
                if (!HealthyGpuInfoMap_.contains(index)) {
                    YT_TLOG_WARNING("Found lost GPU device")
                        .With("DeviceIndex", index);
                } else {
                    freeDeviceIndices.push_back(index);
                    newFreeSlotIndices.emplace_back(std::move(index));
                }
            }

            if (size(newFreeSlotIndices) > size(FreeSlots_)) {
                Bootstrap_->GetJobResourceManager()->OnResourceAvailabilityChanged();
            }

            FreeSlots_ = std::move(newFreeSlotIndices);

            std::vector<TError> newAlerts;
            for (auto index : LostGpuDeviceIndices_) {
                newAlerts.push_back(TError("GPU device %v is lost", index));
            }

            Enabled_ = true;
            Error_ = TError();
            Alerts_ = newAlerts;
        }

        std::sort(freeDeviceIndices.begin(), freeDeviceIndices.end());

        YT_TLOG_DEBUG("List of healthy GPU devices updated")
            .With("HealthyDeviceIndices", deviceIndices)
            .With("FreeDeviceIndices", freeDeviceIndices)
            .With("UnknownDeviceIndices", unknownDeviceIndices)
            .With("AcquiredDeviceIndices", AcquiredGpuDeviceIndices_)
            .With("LostDeviceIndices", LostGpuDeviceIndices_);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to get healthy GPU devices")
            .With(ex);
        BannedDeadline_ = TInstant::Now() + GetHealthCheckFailureBackoff();

        {
            auto guard = Guard(SpinLock_);
            Enabled_ = false;
            Error_ = TError("All GPU devices are disabled")
                .With(ex);
        }
    }
}

bool TGpuManager::ShouldDiscoverNewGpuDevices() const
{
    auto dynamicConfig = DynamicConfig_.Acquire();
    return dynamicConfig->UseGpuInfoProviderForDeviceDiscovery.value_or(
        StaticConfig_->UseGpuInfoProviderForDeviceDiscovery);
}

void TGpuManager::OnFetchDriverLayerInfo()
{
    YT_ASSERT_THREAD_AFFINITY(JobThread);

    try {
        auto fetchedArtifactKey = FetchLayerArtifactKeyIfRevisionChanged(
            DriverLayerPath_,
            DriverLayerRevision_,
            Bootstrap_->GetExecNodeBootstrap(),
            Logger());

        if (fetchedArtifactKey.ContentRevision != DriverLayerRevision_) {
            YT_VERIFY(fetchedArtifactKey.ArtifactKey);
            auto guard = Guard(SpinLock_);
            DriverLayerRevision_ = fetchedArtifactKey.ContentRevision;
            DriverLayerKey_ = std::move(*fetchedArtifactKey.ArtifactKey);
        }
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Failed to fetch GPU layer")
            .With(ex);
    }
}

void TGpuManager::OnRdmaDeviceInfoUpdate()
{
    YT_ASSERT_THREAD_AFFINITY(JobThread);

    std::vector<TRdmaDeviceInfo> rdmaDevices;
    try {
        auto timeout = DynamicConfig_.Acquire()->RdmaDeviceInfoUpdateTimeout;
        rdmaDevices = GpuInfoProvider_.Acquire()->GetRdmaDeviceInfos(timeout);
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Failed to fetch RDMA device infos")
            .With(ex);
        return;
    }

    auto guard = Guard(SpinLock_);
    std::swap(RdmaDevices_, rdmaDevices);
}

void TGpuManager::OnTestGpuInfoUpdate()
{
    auto now = TInstant::Now();

    auto guard = Guard(SpinLock_);

    for (auto& [_, gpuInfo] : HealthyGpuInfoMap_) {
        gpuInfo.UtilizationGpuRate = StaticConfig_->Testing->TestUtilizationGpuRate;
        gpuInfo.UpdateTime = now;
    }
}

bool TGpuManager::IsDriverLayerMissing() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return DriverLayerPath_ && !DriverLayerKey_;
}

int TGpuManager::GetTotalGpuCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return !Enabled_ || IsDriverLayerMissing() ? 0 : std::ssize(HealthyGpuInfoMap_);
}

int TGpuManager::GetFreeGpuCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return !Enabled_ || IsDriverLayerMissing() ? 0 : std::ssize(FreeSlots_);
}

int TGpuManager::GetUsedGpuCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return !Enabled_ || IsDriverLayerMissing() ? 0 : (std::ssize(HealthyGpuInfoMap_) - std::ssize(FreeSlots_));
}

bool TGpuManager::HasGpuDevices() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return HasGpuDevices_;
}

THashMap<int, TGpuInfo> TGpuManager::GetGpuInfoMap() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return HealthyGpuInfoMap_;
}

std::vector<TGpuDeviceDescriptor> TGpuManager::GetGpuDevices() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return GpuDevices_;
}

int TGpuManager::GetGpuDeviceCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GpuDeviceCount_;
}

std::vector<TRdmaDeviceInfo> TGpuManager::GetRdmaDevices() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return RdmaDevices_;
}

void TGpuManager::ReleaseGpuSlot(int deviceIndex)
{
    YT_TLOG_DEBUG("Released GPU slot")
        .With("DeviceIndex", deviceIndex);

    auto guard = Guard(SpinLock_);

    if (AcquiredGpuDeviceIndices_.erase(deviceIndex) > 0) {
        if (!HealthyGpuInfoMap_.contains(deviceIndex)) {
            LostGpuDeviceIndices_.insert(deviceIndex);
            YT_TLOG_WARNING("Found lost GPU device")
                .With("DeviceIndex", deviceIndex);
        } else {
            FreeSlots_.push_back(deviceIndex);
        }
    }
}

NYTree::IYPathServicePtr TGpuManager::GetOrchidService() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return IYPathService::FromProducer(BIND_NO_PROPAGATE(
        &TGpuManager::BuildOrchid,
        MakeStrong(this)));
}

void TGpuManager::BuildOrchid(NYson::IYsonConsumer* consumer) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto networkPriority = CurrentNetworkPriority_.load(std::memory_order::relaxed);
    BuildYsonFluently(consumer).BeginMap()
        .Item("gpu_infos").Value(GetGpuInfoMap())
        .Item("rdma_devices").Value(GetRdmaDevices())
        .Item("current_network_priority").Value(networkPriority)
    .EndMap();
}

TErrorOr<TGpuSlotPtr> TGpuManager::AcquireGpuSlot()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);

    if (FreeSlots_.empty()) {
        return TError("Cannot find an empty GPU slot");
    }

    auto deviceIndex = FreeSlots_.back();
    FreeSlots_.pop_back();

    InsertOrCrash(AcquiredGpuDeviceIndices_, deviceIndex);

    const auto& deviceName = GetOrCrash(HealthyGpuInfoMap_, deviceIndex).Name;

    YT_TLOG_DEBUG("Acquired GPU slot")
        .With("DeviceIndex", deviceIndex);
    return New<TGpuSlot>(MakeStrong(this), deviceIndex, deviceName);
}

TErrorOr<std::vector<TGpuSlotPtr>> TGpuManager::AcquireGpuSlots(int slotCount)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);

    if (std::ssize(FreeSlots_) < slotCount) {
        return TError("Cannot find enough empty GPU slots")
            .With("free_slot_count", std::ssize(FreeSlots_))
            .With("required_slot_count", slotCount);
    }

    // TODO(ignat): use actual topology of GPU-s.
    // nvidia-smi topo -p2p r
    int levelCount = 4;
    int maxLevelIndex = levelCount - 1;

    // NB: Std::map used to make the behaviour deterministic.
    std::vector<std::map<int, std::vector<int>>> freeDeviceIndexPerLevelPerGroup(levelCount);
    for (auto index : FreeSlots_) {
        YT_VERIFY(index < (1 << maxLevelIndex));
        for (int levelIndex = 0; levelIndex < levelCount; ++levelIndex) {
            int groupIndex = index / (1 << levelIndex);
            freeDeviceIndexPerLevelPerGroup[levelIndex][groupIndex].push_back(index);
        }
    }

    THashSet<int> resultDeviceIndices;
    bool found = false;
    for (int levelIndex = 0; levelIndex < levelCount && !found; ++levelIndex) {
        for (const auto& [_, slots] : freeDeviceIndexPerLevelPerGroup[levelIndex]) {
            if (std::ssize(slots) >= slotCount) {
                found = true;
                for (int index = 0; index < slotCount; ++index) {
                    YT_VERIFY(resultDeviceIndices.insert(slots[index]).second);
                }
                break;
            }
        }
    }

    YT_VERIFY(found);
    YT_VERIFY(std::ssize(resultDeviceIndices) == slotCount);

    YT_TLOG_DEBUG("Acquired GPU slots")
        .With("DeviceIndices", resultDeviceIndices);

    std::vector<TGpuSlotPtr> resultSlots;
    std::vector<int> remainingSlotIndices;
    for (auto index : FreeSlots_) {
        if (resultDeviceIndices.contains(index)) {
            const auto& deviceName = GetOrCrash(HealthyGpuInfoMap_, index).Name;
            resultSlots.push_back(New<TGpuSlot>(MakeStrong(this), index, deviceName));
        } else {
            remainingSlotIndices.push_back(index);
        }
    }

    for (auto deviceIndex : resultDeviceIndices) {
        InsertOrCrash(AcquiredGpuDeviceIndices_, deviceIndex);
    }

    swap(FreeSlots_, remainingSlotIndices);

    return resultSlots;
}

std::vector<TShellCommandConfigPtr> TGpuManager::GetSetupCommands()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto dynamicConfig = DynamicConfig_.Acquire();
    if (dynamicConfig->JobSetupCommand) {
        return {*dynamicConfig->JobSetupCommand};
    }

    return {};
}

std::vector<TArtifactKey> TGpuManager::GetToppingLayers()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    if (DriverLayerKey_) {
        return {
            *DriverLayerKey_
        };
    } else if (DriverLayerPath_) {
        THROW_ERROR_EXCEPTION(NExecNode::EErrorCode::GpuLayerNotFetched, "GPU layer is not fetched yet");
    } else {
        return {};
    }
}

void TGpuManager::VerifyCudaToolkitDriverVersion(const std::string& toolkitVersion)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto cudaToolkitMinDriverVersion = GetCudaToolkitMinDriverVersion();
    auto it = cudaToolkitMinDriverVersion.find(toolkitVersion);
    if (it == cudaToolkitMinDriverVersion.end()) {
        THROW_ERROR_EXCEPTION("Unknown CUDA toolkit version %v", toolkitVersion);
    }

    const auto& minVersionString = it->second;
    auto minVersion = TGpuDriverVersion::FromString(minVersionString);

    auto actualVersion = TGpuDriverVersion::FromString(DriverVersionString_);

    if (actualVersion < minVersion) {
        THROW_ERROR_EXCEPTION(
            "Unsupported GPU driver version for CUDA toolkit %v: required %v, actual %v",
            toolkitVersion,
            minVersionString,
            DriverVersionString_);
    }
}

void TGpuManager::PopulateAlerts(std::vector<TError>* alerts) const
{
    auto guard = Guard(SpinLock_);

    if (!Error_.IsOK()) {
        alerts->push_back(Error_);
    }

    for (const auto& alert : Alerts_) {
        alerts->push_back(alert);
    }
}

void TGpuManager::ApplyNetworkPriority(std::optional<TNetworkPriority> networkPriority)
{
    YT_ASSERT_THREAD_AFFINITY(JobThread);

    auto config = DynamicConfig_.Acquire();
    if (!config->EnableNetworkServiceLevel) {
        YT_TLOG_DEBUG("Tuning of network service level is disabled");
        return;
    }

    const bool testResource = StaticConfig_->Testing->TestResource;
    if (!testResource && FirstRdmaPollFinished_ && !FirstRdmaPollFinished_.IsSet()) {
        WaitUntilSet(
            FirstRdmaPollFinished_,
            TWaitOptions{.AlwaysYieldFiber = false}.WithTimeout(config->ApplyNetworkServiceLevelTimeout));
    }

    // The allocating GPU policy assigns nonzero SL only to full-host allocations,
    // which reserve all GPUs on the node for one job at a time.
    auto newNetworkPriority = networkPriority.value_or(DefaultNetworkPriority);
    auto currentNetworkPriority = CurrentNetworkPriority_.load(std::memory_order::relaxed);

    YT_TLOG_DEBUG("Applying network priority")
        .With("Old", currentNetworkPriority)
        .With("New", networkPriority);

    if (newNetworkPriority == currentNetworkPriority) {
        return;
    }
    // TODO(renadeen): Move this to testing GPU provider.
    if (testResource) {
        NLogging::LogStructuredEventFluently(Logger(), NLogging::ELogLevel::Info)
            .Item("event_type").Value("apply_network_priority_in_test")
            .Item("network_priority").Value(newNetworkPriority);
        CurrentNetworkPriority_.store(newNetworkPriority, std::memory_order::relaxed);
        return;
    }

    std::vector<std::string> rdmaDeviceIds;
    {
        auto guard = Guard(SpinLock_);
        rdmaDeviceIds.reserve(RdmaDevices_.size());
        for (const auto& device : RdmaDevices_) {
            rdmaDeviceIds.push_back(device.DeviceId);
        }
    }
    if (rdmaDeviceIds.empty()) {
        return;
    }

    // The provider may apply the new priority even if the request times out.
    CurrentNetworkPriority_.store(std::nullopt, std::memory_order::relaxed);
    try {
        GpuInfoProvider_.Acquire()->ApplyNetworkServiceLevel(
            std::move(rdmaDeviceIds),
            newNetworkPriority,
            config->ApplyNetworkServiceLevelTimeout);
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Failed to apply network priority")
            .With(ex);
        return;
    }

    CurrentNetworkPriority_.store(newNetworkPriority, std::memory_order::relaxed);
}

std::vector<std::string> TGpuManager::GetRequiredHostPaths() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GpuInfoProvider_.Acquire()->GetRequiredHostPaths();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
