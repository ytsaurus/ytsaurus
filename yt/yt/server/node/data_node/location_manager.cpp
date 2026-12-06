#include "location_manager.h"

#include "bootstrap.h"
#include "private.h"
#include "chunk_store.h"
#include "config.h"

#include <yt/yt/server/lib/misc/restart_manager.h>

#include <yt/yt/library/disk_manager/disk_info_provider.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/yt/system/atomic_object.h>

#include <library/cpp/yt/string/string.h>

#include <algorithm>

namespace NYT::NDataNode {

using namespace NClusterNode;
using namespace NConcurrency;
using namespace NDiskManager;
using namespace NFS;
using namespace NProfiling;
using namespace NYTree;
using namespace NYson;
using namespace NServer;
using namespace NNode;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = DataNodeLogger;

////////////////////////////////////////////////////////////////////////////////

TLocationManager::TLocationManager(
    IBootstrap* bootstrap,
    TChunkStorePtr chunkStore,
    IInvokerPtr controlInvoker,
    IDiskInfoProviderPtr diskInfoProvider)
    : DiskInfoProvider_(std::move(diskInfoProvider))
    , ChunkStore_(std::move(chunkStore))
    , ControlInvoker_(std::move(controlInvoker))
    , Bootstrap_(bootstrap)
    , OrchidService_(CreateOrchidService())
{
    bootstrap->SubscribePopulateAlerts(
        BIND(&TLocationManager::PopulateAlerts, MakeWeak(this)));
}

TFuture<void> TLocationManager::FailDiskByName(
    const std::string& diskName,
    const TError& error)
{
    if (!DiskInfoProvider_) {
        return MakeFuture<void>(TError("Cannot fail disk: hotswap is not configured"));
    }
    return DiskInfoProvider_->GetYTDiskInfos()
        .Apply(BIND([=, this, this_ = MakeStrong(this)] (const std::vector<TDiskInfo>& diskInfos) {
            for (const auto& diskInfo : diskInfos) {
                if (diskInfo.DeviceName == diskName &&
                    diskInfo.State == NDiskManager::EDiskState::OK)
                {
                    // Try to fail not accessible disk.
                    return DiskInfoProvider_->FailDisk(
                        diskInfo,
                        error.GetMessage())
                        .Apply(BIND([=] (const TError& result) {
                            if (!result.IsOK()) {
                                YT_TLOG_INFO("Error marking the disk as failed")
                                    .With("DiskName", diskInfo.DeviceName)
                                    .With(result);
                            }
                        }));
                }
            }

            return OKFuture;
        }));
}

void TLocationManager::PopulateAlerts(std::vector<TError>* alerts)
{
    for (auto alert : DiskFailedAlerts_.Load()) {
        if (!alert.IsOK()) {
            alerts->push_back(std::move(alert));
        }
    }

    for (auto alert : DiskWaitingReplacementAlerts_.Load()) {
        if (!alert.IsOK()) {
            alerts->push_back(std::move(alert));
        }
    }
}

void TLocationManager::SetFailedDiskAlerts(std::vector<TError> alerts)
{
    DiskFailedAlerts_.Store(alerts);
}

void TLocationManager::SetWaitingReplacementDiskAlerts(std::vector<TError> alerts)
{
    DiskWaitingReplacementAlerts_.Store(alerts);
}

void TLocationManager::SetFailedUnlinkedDiskIds(std::vector<std::string> diskIds)
{
    FailedUnlinkedDiskIds_.Store(std::move(diskIds));
}

std::vector<TLocationLivenessInfo> TLocationManager::MapLocationToLivenessInfo(
    const std::vector<TDiskInfo>& disks)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    THashMap<std::string, TDiskInfo> diskNameToDisk;
    THashSet<std::string> failedDisks;

    for (const auto& disk : disks) {
        if (DiskInfoProvider_ && !DiskInfoProvider_->IsDiskInScope(disk)) {
            continue;
        }

        diskNameToDisk.emplace(disk.DeviceName, disk);
        if (disk.State == NDiskManager::EDiskState::Failed) {
            failedDisks.insert(disk.DeviceName);
        }
    }

    std::vector<TLocationLivenessInfo> locationLivenessInfos;
    const auto& locations = ChunkStore_->Locations();
    locationLivenessInfos.reserve(locations.size());

    for (const auto& location : locations) {
        const auto& deviceName = location->GetStaticConfig()->DeviceName;
        auto it = diskNameToDisk.find(deviceName);
        if (it == diskNameToDisk.end()) {
            const bool missingFromSnapshot = std::ranges::find(disks, deviceName, &TDiskInfo::DeviceName) == disks.end();
            YT_TLOG_WARNING_IF(missingFromSnapshot, "Unknown location disk")
                .With("DeviceName", deviceName);
            continue;
        }

        locationLivenessInfos.push_back(TLocationLivenessInfo{
            .Location = location,
            .DiskId = it->second.DiskId,
            .LocationState = location->GetState(),
            .IsDiskAlive = !failedDisks.contains(deviceName),
            .DiskState = it->second.State,
        });
    }

    return locationLivenessInfos;
}

bool TLocationManager::IsDiskInScope(const TDiskInfo& diskInfo) const
{
    return DiskInfoProvider_ && DiskInfoProvider_->IsDiskInScope(diskInfo);
}

TFuture<bool> TLocationManager::GetHotSwapEnabled()
{
    if (!DiskInfoProvider_) {
        return MakeFuture(false);
    }
    return DiskInfoProvider_->GetHotSwapEnabled();
}

TFuture<std::vector<TDiskInfo>> TLocationManager::GetDiskInfos()
{
    if (!DiskInfoProvider_) {
        return MakeFuture<std::vector<TDiskInfo>>({});
    }
    return DiskInfoProvider_->GetYTDiskInfos()
        .Apply(BIND([this, this_ = MakeStrong(this)] (const std::vector<TDiskInfo>& diskInfos) {
            CachedDiskInfos_.Store(diskInfos);
            return diskInfos;
        }));
}

TFuture<void> TLocationManager::UpdateDiskCache()
{
    if (!DiskInfoProvider_) {
        return OKFuture;
    }
    return DiskInfoProvider_->UpdateDiskCache();
}

std::vector<TGuid> TLocationManager::DoDisableLocations(const THashSet<TGuid>& locationUuids)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    std::vector<TGuid> locationsForDisable;

    for (const auto& location : ChunkStore_->Locations()) {
        if (locationUuids.contains(location->GetUuid())) {
            // Manual location disable.
            auto result = location->ScheduleDisable(TError("Manual location disabling")
                .With("location_uuid", location->GetUuid())
                .With("location_path", location->GetPath())
                .With("location_disk", location->GetStaticConfig()->DeviceName));

            if (result) {
                locationsForDisable.push_back(location->GetUuid());
            }
        }
    }

    return locationsForDisable;
}

std::vector<TGuid> TLocationManager::DoDestroyLocations(bool recoverUnlinkedDisk, const THashSet<TGuid>& locationUuids)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    std::vector<TGuid> locationsForDestroy;

    for (const auto& location : ChunkStore_->Locations()) {
        if (locationUuids.contains(location->GetUuid())) {
            // Manual location destroy.
            if (location->StartDestroy()) {
                locationsForDestroy.push_back(location->GetUuid());
            }
        }
    }

    if (recoverUnlinkedDisk) {
        auto unlinkedDiskIds = FailedUnlinkedDiskIds_.Exchange(std::vector<std::string>());
        for (const auto& diskId : unlinkedDiskIds) {
            YT_UNUSED_FUTURE(RecoverDisk(diskId)
                .Apply(BIND([] (const TError& result) {
                    YT_TLOG_INFO_IF(!result.IsOK(), "Failed to recover unlinked disk")
                        .With(result);
                })));
        }
    }

    return locationsForDestroy;
}

std::vector<TGuid> TLocationManager::DoResurrectLocations(const THashSet<TGuid>& locationUuids)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    std::vector<TGuid> locationsForResurrect;

    for (const auto& location : ChunkStore_->Locations()) {
        if (locationUuids.contains(location->GetUuid())) {
            // Manual location resurrect.

            if (location->Resurrect()) {
                locationsForResurrect.push_back(location->GetUuid());
            }
        }
    }

    return locationsForResurrect;
}

TFuture<std::vector<TGuid>> TLocationManager::DestroyChunkLocations(
    bool recoverUnlinkedDisks,
    const THashSet<TGuid>& locationUuids)
{
    return BIND(&TLocationManager::DoDestroyLocations, MakeStrong(this))
        .AsyncVia(ControlInvoker_)
        .Run(recoverUnlinkedDisks, locationUuids);
}

TFuture<std::vector<TGuid>> TLocationManager::DisableChunkLocations(const THashSet<TGuid>& locationUuids)
{
    return BIND(&TLocationManager::DoDisableLocations, MakeStrong(this))
        .AsyncVia(ControlInvoker_)
        .Run(locationUuids);
}

TFuture<std::vector<TGuid>> TLocationManager::ResurrectChunkLocations(const THashSet<TGuid>& locationUuids)
{
    return BIND(&TLocationManager::DoResurrectLocations, MakeStrong(this))
        .AsyncVia(ControlInvoker_)
        .Run(locationUuids);
}

TFuture<void> TLocationManager::RecoverDisk(const std::string& diskId)
{
    if (!DiskInfoProvider_) {
        return MakeFuture<void>(TError("Cannot recover disk: hotswap dispatcher is not configured"));
    }
    return DiskInfoProvider_->RecoverDisk(diskId);
}

NYTree::IYPathServicePtr TLocationManager::GetOrchidService()
{
    return OrchidService_;
}

NYTree::IYPathServicePtr TLocationManager::CreateOrchidService()
{
    return IYPathService::FromProducer(BIND(&TLocationManager::BuildOrchid, MakeStrong(this)))
        ->Via(Bootstrap_->GetControlInvoker());
}

void TLocationManager::BuildOrchid(NYson::IYsonConsumer* consumer)
{
    const auto& locations = ChunkStore_->Locations();

    const auto& diskInfos = CachedDiskInfos_.Load();

    BuildYsonFluently(consumer)
        .BeginMap()
        .Item("disk_infos").List(diskInfos)
        .Item("disk_count").Value(diskInfos.size())
        .Item("store_locations").List(locations)
        .Item("location_count").Value(locations.size())
    .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

TLocationHealthChecker::TLocationHealthChecker(
    TChunkStorePtr chunkStore,
    TLocationManagerPtr locationManager,
    IInvokerPtr invoker,
    TRestartManagerPtr restartManager,
    const TProfiler& profiler)
    : DynamicConfig_(New<TLocationHealthCheckerDynamicConfig>())
    , ChunkStore_(std::move(chunkStore))
    , LocationManager_(std::move(locationManager))
    , Invoker_(std::move(invoker))
    , RestartManager_(std::move(restartManager))
    , HealthCheckerExecutor_(New<TPeriodicExecutor>(
        Invoker_,
        BIND(&TLocationHealthChecker::OnLocationsHealthCheck, MakeWeak(this)),
        DynamicConfig_.Acquire()->HealthCheckPeriod))
    , Profiler_(profiler)
{
    for (auto diskState : TEnumTraits<EDiskState>::GetDomainValues()) {
        for (auto storageClass : TEnumTraits<EStorageClass>::GetDomainValues()) {
            auto diskStateName = AsciiStringToUpper(FormatEnum(diskState));
            auto diskFamilyName = AsciiStringToUpper(FormatEnum(storageClass));

            Gauges_[diskState][storageClass] = Profiler_
                .WithTags(TTagSet(TTagList{
                    {"diskman_state", diskStateName},
                    {"disk_family", diskFamilyName},
                }))
                .Gauge("/diskman_state");
        }
    }
}

void TLocationHealthChecker::Initialize()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    for (const auto& location : ChunkStore_->Locations()) {
        location->SubscribeDiskCheckFailed(
            BIND(&TLocationHealthChecker::OnDiskHealthCheckFailed, MakeStrong(this), location));
    }
}

void TLocationHealthChecker::Start()
{
    HealthCheckerExecutor_->Start();
}

void TLocationHealthChecker::OnDynamicConfigChanged(const TLocationHealthCheckerDynamicConfigPtr& newConfig)
{
    auto config = DynamicConfig_.Acquire();
    auto newHealthCheckPeriod = newConfig->HealthCheckPeriod;
    HealthCheckerExecutor_->SetPeriod(newHealthCheckPeriod);

    DynamicConfig_.Store(newConfig);
}

void TLocationHealthChecker::OnDiskHealthCheckFailed(
    const TStoreLocationPtr& location,
    const TError& error)
{
    auto config = DynamicConfig_.Acquire();

    if (config->Enabled && config->EnableManualDiskFailures) {
        YT_UNUSED_FUTURE(LocationManager_->FailDiskByName(location->GetStaticConfig()->DeviceName, error));
    }
}

void TLocationHealthChecker::OnLocationsHealthCheck()
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    auto hotSwapEnabled = WaitFor(LocationManager_->GetHotSwapEnabled());

    // Fast path.
    if (!hotSwapEnabled.IsOK()) {
        YT_TLOG_DEBUG("Failed to get hot swap state")
            .With(hotSwapEnabled);
        return;
    }

    if (!hotSwapEnabled.Value()) {
        YT_TLOG_DEBUG("Hot swap disabled")
            .With(hotSwapEnabled);
        return;
    }

    auto result = WaitFor(LocationManager_->UpdateDiskCache());

    if (!result.IsOK()) {
        YT_TLOG_WARNING("Failed to update disk cache")
            .With(result);
    }

    auto diskInfosOrError = WaitFor(LocationManager_->GetDiskInfos());

    // Fast path.
    if (!diskInfosOrError.IsOK()) {
        YT_TLOG_EVENT(
            Logger,
            diskInfosOrError.FindMatching(NRpc::EErrorCode::NoSuchService) ? NLogging::ELogLevel::Trace : NLogging::ELogLevel::Info,
            "Failed to list disk infos")
            .With(diskInfosOrError);
        return;
    }

    auto diskInfos = diskInfosOrError.Value();

    auto config = DynamicConfig_.Acquire();

    if (config->Enabled) {
        HandleHotSwap(diskInfos);
    }

    PushCounters(diskInfos);
}

void TLocationHealthChecker::PushCounters(std::vector<TDiskInfo> diskInfos)
{
    TEnumIndexedArray<NDiskManager::EDiskState, TEnumIndexedArray<NDiskManager::EStorageClass, i64>> counters;

    for (auto diskState : TEnumTraits<EDiskState>::GetDomainValues()) {
        for (auto storageClass : TEnumTraits<EStorageClass>::GetDomainValues()) {
            counters[diskState][storageClass] = 0;
        }
    }

    for (const auto& diskInfo : diskInfos) {
        counters[diskInfo.State][diskInfo.StorageClass]++;
    }

    for (auto diskState : TEnumTraits<EDiskState>::GetDomainValues()) {
        for (auto storageClass : TEnumTraits<EStorageClass>::GetDomainValues()) {
            Gauges_[diskState][storageClass].Update(counters[diskState][storageClass]);
        }
    }
}

void TLocationHealthChecker::HandleHotSwap(std::vector<TDiskInfo> diskInfos)
{
    auto livenessInfos = LocationManager_->MapLocationToLivenessInfo(diskInfos);

    THashMap<std::string, TError> diskFailedAlertsMap;
    THashMap<std::string, TError> diskWaitingReplacementAlertsMap;
    std::vector<std::string> unlinkedDiskIds;

    THashSet<std::string> foreignDiskIds;
    for (const auto& diskInfo : diskInfos) {
        if (!LocationManager_->IsDiskInScope(diskInfo)) {
            foreignDiskIds.insert(diskInfo.DiskId);
            continue;
        }

        if (diskInfo.State == NDiskManager::EDiskState::Failed) {
            diskFailedAlertsMap[diskInfo.DiskId] = TError(
                NChunkClient::EErrorCode::DiskFailed,
                "Disk failed, need hot swap")
                .With("disk_id", diskInfo.DiskId)
                .With("disk_model", diskInfo.DiskModel)
                .With("disk_state", diskInfo.State)
                .With("disk_path", diskInfo.DevicePath)
                .With("disk_name", diskInfo.DeviceName);
        } else if (diskInfo.State == NDiskManager::EDiskState::RecoverWait) {
            diskWaitingReplacementAlertsMap[diskInfo.DiskId] = TError(
                NChunkClient::EErrorCode::DiskWaitingReplacement,
                "Disk is waiting replacement")
                .With("disk_id", diskInfo.DiskId)
                .With("disk_model", diskInfo.DiskModel)
                .With("disk_state", diskInfo.State)
                .With("disk_path", diskInfo.DevicePath)
                .With("disk_name", diskInfo.DeviceName);
        }
    }

    for (const auto& [diskAlertId, _] : diskFailedAlertsMap) {
        bool diskLinkedWithLocation = false;

        for (const auto& livenessInfo : livenessInfos) {
            if (livenessInfo.DiskId == diskAlertId) {
                diskLinkedWithLocation = true;
                break;
            }
        }

        if (!diskLinkedWithLocation) {
            unlinkedDiskIds.push_back(diskAlertId);
        }
    }

    LocationManager_->SetFailedDiskAlerts(GetValues(diskFailedAlertsMap));
    LocationManager_->SetWaitingReplacementDiskAlerts(GetValues(diskWaitingReplacementAlertsMap));
    LocationManager_->SetFailedUnlinkedDiskIds(unlinkedDiskIds);

    // Skip location actions for disks outside the scope
    std::erase_if(livenessInfos, [&] (const auto& livenessInfo) {
        return foreignDiskIds.contains(livenessInfo.DiskId);
    });

    THashSet<std::string> diskWithLivenessLocations;
    THashSet<std::string> diskWithNotDestroyingLocations;
    THashSet<std::string> diskWithDestroyingLocations;

    for (const auto& livenessInfo : livenessInfos) {
        const auto& location = livenessInfo.Location;

        if (livenessInfo.IsDiskAlive) {
            diskWithLivenessLocations.insert(livenessInfo.DiskId);
        }

        if (livenessInfo.DiskState == NDiskManager::EDiskState::Failed) {
            location->MarkLocationDiskFailed();
        } else if (livenessInfo.DiskState == NDiskManager::EDiskState::RecoverWait) {
            location->MarkLocationDiskWaitingReplacement();
        }

        if (livenessInfo.LocationState == ELocationState::Destroying) {
            diskWithDestroyingLocations.insert(livenessInfo.DiskId);
        } else {
            diskWithNotDestroyingLocations.insert(livenessInfo.DiskId);
        }
    }

    for (const auto& diskId : diskWithDestroyingLocations) {
        TError error;

        if (diskWithLivenessLocations.contains(diskId)) {
            error = TError("Disk cannot be repaired, because it contains alive locations");
        } else if (diskWithNotDestroyingLocations.contains(diskId)) {
            error = TError("Disk contains not destroying locations");
        } else {
            error = WaitFor(LocationManager_->RecoverDisk(diskId));
        }

        for (const auto& livenessInfo : livenessInfos) {
            // If disk recover request is successful than mark locations as destroyed.
            if (livenessInfo.DiskId == diskId &&
                livenessInfo.LocationState == ELocationState::Destroying)
            {
                livenessInfo.Location->FinishDestroy(error.IsOK(), error);
            }
        }
    }

    for (const auto& livenessInfo : livenessInfos) {
        if (livenessInfo.IsDiskAlive &&
            livenessInfo.DiskState == NDiskManager::EDiskState::OK &&
            livenessInfo.LocationState == ELocationState::Destroyed)
        {
            livenessInfo.Location->OnDiskRepaired();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TLocationHealthCheckerPtr CreateLocationHealthChecker(
    TChunkStorePtr chunkStore,
    TLocationManagerPtr locationManager,
    IInvokerPtr invoker,
    TRestartManagerPtr restartManager)
{
    return New<TLocationHealthChecker>(
        chunkStore,
        locationManager,
        invoker,
        restartManager,
        NProfiling::TProfiler("/location"));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDataNode
