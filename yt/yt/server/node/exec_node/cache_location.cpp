#include "cache_location.h"

#include "artifact_cache.h"
#include "pending_downloads_tracker.h"
#include "private.h"

#include <yt/yt/server/lib/exec_node/config.h>

#include <yt/yt/server/node/data_node/blob_chunk.h>
#include <yt/yt/server/node/data_node/chunk_store.h>
#include <yt/yt/server/node/data_node/config.h>
#include <yt/yt/server/node/data_node/private.h>

#include <yt/yt/server/node/cluster_node/bootstrap.h>
#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/ytlib/chunk_client/format.h>

#include <yt/yt/library/program/program.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NChunkClient;
using namespace NClusterNode;
using namespace NCypressClient;
using namespace NFS;
using namespace NNode;
using namespace NObjectClient;

////////////////////////////////////////////////////////////////////////////////

TArtifact::TArtifact(
    TCacheLocationPtr location,
    const TChunkDescriptor& descriptor,
    const TArtifactKey& key,
    NChunkClient::TRefCountedChunkMetaPtr meta,
    TClosure destroyedHandler)
    : TAsyncCacheValueBase<TArtifactKey, TArtifact>(key)
    , Id_(descriptor.Id)
    , DestroyedHandler_(std::move(destroyedHandler))
    , FileName_(location->GetChunkPath(descriptor.Id))
    , Location_(location)
    , Meta_(std::move(meta))
    , DiskSpace_(descriptor.DiskSpace)
{ }

TArtifact::~TArtifact()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    DestroyedHandler_.Run();
}

const std::string& TArtifact::GetFileName() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return FileName_;
}

const TCacheLocationPtr& TArtifact::GetLocation() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Location_;
}

i64 TArtifact::GetDiskSpace() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return DiskSpace_;
}

NChunkClient::TChunkId TArtifact::GetId() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Id_;
}

const NChunkClient::TRefCountedChunkMetaPtr& TArtifact::GetMeta() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Meta_;
}

////////////////////////////////////////////////////////////////////////////////

TCacheLocation::TCacheLocation(
    std::string id,
    NDataNode::TCacheLocationConfigPtr config,
    NClusterNode::IBootstrapBase* bootstrap,
    TArtifactCachePtr artifactCache)
    : TChunkLocationBase(
        ELocationType::Cache,
        std::move(id),
        config,
        BIND_NO_PROPAGATE(&TCacheLocation::GetBriefConfig, Unretained(this)),
        bootstrap->GetCellId(),
        bootstrap->GetFairShareHierarchicalScheduler(),
        bootstrap->GetHugePageManager(),
        ExecNodeLogger(),
        NDataNode::LocationProfiler())
    , StaticConfig_(config)
    , InThrottler_(CreateNamedReconfigurableThroughputThrottler(
        config->InThrottler,
        "InThrottler",
        Logger,
        Profiler_.WithPrefix("/cache")))
    , ArtifactCache_(std::move(artifactCache))
    , PendingDownloadsTracker_(New<TPendingDownloadsTracker>(
        /*getRemainingSpace*/ [weakThis = MakeWeak(this)] {
            if (auto this_ = weakThis.Lock()) {
                return BIND(&TCacheLocation::GetAvailableSpaceForDownloads, this_)
                    .AsyncVia(this_->GetAuxPoolInvoker())
                    .Run();
            } else {
                return MakeFuture<i64>(0);
            }
        }))
    , MediumName_(config->MediumName)
    , Bootstrap_(bootstrap)
    , EnospcRate_(Profiler_.Counter("/enospc_events"))
{
    TChunkLocationBase::UpdateMediumTag(GetMediumName());

    Bootstrap_->SubscribePopulateAlerts(
        BIND_NO_PROPAGATE(&TCacheLocation::PopulateAlerts, MakeWeak(this)));
}

void TCacheLocation::InitializePendingDownloadsTracker()
{
    try {
        PendingDownloadsTracker_->InitializeStats(GetAvailableSpaceForDownloads());

        auto profiler = Profiler_.WithPrefix("/pending_downloads");

        profiler.AddFuncGauge("/remaining_space_last_observed", MakeStrong(this), [this] {
            return PendingDownloadsTracker_->GetStats().RemainingSpaceLastObserved;
        });
        profiler.AddFuncGauge("/remaining_space_estimate_low", MakeStrong(this), [this] {
            return PendingDownloadsTracker_->GetStats().RemainingSpaceEstimateLow;
        });
        profiler.AddFuncGauge("/remaining_space_estimate_high", MakeStrong(this), [this] {
            return PendingDownloadsTracker_->GetStats().RemainingSpaceEstimateHigh;
        });
        profiler.AddFuncGauge("/modifications_in_progress", MakeStrong(this), [this] {
            return PendingDownloadsTracker_->GetStats().ModificationsInProgress;
        });
        profiler.AddFuncGauge("/seconds_since_last_observation", MakeStrong(this), [this] {
            auto lastObservedAt = PendingDownloadsTracker_->GetStats().LastObservedAt;
            return (TInstant::Now() - lastObservedAt).SecondsFloat();
        });
    } catch (const std::exception& ex) {
        Crash(TError("Failed to initialize pending downloads tracker")
            .With(ex));
    }
}

const NDataNode::TCacheLocationConfigPtr& TCacheLocation::GetStaticConfig() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_;
}

void TCacheLocation::Reconfigure(NDataNode::TCacheLocationConfigPtr config)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TChunkLocationBase::Reconfigure(config);
    InThrottler_->Reconfigure(config->InThrottler);
}

IThroughputThrottlerPtr TCacheLocation::GetInThrottler() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return InThrottler_;
}

std::optional<TChunkDescriptor> TCacheLocation::Repair(
    TChunkId chunkId,
    const std::string& metaSuffix)
{
    auto fileName = GetChunkPath(chunkId);

    auto dataFileName = fileName;
    auto metaFileName = fileName + metaSuffix;

    bool hasData = NFS::Exists(dataFileName);
    bool hasMeta = NFS::Exists(metaFileName);

    if (hasMeta && hasData) {
        i64 dataSize = NFS::GetPathStatistics(dataFileName).Size;
        i64 metaSize = NFS::GetPathStatistics(metaFileName).Size;
        if (metaSize > 0) {
            TChunkDescriptor descriptor;
            descriptor.Id = chunkId;
            descriptor.DiskSpace = dataSize + metaSize;
            return descriptor;
        }
        YT_TLOG_WARNING("Artifact meta file is empty, removing artifact files")
            .With("MetaFileName", metaFileName);
    } else if (hasData && !hasMeta) {
        YT_TLOG_WARNING("Artifact meta file is missing, removing data file")
            .With("MetaFileName", metaFileName)
            .With("DataFileName", dataFileName);
    } else if (!hasData && hasMeta) {
        YT_TLOG_WARNING("Artifact data file is missing, removing meta file")
            .With("DataFileName", dataFileName)
            .With("MetaFileName", metaFileName);
    }

    if (hasData) {
        NFS::Remove(dataFileName);
    }
    if (hasMeta) {
        NFS::Remove(metaFileName);
    }

    return {};
}

std::optional<TChunkDescriptor> TCacheLocation::RepairChunk(TChunkId chunkId)
{
    std::optional<TChunkDescriptor> optionalDescriptor;
    auto chunkType = TypeFromId(DecodeChunkId(chunkId).Id);
    switch (chunkType) {
        case EObjectType::Chunk:
            optionalDescriptor = Repair(chunkId, ChunkMetaSuffix);
            break;

        case EObjectType::Artifact:
            optionalDescriptor = Repair(chunkId, ArtifactMetaSuffix);
            break;

        default:
            YT_TLOG_WARNING("Invalid chunk type")
                .With("Type", chunkType)
                .With("ChunkId", chunkId);
            break;
    }
    return optionalDescriptor;
}

std::vector<std::string> TCacheLocation::GetChunkPartNames(TChunkId chunkId) const
{
    std::string primaryName = ToString(chunkId);
    switch (TypeFromId(DecodeChunkId(chunkId).Id)) {
        case EObjectType::Chunk:
            return {
                primaryName,
                primaryName + ChunkMetaSuffix
            };

        case EObjectType::Artifact:
            return {
                primaryName,
                primaryName + ArtifactMetaSuffix
            };

        default:
            YT_ABORT();
    }
}

TFuture<void> TCacheLocation::RemoveChunks()
{
    YT_ASSERT_INVOKER_AFFINITY(GetAuxPoolInvoker());
    YT_TLOG_INFO("Location is disabled; unregistering all the artifacts in it")
        .With("LocationId", GetId());

    return ArtifactCache_->RemoveArtifactsByLocation(MakeStrong(this), /*forbidSlruResurrection*/ true);
}

bool TCacheLocation::ScheduleDisable(const TError& reason)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (IsOutOfDiskSpaceError(reason) &&
        !Bootstrap_->GetDynamicConfigManager()->GetConfig()->ExecNode->ChunkCache->TestDisableOnOutOfDiskSpace)
    {
        EnospcRate_.Increment();
        YT_UNUSED_FUTURE(ArtifactCache_->RemoveArtifactsByLocation(MakeStrong(this), /*forbidSlruResurrection*/ false));
        return true;
    }

    if (!ChangeState(ELocationState::Disabling, ELocationState::Enabled)) {
        return false;
    }

    YT_TLOG_WARNING("Disabling location")
        .With("LocationUuid", GetUuid())
        .With(reason);

    // No new actions can appear here. Please see TDiskLocation::RegisterAction.
    auto error = TError("Artifact location at %v is disabled", GetPath())
        .With("location_uuid", GetUuid());
    error.Add(reason);
    LocationDisabledAlert_.Store(error);

    YT_UNUSED_FUTURE(BIND([=, this, this_ = MakeStrong(this)] {
        try {
            CreateDisableLockFile(reason);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Creating disable lock file failed")
                .With(ex);
        }

        try {
            // Fast removal of chunks is necessary to avoid problems with access to chunks on the node.
            WaitFor(RemoveChunks())
                .ThrowOnError();
            WaitFor(BIND(&TCacheLocation::SynchronizeActions, MakeStrong(this))
                .AsyncVia(GetAuxPoolInvoker())
                .Run())
                .ThrowOnError();
            ResetLocationStatistic();
            YT_TLOG_INFO("Location disabling finished");
        } catch (const std::exception& ex) {
            YT_TLOG_FATAL("Location disabling error")
                .With(ex);
        }

        auto finish = ChangeState(ELocationState::Disabled, ELocationState::Disabling, reason);

        if (!finish) {
            YT_TLOG_ALERT("Detect location state racing")
                .With("CurrentState", GetState());
        }
    })
        .AsyncVia(GetAuxPoolInvoker())
        .Run());

    return true;
}

const std::string& TCacheLocation::GetMediumName() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return MediumName_;
}

TBriefChunkLocationConfig TCacheLocation::GetBriefConfig() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return {
        .AbortOnLocationDisabled = Bootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->AbortOnLocationDisabled,
    };
}

TPendingDownloadsTrackerPtr TCacheLocation::GetPendingDownloadsTracker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Bootstrap_->GetDynamicConfigManager()->GetConfig()->ExecNode->ChunkCache->EnablePendingDownloadsTracker ? PendingDownloadsTracker_ : nullptr;
}

i64 TCacheLocation::GetAvailableSpaceForDownloads() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = Bootstrap_->GetDynamicConfigManager()->GetConfig();

    auto availableSpace = NFS::GetDiskSpaceStatistics(GetPath()).AvailableSpace;
    availableSpace -= config->ExecNode->ChunkCache->DiskSpaceGapBytes;

    if (config->ExecNode->ChunkCache->EnforceCacheQuota) {
        availableSpace = std::min(availableSpace, GetQuota() - GetUsedSpace());
    }

    return availableSpace;
}

void TCacheLocation::RemoveChunkFiles(TChunkId chunkId, bool force)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    RemoveChunkFilesTracked(
        PrepareTrackedChunkRemoval(),
        chunkId,
        force);
}

TCacheLocation::TTrackedChunkRemovalCookie TCacheLocation::PrepareTrackedChunkRemoval()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Finally(BIND([this, this_ = MakeStrong(this), cookie = TrackedChunkRemovalBarrier_.Insert()] {
        TrackedChunkRemovalBarrier_.Remove(cookie);
    }));
}

void TCacheLocation::RemoveChunkFilesTracked(const TTrackedChunkRemovalCookie& /*cookie*/, TChunkId chunkId, bool force)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TChunkLocationBase::RemoveChunkFiles(chunkId, force);
}

TFuture<void> TCacheLocation::GetTrackedChunkRemovalBarrierFuture()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return TrackedChunkRemovalBarrier_.GetBarrierFuture();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
