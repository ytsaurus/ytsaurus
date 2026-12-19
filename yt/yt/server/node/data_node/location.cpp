#include "location.h"

#include "private.h"
#include "blob_chunk.h"
#include "blob_reader_cache.h"
#include "chunk_store.h"
#include "config.h"
#include "journal_chunk.h"
#include "journal_dispatcher.h"
#include "journal_manager.h"
#include "master_connector.h"
#include "medium_updater.h"

#include <yt/yt/orm/library/query/heavy/expression_evaluator.h>

#include <yt/yt/server/node/data_node/session.h>

#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/lib/hydra/file_changelog.h>
#include <yt/yt/server/lib/hydra/private.h>

#include <yt/yt/server/lib/misc/disk_health_checker.h>
#include <yt/yt/server/lib/misc/private.h>

#include <yt/yt/server/lib/io/io_engine.h>
#include <yt/yt/server/lib/io/io_workload_model.h>
#include <yt/yt/server/lib/io/dynamic_io_engine.h>

#include <yt/yt/ytlib/chunk_client/format.h>
#include <yt/yt/ytlib/chunk_client/medium_directory_synchronizer.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/library/program/program.h>

#include <yt/yt/client/object_client/helpers.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/proc.h>
#include <yt/yt/core/misc/fair_share_hierarchical_queue.h>
#include <yt/yt/core/misc/shutdown.h>

#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <library/cpp/yt/misc/range_helpers.h>

namespace NYT::NDataNode {

using namespace NChunkClient;
using namespace NNode;
using namespace NClusterNode;
using namespace NConcurrency;
using namespace NLogging;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NHydra;
using namespace NYTree;
using namespace NYson;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

// https://www.kernel.org/doc/html/latest/block/stat.html
// read sectors, write sectors, discard_sectors
// These values count the number of sectors read from, written to, or discarded from this block device.
// The “sectors” in question are the standard UNIX 512-byte sectors, not any device- or filesystem-specific block size.
static constexpr int UnixSectorSize = 512;

////////////////////////////////////////////////////////////////////////////////

TLocationPerformanceCounters::TLocationPerformanceCounters(const NProfiling::TProfiler& profiler)
{
    for (auto direction : TEnumTraits<EIODirection>::GetDomainValues()) {
        for (auto category : TEnumTraits<EIOCategory>::GetDomainValues()) {
            auto r = profiler
                .WithTag("direction", FormatEnum(direction), -1)
                .WithTag("category", FormatEnum(category), -2);

            r.AddFuncGauge("/used_memory", MakeStrong(this), [this, direction, category] {
                return UsedMemory[direction][category].load();
            });

            CompletedIOSize[direction][category] = r.Counter("/blob_block_bytes");
        }
    }

    ThrottledReplicationReads = profiler.Counter("/throttled_replication_reads");

    ThrottledProbingReads = profiler.Counter("/throttled_probing_reads");
    ThrottledProbingWrites = profiler.Counter("/throttled_probing_writes");

    for (auto reason : TEnumTraits<ELocationReadThrottlingReason>::GetDomainValues()) {
        auto reasonProfiler = profiler.WithTag("reason", FormatEnum(reason));
        ThrottledReads[reason] = reasonProfiler.Counter("/throttled_reads");
    }

    for (auto reason : TEnumTraits<ELocationWriteThrottlingReason>::GetDomainValues()) {
        auto reasonProfiler = profiler.WithTag("reason", FormatEnum(reason));
        ThrottledWrites[reason] = reasonProfiler.Counter("/throttled_writes");
    }

    PutBlocksWallTime = profiler.Timer("/put_blocks_wall_time");
    BlobChunkMetaReadTime = profiler.Timer("/blob_chunk_meta_read_time");

    BlobChunkWriterOpenTime = profiler.Timer("/blob_chunk_writer_open_time");
    BlobChunkWriterAbortTime = profiler.Timer("/blob_chunk_writer_abort_time");
    BlobChunkWriterCloseTime = profiler.Timer("/blob_chunk_writer_close_time");

    BlobBlockReadBytes = profiler.Counter("/blob_block_read_bytes");
    BlobBlockReadCount = profiler.Counter("/blob_block_read_count");

    for (auto category : TEnumTraits<EWorkloadCategory>::GetDomainValues()) {
        auto categoryProfiler = profiler
            .WithTag("category", FormatEnum(category), -1);

        BlobBlockReadLatencies[category] = categoryProfiler.Timer("/blob_block_read_latency");
        BlobChunkMetaReadLatencies[category] = categoryProfiler.Timer("/blob_chunk_meta_read_latency");

        {
            // Try to save Solomon resources making separate counters only for UserInteractive workload.
            const auto& selectedProfiler = (category == EWorkloadCategory::UserInteractive) ? categoryProfiler : profiler;
            BlobBlockReadSize[category] = selectedProfiler.Summary("/blob_block_read_size");
            BlobBlockReadTime[category] = selectedProfiler.TimeHistogram(
                "/blob_block_read_time",
                TDuration::MicroSeconds(1),
                TDuration::Seconds(125));
        }
    }

    BlobBlockWriteSize = profiler.Summary("/blob_block_write_size");
    BlobBlockWriteTime = profiler.Timer("/blob_block_write_time");
    BlobBlockWriteBytes = profiler.Counter("/blob_block_write_bytes");

    JournalBlockReadSize = profiler.Summary("/journal_block_read_size");
    JournalBlockReadTime = profiler.Timer("/journal_block_read_time");
    JournalBlockReadBytes = profiler.Counter("/journal_block_read_bytes");

    JournalChunkCreateTime = profiler.Timer("/journal_chunk_create_time");
    JournalChunkOpenTime = profiler.Timer("/journal_chunk_open_time");
    JournalChunkRemoveTime = profiler.Timer("/journal_chunk_remove_time");

    for (auto type : TEnumTraits<ESessionType>::GetDomainValues()) {
        profiler.WithTag("type", FormatEnum(type)).AddFuncGauge("/session_count", MakeStrong(this), [this, type] {
            return SessionCount[type].load();
        });
    }

    IOWeight = profiler.Gauge("/io_weight");
    UsedSpace = profiler.Gauge("/used_space");
    AvailableSpace = profiler.Gauge("/available_space");
    ChunkCount = profiler.Gauge("/chunk_count");
    TrashChunkCount = profiler.Gauge("/trash_chunk_count");
    TrashSpace = profiler.Gauge("/trash_space");
    Full = profiler.Gauge("/full");
}

void TLocationPerformanceCounters::ReportThrottledReplicationRead()
{
    ThrottledReplicationReads.Increment();
}

void TLocationPerformanceCounters::ReportThrottledProbingRead()
{
    ThrottledProbingReads.Increment();
}

void TLocationPerformanceCounters::ReportThrottledRead(ELocationReadThrottlingReason reason)
{
    YT_VERIFY(ThrottledReads[reason]);
    ThrottledReads[reason].Increment();
    LastReadThrottleTime = GetCpuInstant();
}

void TLocationPerformanceCounters::ReportThrottledProbingWrite()
{
    ThrottledProbingWrites.Increment();
}

void TLocationPerformanceCounters::ReportThrottledWrite(ELocationWriteThrottlingReason reason)
{
    YT_VERIFY(ThrottledWrites[reason]);
    ThrottledWrites[reason].Increment();
    LastWriteThrottleTime = GetCpuInstant();
}

////////////////////////////////////////////////////////////////////////////////

TLocationMemoryGuard::TLocationMemoryGuard(
    TMemoryUsageTrackerGuard memoryGuard,
    EIODirection direction,
    EIOCategory category,
    i64 size,
    TChunkLocationPtr owner)
    : MemoryGuard_(std::move(memoryGuard))
    , Direction_(direction)
    , Category_(category)
    , Size_(size)
    , Owner_(owner)
{ }

TLocationMemoryGuard::TLocationMemoryGuard(TLocationMemoryGuard&& other) noexcept
{
    MoveFrom(std::move(other));
}

void TLocationMemoryGuard::MoveFrom(TLocationMemoryGuard&& other) noexcept
{
    MemoryGuard_ = std::move(other.MemoryGuard_);
    Direction_ = other.Direction_;
    Category_ = other.Category_;
    Size_ = other.Size_;
    Owner_ = std::move(other.Owner_);

    other.MemoryGuard_.Release();
    other.Size_ = 0;
    other.Owner_.Reset();
}

TLocationMemoryGuard::~TLocationMemoryGuard()
{
    Release();
}

TLocationMemoryGuard& TLocationMemoryGuard::operator=(TLocationMemoryGuard&& other) noexcept
{
    if (this != &other) {
        Release();
        MoveFrom(std::move(other));
    }
    return *this;
}

void TLocationMemoryGuard::Release() noexcept
{
    if (Owner_) {
        Owner_->DecreaseUsedMemory(Direction_, Category_, Size_);
        MemoryGuard_.Release();
        Owner_.Reset();
        Size_ = 0;
    }
}

void TLocationMemoryGuard::IncreaseSize(i64 delta)
{
    YT_VERIFY(Owner_);

    Size_ += delta;
    Owner_->IncreaseUsedMemory(Direction_, Category_, delta);
    if (MemoryGuard_) {
        MemoryGuard_.IncreaseSize(delta);
    }
}

void TLocationMemoryGuard::DecreaseSize(i64 delta)
{
    YT_VERIFY(Owner_);
    YT_VERIFY(Size_ >= delta);

    Size_ -= delta;
    Owner_->DecreaseUsedMemory(Direction_, Category_, delta);
    if (MemoryGuard_) {
        MemoryGuard_.DecreaseSize(delta);
    }
}

i64 TLocationMemoryGuard::GetSize() const
{
    return Size_;
}


TChunkLocationPtr TLocationMemoryGuard::GetOwner() const
{
    return Owner_;
}

TLocationMemoryGuard::operator bool() const
{
    return Owner_.operator bool();
}

////////////////////////////////////////////////////////////////////////////////

TChunkLocation::TChunkLocation(
    ELocationType type,
    std::string id,
    TChunkLocationConfigPtr config,
    TClusterNodeDynamicConfigManagerPtr dynamicConfigManager,
    TChunkStorePtr chunkStore,
    TChunkContextPtr chunkContext,
    IChunkStoreHostPtr chunkStoreHost)
    : TChunkLocationBase(
        type,
        std::move(id),
        config,
        BIND_NO_PROPAGATE(&TChunkLocation::GetBriefConfig, Unretained(this)),
        chunkStoreHost->GetCellId(),
        chunkStoreHost->GetFairShareHierarchicalScheduler(),
        chunkStoreHost->GetHugePageManager(),
        DataNodeLogger(),
        LocationProfiler())
    , DynamicConfigManager_(std::move(dynamicConfigManager))
    , ChunkStore_(std::move(chunkStore))
    , ChunkContext_(std::move(chunkContext))
    , ChunkStoreHost_(std::move(chunkStoreHost))
    , RuntimeConfig_(config)
    , ReadMemoryTracker_(ChunkStoreHost_->GetNodeMemoryUsageTracker()->WithCategory(EMemoryCategory::PendingDiskRead))
    , WriteMemoryTracker_(ChunkStoreHost_->GetNodeMemoryUsageTracker()->WithCategory(EMemoryCategory::PendingDiskWrite))
    , MediumDescriptor_(New<TDomesticMediumDescriptor>(GetStaticConfig()->MediumName))
{
    UpdateMediumTag();

    PerformanceCounters_ = New<TLocationPerformanceCounters>(Profiler_);

    auto probePutblocksProfiler = Profiler_.WithPrefix("/probe_writes");
    probePutblocksProfiler.AddFuncGauge("/queue_size", MakeStrong(this), [this] {
        return GetRequestedQueueSize();
    });

    probePutblocksProfiler.AddFuncGauge("/requested_memory", MakeStrong(this), [this] {
        return GetRequestedMemory();
    });

    MediumFlag_ = Profiler_.Gauge("/medium");
    MediumFlag_.Update(1);

    auto diskThrottlerProfiler = GetProfiler().WithPrefix("/disk_throttler");
    for (auto kind : TEnumTraits<EChunkLocationThrottlerKind>::GetDomainValues()) {
        Throttlers_[kind] = ReconfigurableThrottlers_[kind] = CreateNamedReconfigurableThroughputThrottler(
            GetStaticConfig()->Throttlers[kind],
            ToString(kind),
            Logger,
            diskThrottlerProfiler);
    }
    UnlimitedInThrottler_ = CreateNamedUnlimitedThroughputThrottler(
        "UnlimitedIn",
        diskThrottlerProfiler);
    UnlimitedOutThrottler_ = CreateNamedUnlimitedThroughputThrottler(
        "UnlimitedOut",
        diskThrottlerProfiler);
    UncategorizedThrottler_ = ReconfigurableUncategorizedThrottler_ = CreateNamedReconfigurableThroughputThrottler(
        GetStaticConfig()->UncategorizedThrottler,
        "uncategorized",
        Logger,
        diskThrottlerProfiler);

    ChunkStoreHost_->SubscribePopulateAlerts(
        BIND_NO_PROPAGATE(&TChunkLocation::PopulateAlerts, MakeWeak(this)));
}

double TChunkLocation::GetFairShareWorkloadCategoryWeight(EWorkloadCategory category) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->FairShareWorkloadCategoryWeights[category].value_or(DefaultFairShareWorkloadCategoryWeights[category]);
}

std::vector<std::pair<std::string, double>> TChunkLocation::BuildFairShareTags(
    EWorkloadCategory category,
    const std::optional<NIO::TIOFairShareState>& fairShareState) const
{
    auto config = GetRuntimeConfig();

    std::vector<std::pair<std::string, double>> tags;
    auto isSystem = IsSystemWorkloadCategory(category);
    auto groupWeight = isSystem ? config->FairShareSystemWeight : config->FairShareUserWeight;
    // Keep Idle at the root so it cannot claim a positive group share.
    if (groupWeight && category != EWorkloadCategory::Idle) {
        tags.emplace_back(isSystem ? "system" : "user", *groupWeight);
    }

    tags.emplace_back(
        ToString(category),
        GetFairShareWorkloadCategoryWeight(category));

    tags.emplace_back(
        fairShareState ? "weighted" : "unweighted",
        fairShareState
            ? config->WeightedRequestWeight
            : config->UnweightedRequestWeight);

    return tags;
}

THazardPtr<TChunkLocationConfig> TChunkLocation::GetRuntimeConfig() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return RuntimeConfig_.AcquireHazard();
}

double TChunkLocation::GetMemoryLimitFractionForStartingNewSessions() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->MemoryLimitFractionForStartingNewSessions;
}

bool TChunkLocation::IsUncategorizedThrottlerEnabled() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->EnableUncategorizedThrottler;
}

bool TChunkLocation::IsIOFairShareEnabled() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->EnableIOFairShare;
}

void TChunkLocation::Reconfigure(TChunkLocationConfigPtr config)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TChunkLocationBase::Reconfigure(config);

    for (auto kind : TEnumTraits<EChunkLocationThrottlerKind>::GetDomainValues()) {
        ReconfigurableThrottlers_[kind]->Reconfigure(config->Throttlers[kind]);
    }
    if (config->EnableUncategorizedThrottler) {
        ReconfigurableUncategorizedThrottler_->Reconfigure(config->UncategorizedThrottler);
    }

    RuntimeConfig_.Store(std::move(config));
}

std::string TChunkLocation::GetMediumName() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetMediumDescriptor()->Name();
}

int TChunkLocation::GetMediumIndex() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetMediumDescriptor()->GetIndex();
}

TMediumDescriptorPtr TChunkLocation::GetMediumDescriptor() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return MediumDescriptor_.Acquire();
}

TLocationPerformanceCounters& TChunkLocation::GetPerformanceCounters()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return *PerformanceCounters_;
}

i64 TChunkLocation::GetCoalescedReadMaxGapSize() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetRuntimeConfig()->CoalescedReadMaxGapSize;
}

bool TChunkLocation::CanPublish() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetUuid() != InvalidChunkLocationUuid &&
        GetUuid() != EmptyChunkLocationUuid;
}

bool TChunkLocation::Resurrect()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!ChangeState(ELocationState::Enabling, ELocationState::Disabled)) {
        return false;
    }

    YT_TLOG_WARNING("Location resurrection")
        .With("LocationUuid", GetUuid())
        .With("LocationIndex", GetIndex());

    YT_UNUSED_FUTURE(BIND([=, this, this_ = MakeStrong(this)] {
        try {
            // Remove disabled lock file if exists.
            auto lockFilePath = NFS::CombinePaths(GetPath(), DisabledLockFileName);

            if (NFS::Exists(lockFilePath)) {
                NFS::Remove(lockFilePath);
            }

            WaitFor(ChunkStore_->InitializeLocation(MakeStrong(dynamic_cast<TStoreLocation*>(this))))
                .ThrowOnError();
            ChunkStoreHost_->ScheduleMasterHeartbeat();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error during location resurrection")
                .With(ex);

            ChangeState(ELocationState::Disabled, ELocationState::Enabling, ex);
        }
    })
        .AsyncVia(GetAuxPoolInvoker())
        .Run());

    return true;
}

std::optional<TDuration> TChunkLocation::GetDelayBeforeBlobSessionBlockFree() const
{
    return DynamicConfigManager_->GetConfig()->DataNode->TestingOptions->DelayBeforeBlobSessionBlockFree;
}

std::optional<TDuration> TChunkLocation::GetDelayBeforeBlobChunkRead() const
{
    return DynamicConfigManager_->GetConfig()->DataNode->TestingOptions->DelayBeforeBlobChunkRead;
}

const IMemoryUsageTrackerPtr& TChunkLocation::GetReadMemoryTracker() const
{
    return ReadMemoryTracker_;
}

const IMemoryUsageTrackerPtr& TChunkLocation::GetWriteMemoryTracker() const
{
    return WriteMemoryTracker_;
}

i64 TChunkLocation::GetMaxUsedMemory(EIODirection direction) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    i64 result = 0;
    for (auto category : TEnumTraits<EIOCategory>::GetDomainValues()) {
        result = std::max(result, PerformanceCounters_->UsedMemory[direction][category].load());
    }
    return result;
}

i64 TChunkLocation::GetUsedMemory(
    EIODirection direction,
    const TWorkloadDescriptor& workloadDescriptor) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto category = ToIOCategory(workloadDescriptor);

    return PerformanceCounters_->UsedMemory[direction][category].load();
}

i64 TChunkLocation::GetRequestedMemory() const
{
    auto guard = Guard(ProbePutBlocksRequestsLock_);

    i64 result = 0;

    for (const auto& supplier : ProbePutBlocksRequests_) {
        result += supplier->GetMaxRequestedMemory();
    }

    return result;
}

i64 TChunkLocation::GetRequestedQueueSize() const
{
    auto guard = Guard(ProbePutBlocksRequestsLock_);

    return ProbePutBlocksRequests_.size();
}

void TChunkLocation::PushProbePutBlocksRequestSupplier(const TProbePutBlocksRequestSupplierPtr& supplier)
{
    auto guard = Guard(ProbePutBlocksRequestsLock_);

    if (!ContainsProbePutBlocksRequestSupplier(supplier)) {
        ProbePutBlocksRequests_.push_back(supplier);
        EmplaceOrCrash(ProbePutBlocksSessionIds_, supplier->GetSessionId());
    }

    DoCheckProbePutBlocksRequests();

    if (ContainsProbePutBlocksRequestSupplier(supplier) && supplier->HasRequests()) {
        YT_TLOG_DEBUG("Supplier with probe put blocks request is delayed")
            .With("SessionId", supplier->GetSessionId());
        ReportThrottledProbingWrite();
    }
}

void TChunkLocation::RemoveProbePutBlocksRequestSupplier(const TProbePutBlocksRequestSupplierPtr& supplier)
{
    auto guard = Guard(ProbePutBlocksRequestsLock_);
    supplier->CancelRequests();
    DoCheckProbePutBlocksRequests();
}

bool TChunkLocation::ContainsProbePutBlocksRequestSupplier(const TProbePutBlocksRequestSupplierPtr& supplier) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(ProbePutBlocksRequestsLock_);

    return ProbePutBlocksSessionIds_.contains(supplier->GetSessionId());
}

void TChunkLocation::CheckProbePutBlocksRequests()
{
    auto guard = Guard(ProbePutBlocksRequestsLock_);
    DoCheckProbePutBlocksRequests();
}

void TChunkLocation::DoCheckProbePutBlocksRequests()
{
    YT_ASSERT_SPINLOCK_AFFINITY(ProbePutBlocksRequestsLock_);

    const auto enableFairShare =
        DynamicConfigManager_->GetConfig()->DataNode->EnableProbePutBlocksFairShare;
    if (enableFairShare) {
        DoCheckFairShareProbePutBlocksRequests();
    } else {
        DoCheckFifoProbePutBlocksRequests();
    }
}

void TChunkLocation::DoCheckFifoProbePutBlocksRequests()
{
    YT_ASSERT_SPINLOCK_AFFINITY(ProbePutBlocksRequestsLock_);

    while (!ProbePutBlocksRequests_.empty()) {
        auto supplier = ProbePutBlocksRequests_.front();
        auto request = supplier->TryGetMinRequest();
        if (!request) {
            EraseOrCrash(ProbePutBlocksSessionIds_, supplier->GetSessionId());
            ProbePutBlocksRequests_.pop_front();
            continue;
        }

        auto memoryDifference = request->CumulativeBlockSize - supplier->GetCurrentApprovedMemory();
        YT_VERIFY(memoryDifference > 0);

        auto memoryGuard = TryAcquireLocationMemory(
            EIODirection::Write,
            request->WorkloadDescriptor,
            memoryDifference);

        YT_TLOG_DEBUG("Resource acquisition")
            .With("SessionId", supplier->GetSessionId())
            .With("MemoryDifference", memoryDifference)
            .With("CumulativeBlockSize", request->CumulativeBlockSize)
            .With("RequestedCumulativeBlockSize", supplier->GetMaxRequestedMemory())
            .With("Error", memoryGuard);

        if (!memoryGuard.IsOK()) {
            return;
        }

        supplier->ApproveRequest(std::move(memoryGuard.Value()), *request);

        ProbePutBlocksRequests_.pop_front();
        ProbePutBlocksRequests_.push_back(std::move(supplier));
    }
}

void TChunkLocation::DoCheckFairShareProbePutBlocksRequests()
{
    YT_ASSERT_SPINLOCK_AFFINITY(ProbePutBlocksRequestsLock_);

    const auto& fairShareScheduler = ChunkStoreHost_->GetFairShareHierarchicalScheduler();
    fairShareScheduler->TrimLog();

    std::erase_if(ProbePutBlocksRequests_, [&] (const auto& supplier) {
        if (!supplier->HasRequests()) {
            EraseOrCrash(ProbePutBlocksSessionIds_, supplier->GetSessionId());
            return true;
        }
        return false;
    });

    auto createSelectionSlot = [this] (const auto& supplier) {
        auto request = supplier->TryGetMinRequest();
        YT_VERIFY(request);
        return CreateFairShareQueueSlot(
            request->CumulativeBlockSize - supplier->GetCurrentApprovedMemory(),
            std::vector<IFairShareHierarchicalSlotQueueResourcePtr>{},
            CreateHierarchyLevels(BuildFairShareTags(
                request->WorkloadDescriptor.Category,
                request->FairShareState)));
    };

    auto slots = RangeTo<std::vector<TFairShareHierarchicalSlotQueueSlotPtr<std::string>>>(
        ProbePutBlocksRequests_ | std::views::transform(createSelectionSlot));

    while (!ProbePutBlocksRequests_.empty()) {
        auto supplierIndex = std::min_element(
            slots.begin(),
            slots.end(),
            [&fairShareScheduler] (const auto& lhs, const auto& rhs) {
                return std::is_lt(fairShareScheduler->CompareSlots(
                    lhs,
                    rhs,
                    /*isSlot*/ true,
                    CompareByEnqueueTime<std::string>));
            }) - slots.begin();

        auto supplier = ProbePutBlocksRequests_[supplierIndex];
        auto request = supplier->TryGetMinRequest();
        YT_VERIFY(request);

        auto memoryDifference = request->CumulativeBlockSize - supplier->GetCurrentApprovedMemory();
        YT_VERIFY(memoryDifference > 0);

        auto memoryGuard = TryAcquireLocationMemory(
            EIODirection::Write,
            request->WorkloadDescriptor,
            memoryDifference);

        YT_TLOG_DEBUG("Resource acquisition")
            .With("SessionId", supplier->GetSessionId())
            .With("MemoryDifference", memoryDifference)
            .With("CumulativeBlockSize", request->CumulativeBlockSize)
            .With("RequestedCumulativeBlockSize", supplier->GetMaxRequestedMemory())
            .With("Error", memoryGuard);

        if (!memoryGuard.IsOK()) {
            return;
        }

        auto fairShareSlotOrError = AddFairShareQueueSlot(slots[supplierIndex]);
        YT_VERIFY(fairShareSlotOrError.IsOK());
        supplier->ApproveRequest(std::move(memoryGuard.Value()), *request, fairShareSlotOrError.Value());

        if (supplier->HasRequests()) {
            slots[supplierIndex] = createSelectionSlot(supplier);
        } else {
            EraseOrCrash(ProbePutBlocksSessionIds_, supplier->GetSessionId());
            std::swap(ProbePutBlocksRequests_[supplierIndex], ProbePutBlocksRequests_.back());
            std::swap(slots[supplierIndex], slots.back());
            slots.pop_back();
            ProbePutBlocksRequests_.pop_back();
        }
    }
}

i64 TChunkLocation::GetUsedMemory(
    EIODirection direction) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    i64 result = 0;
    for (auto category : TEnumTraits<EIOCategory>::GetDomainValues()) {
        result += PerformanceCounters_->UsedMemory[direction][category].load();
    }
    return result;
}

TLocationMemoryGuard TChunkLocation::AcquireLocationMemory(
    TMemoryUsageTrackerGuard memoryGuard,
    EIODirection direction,
    const TWorkloadDescriptor& workloadDescriptor,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_ASSERT(delta >= 0);
    auto category = ToIOCategory(workloadDescriptor);
    UpdateUsedMemory(direction, category, delta);
    return TLocationMemoryGuard(
        std::move(memoryGuard),
        direction,
        category,
        delta,
        this);
}

TErrorOr<TLocationMemoryGuard> TChunkLocation::TryAcquireLocationMemory(
    EIODirection direction,
    const TWorkloadDescriptor& workloadDescriptor,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_ASSERT(delta >= 0);

    if (direction == EIODirection::Write) {
        if (GetUsedMemory(direction) + delta > GetWriteMemoryLimit()) {
            return TError(NChunkClient::EErrorCode::WriteThrottlingActive,
                "Location memory of category %Qlv exceeds memory limit",
                EMemoryCategory::PendingDiskWrite);
        }
    }

    IMemoryUsageTrackerPtr memoryTracker;
    switch (direction) {
        case EIODirection::Read:
            memoryTracker = GetReadMemoryTracker();
            break;

        case EIODirection::Write:
            memoryTracker = GetWriteMemoryTracker();
            break;

        default:
            YT_ABORT();
    }

    auto memoryGuardOrError = TMemoryUsageTrackerGuard::TryAcquire(std::move(memoryTracker), delta);

    if (memoryGuardOrError.IsOK()) {
        return AcquireLocationMemory(
            std::move(memoryGuardOrError.Value()),
            direction,
            workloadDescriptor,
            delta);
    }

    if (direction == EIODirection::Write) {
        return TError(NChunkClient::EErrorCode::WriteThrottlingActive,
            "Location memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskWrite)
            .With(memoryGuardOrError);
    } else {
        return TError(memoryGuardOrError);
    }
}

EIOCategory TChunkLocation::ToIOCategory(const TWorkloadDescriptor& workloadDescriptor)
{
    switch (workloadDescriptor.Category) {
        case EWorkloadCategory::Idle:
        case EWorkloadCategory::SystemReplication:
        case EWorkloadCategory::SystemTabletCompaction:
        case EWorkloadCategory::SystemTabletPartitioning:
        case EWorkloadCategory::SystemTabletPreload:
        case EWorkloadCategory::SystemTabletStoreFlush:
        case EWorkloadCategory::SystemArtifactCacheDownload:
        case EWorkloadCategory::UserBatch:
            return EIOCategory::Batch;

        case EWorkloadCategory::UserRealtime:
        case EWorkloadCategory::SystemTabletLogging:
            return EIOCategory::Realtime;

        case EWorkloadCategory::SystemRepair:
            return EIOCategory::Repair;

        case EWorkloadCategory::SystemTabletRecovery:
        case EWorkloadCategory::UserInteractive:
            return EIOCategory::Interactive;

        default:
            // Graceful fallback for possible future extensions of categories.
            return EIOCategory::Batch;
    }
}

void TChunkLocation::IncreaseUsedMemory(
    EIODirection direction,
    EIOCategory category,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    UpdateUsedMemory(direction, category, delta);
}

void TChunkLocation::DecreaseUsedMemory(
    EIODirection direction,
    EIOCategory category,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    UpdateUsedMemory(direction, category, -delta);
}

void TChunkLocation::UpdateUsedMemory(
    EIODirection direction,
    EIOCategory category,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    i64 result;
    result = PerformanceCounters_->UsedMemory[direction][category].fetch_add(delta) + delta;

    YT_TLOG_TRACE("Used memory updated")
        .With("Direction", direction)
        .With("Category", category)
        .With("UsedMemory", result)
        .With("Delta", delta);
}

void TChunkLocation::IncreaseCompletedIOSize(
    EIODirection direction,
    const TWorkloadDescriptor& workloadDescriptor,
    i64 delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto category = ToIOCategory(workloadDescriptor);
    PerformanceCounters_->CompletedIOSize[direction][category].Increment(delta);
}

const IThroughputThrottlerPtr& TChunkLocation::GetInThrottler(const TWorkloadDescriptor& descriptor) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    switch (descriptor.Category) {
        case EWorkloadCategory::SystemRepair:
            return Throttlers_[EChunkLocationThrottlerKind::RepairIn];

        case EWorkloadCategory::SystemReplication:
            return Throttlers_[EChunkLocationThrottlerKind::ReplicationIn];

        case EWorkloadCategory::SystemTabletLogging:
            return Throttlers_[EChunkLocationThrottlerKind::TabletLoggingIn];

        case EWorkloadCategory::SystemTabletCompaction:
        case EWorkloadCategory::SystemTabletPartitioning:
            return Throttlers_[EChunkLocationThrottlerKind::TabletCompactionAndPartitioningIn];

        case EWorkloadCategory::SystemTabletSnapshot:
            return Throttlers_[EChunkLocationThrottlerKind::TabletSnapshotIn];

        case EWorkloadCategory::SystemTabletStoreFlush:
            return Throttlers_[EChunkLocationThrottlerKind::TabletStoreFlushIn];

        default:
            if (IsUncategorizedThrottlerEnabled()) {
                return UncategorizedThrottler_;
            } else {
                return UnlimitedInThrottler_;
            }
    }
}

const IThroughputThrottlerPtr& TChunkLocation::GetOutThrottler(const TWorkloadDescriptor& descriptor) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    switch (descriptor.Category) {
        case EWorkloadCategory::SystemReplication:
            return Throttlers_[EChunkLocationThrottlerKind::ReplicationOut];

        case EWorkloadCategory::SystemRepair:
            return Throttlers_[EChunkLocationThrottlerKind::RepairOut];

        case EWorkloadCategory::SystemTabletCompaction:
        case EWorkloadCategory::SystemTabletPartitioning:
            return Throttlers_[EChunkLocationThrottlerKind::TabletCompactionAndPartitioningOut];

        case EWorkloadCategory::SystemTabletLogging:
            return Throttlers_[EChunkLocationThrottlerKind::TabletLoggingOut];

        case EWorkloadCategory::SystemTabletPreload:
            return Throttlers_[EChunkLocationThrottlerKind::TabletPreloadOut];

        case EWorkloadCategory::SystemTabletRecovery:
            return Throttlers_[EChunkLocationThrottlerKind::TabletRecoveryOut];

        default:
            if (IsUncategorizedThrottlerEnabled()) {
                return UncategorizedThrottler_;
            } else {
                return UnlimitedOutThrottler_;
            }
    }
}

bool TChunkLocation::IsReadThrottling() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto time = PerformanceCounters_->LastReadThrottleTime.load();
    auto config = GetRuntimeConfig();
    return GetCpuInstant() < time + 2 * DurationToCpuDuration(config->ThrottleDuration);
}

bool TChunkLocation::IsWriteThrottling() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto time = PerformanceCounters_->LastWriteThrottleTime.load();
    auto config = GetRuntimeConfig();
    return GetCpuInstant() < time + 2 * DurationToCpuDuration(config->ThrottleDuration);
}

TChunkLocation::TReadThrottlingResult TChunkLocation::CheckReadThrottling(
    const TWorkloadDescriptor& workloadDescriptor,
    bool isProbing,
    bool isReplication) const
{
    auto readQueueSize =
        GetUsedMemory(EIODirection::Read, workloadDescriptor) +
        GetOutThrottler(workloadDescriptor)->GetQueueTotalAmount();

    TError error;
    std::optional<ELocationReadThrottlingReason> reason;

    if (readQueueSize > GetReadThrottlingLimit()) {
        reason = ELocationReadThrottlingReason::WorkloadCategoryPendingIOSizeLimitExceeded;
        error = TError("Pending IO size of workload category exceeds read throttling limit")
            .With("workload_category", workloadDescriptor.Category)
            .With("pending_io_size", readQueueSize)
            .With("read_throttling_limit", GetReadThrottlingLimit());
    } else if (IOEngine_->IsInFlightRequestLimitExceeded()) {
        reason = ELocationReadThrottlingReason::TotalInFlightRequestLimitExceeded;
        error = TError("In flight IO requests count exceeds total request limit")
            .With("in_flight_requests", IOEngine_->GetInFlightRequestCount())
            .With("in_flight_write_requests", IOEngine_->GetInFlightWriteRequestCount())
            .With("in_flight_read_requests", IOEngine_->GetInFlightReadRequestCount())
            .With("total_request_limit", IOEngine_->GetTotalRequestLimit());
    } else if (IOEngine_->IsInFlightReadRequestLimitExceeded()) {
        reason = ELocationReadThrottlingReason::ReadInFlightRequestLimitExceeded;
        error = TError("In flight IO read request count exceeds read request limit")
            .With("in_flight_read_request_count", IOEngine_->GetInFlightReadRequestCount())
            .With("read_requests_limit", IOEngine_->GetReadRequestLimit());
    } else if (i64 usedMemory = GetUsedMemory(EIODirection::Read),
        readMemoryLimit = GetReadMemoryLimit();
        usedMemory > readMemoryLimit)
    {
        reason = ELocationReadThrottlingReason::ReadMemoryLimitExceeded;
        error = TError(
            "Location memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskRead)
            .With("bytes_used", usedMemory)
            .With("bytes_limit", readMemoryLimit);
    } else if (i64 usedMemory = GetUsedMemory(EIODirection::Read) +
            GetUsedMemory(EIODirection::Write),
        memoryLimit = GetTotalMemoryLimit();
        usedMemory > memoryLimit)
    {
        reason = ELocationReadThrottlingReason::TotalMemoryLimitExceeded;
        error = TError(
            "Location memory exceeds memory limit")
            .With("bytes_used", usedMemory)
            .With("bytes_limit", memoryLimit);
    } else if (ReadMemoryTracker_->IsExceeded()) {
        reason = ELocationReadThrottlingReason::ReadMemoryTrackerLimitExceeded;
        error = TError(
            "Memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskRead)
            .With("bytes_used", ReadMemoryTracker_->GetUsed())
            .With("bytes_limit", ReadMemoryTracker_->GetLimit());
    }

    if (!reason && ShouldAlwaysThrottle()) {
        reason = ELocationReadThrottlingReason::AlwaysThrottleLocation;
    }

    if (reason) {
        if (isReplication) {
            ReportThrottledReplicationRead();
        } else if (isProbing) {
            ReportThrottledProbingRead();
        } else {
            ReportThrottledRead(*reason);
        }
    }

    return TReadThrottlingResult{
        .QueueSize = readQueueSize,
        .Error = std::move(error),
        .Reason = reason,
    };
}

void TChunkLocation::ReportThrottledReplicationRead() const
{
    PerformanceCounters_->ReportThrottledReplicationRead();
}

void TChunkLocation::ReportThrottledProbingRead() const
{
    PerformanceCounters_->ReportThrottledProbingRead();
}

void TChunkLocation::ReportThrottledRead(ELocationReadThrottlingReason reason) const
{
    PerformanceCounters_->ReportThrottledRead(reason);
}

void TChunkLocation::ReportThrottledProbingWrite() const
{
    PerformanceCounters_->ReportThrottledProbingWrite();
}

bool TChunkLocation::ShouldAlwaysThrottle() const {
    return DynamicConfigManager_->GetConfig()->DataNode->TestingOptions->AlwaysThrottleLocation;
}

TChunkLocation::TWriteThrottlingResult TChunkLocation::CheckWriteThrottling(
    const TWorkloadDescriptor& workloadDescriptor,
    bool blocksWindowShifted,
    bool withProbing) const
{
    bool memoryOvercommit = false;
    TError error;
    std::optional<ELocationWriteThrottlingReason> reason;

    if (!withProbing && WriteMemoryTracker_->IsExceeded() && blocksWindowShifted) {
        reason = ELocationWriteThrottlingReason::WriteMemoryTrackerLimitExceeded;
        error = TError(
            NChunkClient::EErrorCode::WriteThrottlingActive,
            "Memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskWrite)
            .With("bytes_used", WriteMemoryTracker_->GetUsed())
            .With("bytes_limit", WriteMemoryTracker_->GetLimit());
        memoryOvercommit = true;
    } else if (i64 usedMemory = GetUsedMemory(EIODirection::Write, workloadDescriptor),
        writeMemoryLimit = GetWriteMemoryLimit();
        !withProbing && usedMemory > writeMemoryLimit && blocksWindowShifted)
    {
        reason = ELocationWriteThrottlingReason::WorkloadCategoryWriteMemoryLimitExceeded;
        error = TError(
            NChunkClient::EErrorCode::WriteThrottlingActive,
            "Location memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskWrite)
            .With("bytes_used", usedMemory)
            .With("bytes_limit", writeMemoryLimit);
        memoryOvercommit = true;
    } else if (i64 usedMemory = GetUsedMemory(EIODirection::Write),
        writeMemoryLimit = GetWriteMemoryLimit();
        !withProbing && usedMemory > writeMemoryLimit && blocksWindowShifted)
    {
        reason = ELocationWriteThrottlingReason::WriteMemoryLimitExceeded;
        error = TError(
            NChunkClient::EErrorCode::WriteThrottlingActive,
            "Location memory of category %Qlv exceeds memory limit",
            EMemoryCategory::PendingDiskWrite)
            .With("bytes_used", usedMemory)
            .With("bytes_limit", writeMemoryLimit);
        memoryOvercommit = true;
    } else if (i64 usedMemory = GetUsedMemory(EIODirection::Read) +
            GetUsedMemory(EIODirection::Write),
        memoryLimit = GetTotalMemoryLimit();
        !withProbing && usedMemory > memoryLimit && blocksWindowShifted)
    {
        reason = ELocationWriteThrottlingReason::TotalMemoryLimitExceeded;
        error = TError(
            "Location memory exceeds memory limit")
            .With("bytes_used", usedMemory)
            .With("bytes_limit", memoryLimit);
    } else if (IOEngine_->IsInFlightRequestLimitExceeded()) {
        reason = ELocationWriteThrottlingReason::TotalInFlightRequestLimitExceeded;
        error = TError(
            NChunkClient::EErrorCode::WriteThrottlingActive,
            "In flight IO requests count exceeds total request limit")
            .With("in_flight_requests", IOEngine_->GetInFlightRequestCount())
            .With("in_flight_write_requests", IOEngine_->GetInFlightWriteRequestCount())
            .With("in_flight_read_requests", IOEngine_->GetInFlightReadRequestCount())
            .With("total_request_limit", IOEngine_->GetTotalRequestLimit());
    } else if (IOEngine_->IsInFlightWriteRequestLimitExceeded()) {
        reason = ELocationWriteThrottlingReason::WriteInFlightRequestLimitExceeded;
        error = TError(
            NChunkClient::EErrorCode::WriteThrottlingActive,
            "In flight IO write request count exceeds write request limit")
            .With("in_flight_write_requests", IOEngine_->GetInFlightWriteRequestCount())
            .With("write_request_limit", IOEngine_->GetWriteRequestLimit());
    }

    if (!reason && ShouldAlwaysThrottle()) {
        reason = ELocationWriteThrottlingReason::AlwaysThrottleLocation;
        error = TError("Location is forced to always throttle (testing option)");
    }

    return TWriteThrottlingResult{
        .MemoryOvercommit = memoryOvercommit,
        .Error = std::move(error),
        .Reason = reason,
    };
}

TChunkLocation::TWriteThrottlingResult TChunkLocation::CheckWriteThrottling(
    TChunkId chunkId,
    const TWorkloadDescriptor& workloadDescriptor,
    bool blocksWindowShifted,
    bool withProbing) const
{
    auto diskThrottlingResult = CheckWriteThrottling(workloadDescriptor, blocksWindowShifted, withProbing);

    if (diskThrottlingResult.IsEnabled() &&
        diskThrottlingResult.MemoryOvercommit &&
        ChunkStoreHost_->CanPassSessionOutOfTurn(chunkId))
    {
        YT_TLOG_WARNING("Session passed out of turn with possible overcommit")
            .With("ChunkId", chunkId);
        diskThrottlingResult.Reason.reset();
    }

    if (diskThrottlingResult.IsEnabled()) {
        ReportThrottledWrite(*diskThrottlingResult.Reason);
    }

    return diskThrottlingResult;
}

void TChunkLocation::ReportThrottledWrite(ELocationWriteThrottlingReason reason) const
{
    PerformanceCounters_->ReportThrottledWrite(reason);
}

i64 TChunkLocation::GetReadThrottlingLimit() const
{
    const auto& config = ChunkContext_->DataNodeConfig;
    auto limit = DynamicConfigManager_->GetConfig()->DataNode->DiskReadThrottlingLimit;
    return limit.value_or(config->DiskReadThrottlingLimit);
}

i64 TChunkLocation::GetWriteThrottlingLimit() const
{
    const auto& config = ChunkContext_->DataNodeConfig;
    auto limit = DynamicConfigManager_->GetConfig()->DataNode->DiskWriteThrottlingLimit;
    return limit.value_or(config->DiskWriteThrottlingLimit);
}

void TChunkLocation::UpdateMediumTag()
{
    TChunkLocationBase::UpdateMediumTag(GetMediumName());
}

void TChunkLocation::UpdateMediumDescriptor(const NChunkClient::TMediumDescriptorPtr& newDescriptor, bool onInitialize)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);
    YT_VERIFY(newDescriptor->GetIndex() != GenericMediumIndex);

    auto oldDescriptor = MediumDescriptor_.Exchange(newDescriptor);

    if (newDescriptor == oldDescriptor) {
        return;
    }

    if (*newDescriptor == *oldDescriptor) {
        return;
    }

    UpdateMediumTag();
    if (ChunkStore_ && newDescriptor->GetIndex() != oldDescriptor->GetIndex()) {
        ChunkStore_->ChangeLocationMedium(this, oldDescriptor->GetIndex());
    }

    YT_TLOG_INFO("Location medium descriptor updated")
        .With("OnInitialize", onInitialize)
        .With("LocationId", GetId())
        .With("LocationUuid", GetUuid())
        .With("LocationIndex", GetIndex())
        .With("MediumName", newDescriptor->Name())
        .With("MediumIndex", newDescriptor->GetIndex())
        .With("Priority", newDescriptor->GetPriority());
}

const TChunkStorePtr& TChunkLocation::GetChunkStore() const
{
    return ChunkStore_;
}

NNode::TBriefChunkLocationConfig TChunkLocation::GetBriefConfig() const
{
    YT_VERIFY(DynamicConfigManager_);

    return {
        .AbortOnLocationDisabled = DynamicConfigManager_->GetConfig()->DataNode->AbortOnLocationDisabled,
    };
}

TChunkLocationConfigPtr TChunkLocation::GetStaticConfig() const
{
    return StaticPointerCast<TChunkLocationConfig>(TChunkLocationBase::GetStaticConfig());
}

////////////////////////////////////////////////////////////////////////////////

class TStoreLocation::TIOStatisticsProvider
    : public NProfiling::ISensorProducer
{
public:
    TIOStatisticsProvider(
        TWeakPtr<TStoreLocation> storeLocation,
        TStoreLocationConfigPtr config,
        NIO::IIOEnginePtr ioEngine,
        TClusterNodeDynamicConfigManagerPtr dynamicConfigManager,
        NProfiling::TProfiler profiler,
        TLogger logger)
        : MaxWriteRateByDwpd_(config->MaxWriteRateByDwpd)
        , StoreLocation_(storeLocation)
        , IOEngine_(std::move(ioEngine))
        , Logger(std::move(logger))
        , UpdateStatisticsTimeout_(dynamicConfigManager->GetConfig()->DataNode->IOStatisticsUpdateTimeout)
        , LastUpdateTime_(GetCpuInstant())
        , LastCounters_(GetCounters())
    {
        try {
            if (config->DeviceName != TStoreLocationConfig::UnknownDeviceName) {
                DeviceId_ = GetBlockDeviceId(config->DeviceName);
            } else {
                DeviceId_ = NFS::GetDeviceId(config->Path);
            }
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to get location device id")
                .With("LocationPath", config->Path)
                .With("DeviceName", config->DeviceName)
                .With(ex);
        }

        dynamicConfigManager->SubscribeBeforeConfigChanged(
            BIND(&TIOStatisticsProvider::OnDynamicConfigChanged, MakeWeak(this)));

        profiler.AddProducer("", MakeStrong(this));
    }

    TIOStatistics Get()
    {
        // Concurrent callers use the last snapshot instead of spinning on disk IO.
        if (auto updateGuard = TTryGuard(UpdateLock_)) {
            if (CpuDurationToDuration(GetCpuInstant() - LastUpdateTime_) > UpdateStatisticsTimeout_.load()) {
                Update();
            }
        }

        auto guard = Guard(CountersLock_);
        return Statistics_;
    }

private:
    const i64 MaxWriteRateByDwpd_;
    const TWeakPtr<TStoreLocation> StoreLocation_;
    const NIO::IIOEnginePtr IOEngine_;
    const TLogger Logger;

    std::atomic<TDuration> UpdateStatisticsTimeout_;

    struct TCounters
    {
        i64 FilesystemRead = 0;
        i64 FilesystemWritten = 0;
        std::optional<i64> DiskRead;
        std::optional<i64> DiskWritten;
    };

    YT_DECLARE_SPIN_LOCK(TSpinLock, UpdateLock_);
    YT_DECLARE_SPIN_LOCK(TSpinLock, CountersLock_);
    std::optional<NFS::TDeviceId> DeviceId_;
    TCpuInstant LastUpdateTime_;
    TCounters LastCounters_;
    TIOStatistics Statistics_;

    bool ErrorLogged_ = false;

    TCounters GetCounters() const
    {
        auto counters = TCounters{
            .FilesystemRead = IOEngine_->GetTotalReadBytes(),
            .FilesystemWritten = IOEngine_->GetTotalWrittenBytes(),
        };

        if (DeviceId_) {
            try {
                if (auto stat = NYT::GetBlockDeviceStat(*DeviceId_)) {
                    counters.DiskRead = stat->SectorsRead * UnixSectorSize;
                    counters.DiskWritten = stat->SectorsWritten * UnixSectorSize;
                } else {
                    YT_TLOG_WARNING("Missing disk statistics")
                        .With("DeviceId", *DeviceId_)
                        .With("Func", "GetCounters");
                }
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to get disk statistics")
                    .With("Func", "GetCounters")
                    .With(ex);
            }
        }

        return counters;
    }

    static i64 CalculateRate(i64 oldValue, i64 newValue, TDuration duration)
    {
        auto seconds = static_cast<double>(duration.MicroSeconds()) / 1'000'000;
        return static_cast<i64>(std::max<i64>(0, (newValue - oldValue)) / seconds);
    }

    void Update()
    {
        auto currentCounters = GetCounters();
        auto now = GetCpuInstant();
        auto duration = CpuDurationToDuration(now - LastUpdateTime_);

        auto guard = Guard(CountersLock_);
        Statistics_.FilesystemReadRate = CalculateRate(
            /*oldValue*/ LastCounters_.FilesystemRead,
            /*newValue*/ currentCounters.FilesystemRead,
            duration);
        Statistics_.FilesystemWriteRate = CalculateRate(
            /*oldValue*/ LastCounters_.FilesystemWritten,
            /*newValue*/ currentCounters.FilesystemWritten,
            duration);
        if (LastCounters_.DiskRead && currentCounters.DiskRead) {
            Statistics_.DiskReadRate = CalculateRate(
                /*oldValue*/ *LastCounters_.DiskRead,
                /*newValue*/ *currentCounters.DiskRead,
                duration);
            Statistics_.DiskWriteRate = CalculateRate(
                /*oldValue*/ *LastCounters_.DiskWritten,
                /*newValue*/ *currentCounters.DiskWritten,
                duration);
        }

        // A failed disk sample invalidates the baseline, but preserves the last rate.
        LastUpdateTime_ = now;
        LastCounters_ = currentCounters;
    }

    void OnDynamicConfigChanged(
        const TClusterNodeDynamicConfigPtr& /*oldConfig*/,
        const TClusterNodeDynamicConfigPtr& newConfig)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        UpdateStatisticsTimeout_.store(newConfig->DataNode->IOStatisticsUpdateTimeout);
    }

    void CollectSensors(ISensorWriter* writer) override
    {
        if (DeviceId_) {
            try {
                if (auto stat = GetBlockDeviceStat(*DeviceId_)) {
                    writer->AddCounter(
                        "/disk/read_bytes",
                        stat->SectorsRead * UnixSectorSize);

                    writer->AddCounter(
                        "/disk/written_bytes",
                        stat->SectorsWritten * UnixSectorSize);

                    writer->AddGauge(
                        "/disk/io_in_progress",
                        stat->IOCurrentlyInProgress);
                } else {
                    YT_TLOG_WARNING("Missing disk statistics")
                        .With("DeviceId", *DeviceId_)
                        .With("Func", "CollectSensors");
                }
            } catch (const std::exception& ex) {
                if (!ErrorLogged_) {
                    YT_TLOG_ERROR("Failed to get disk statistics")
                        .With("Func", "CollectSensors")
                        .With(ex);
                    ErrorLogged_ = true;
                }
            }
        }

        if (auto storeLocation = StoreLocation_.Lock()) {
            writer->AddGauge(
                "/alive",
                storeLocation->IsEnabled());

            if (!storeLocation->IsEnabled()) {
                writer->PushTag(TTag{"error_code", ToString(static_cast<int>(storeLocation->GetLocationDisableError().GetNonTrivialCode()))});
                writer->AddGauge(
                    "/disabled",
                    !storeLocation->IsEnabled());
                writer->PopTag();
            }
        }

        writer->AddGauge(
            "/disk/max_write_rate_by_dwpd",
            MaxWriteRateByDwpd_);
    }
};

////////////////////////////////////////////////////////////////////////////////

TStoreLocation::TStoreLocation(
    std::string id,
    TStoreLocationConfigPtr config,
    TClusterNodeDynamicConfigManagerPtr dynamicConfigManager,
    TChunkStorePtr chunkStore,
    TChunkContextPtr chunkContext,
    IChunkStoreHostPtr chunkStoreHost)
    : TChunkLocation(
        ELocationType::Store,
        std::move(id),
        config,
        std::move(dynamicConfigManager),
        std::move(chunkStore),
        std::move(chunkContext),
        std::move(chunkStoreHost))
    , StaticConfig_(config)
    , JournalManager_(CreateJournalManager(
        BuildJournalManagerConfig(ChunkContext_->DataNodeConfig, config),
        this,
        ChunkContext_,
        ChunkStoreHost_->GetNodeMemoryUsageTracker()))
    , TrashCheckQueue_(New<TActionQueue>(Format("Trash:%v", Id_)))
    , TrashCheckExecutor_(New<TPeriodicExecutor>(
        TrashCheckQueue_->GetInvoker(),
        BIND(&TStoreLocation::OnCheckTrash, MakeWeak(this)),
        config->TrashCheckPeriod))
    , IOStatisticsProvider_(New<TIOStatisticsProvider>(
        MakeWeak(this),
        config,
        GetIOEngine(),
        DynamicConfigManager_,
        Profiler_,
        Logger))
    , RuntimeConfig_(config)
{ }

TStoreLocation::~TStoreLocation() = default;

const TStoreLocationConfigPtr& TStoreLocation::GetStaticConfig() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return StaticConfig_;
}

double TStoreLocation::GetIOWeight() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (!CheckWritable().IsOK()) {
        return 0;
    }

    if (auto evaluator = IOWeightEvaluator_.Acquire()) {
        auto value = EvaluateIOWeight(evaluator);
        return value.ValueOrDefault(1.);
    } else {
        return GetStaticConfig()->IOWeight;
    }
}

TErrorOr<double> TStoreLocation::EvaluateIOWeight(const NOrm::NQuery::IExpressionEvaluatorPtr& evaluator) const
{
    auto rowBuffer = New<NTableClient::TRowBuffer>();
    auto value = evaluator->Evaluate({
            // stat
            BuildYsonStringFluently().BeginMap()
                .Item("available_space").Value(GetAvailableSpace())
                .Item("used_space").Value(GetUsedSpace())
            .EndMap(),
            // location
            BuildYsonStringFluently().BeginMap()
                .Item("id").Value(GetId())
            .EndMap(),
        }, rowBuffer);

    if (value.IsOK() && value.Value().Type == NTableClient::EValueType::Double) {
        return value.Value().Data.Double;
    } else {
        return TError("Failure in evaluation of IO weight formula").WithIf(!value.IsOK(), value);
    }
}

void TStoreLocation::UpdateIOWeightEvaluator(const std::optional<std::string>& formula)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (formula) {
        auto evaluator = NOrm::NQuery::CreateOrmExpressionEvaluator(
            NQueryClient::ParseSource(*formula, NQueryClient::EParseMode::Expression),
            {"/stat", "/location"});
        EvaluateIOWeight(evaluator).ThrowOnError();

        IOWeightEvaluator_ = std::move(evaluator);
    } else {
        IOWeightEvaluator_.Reset();
    }
}

TStoreLocationConfigPtr TStoreLocation::GetRuntimeConfig() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return RuntimeConfig_.Acquire();
}

void TStoreLocation::Reconfigure(TStoreLocationConfigPtr config)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TChunkLocation::Reconfigure(config);

    UpdateIOWeightEvaluator(config->IOWeightFormula);

    JournalManager_->Reconfigure(BuildJournalManagerConfig(ChunkContext_->DataNodeConfig, config));

    TrashCheckExecutor_->SetPeriod(config->TrashCheckPeriod);

    RuntimeConfig_.Store(std::move(config));
}

const IJournalManagerPtr& TStoreLocation::GetJournalManager()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return JournalManager_;
}

i64 TStoreLocation::GetLowWatermarkSpace() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->LowWatermark;
}

i64 TStoreLocation::GetMaxWriteRateByDwpd() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return config->MaxWriteRateByDwpd;
}

bool TStoreLocation::IsTrashScanStopped() const
{
    auto dynamicValue = DynamicConfigManager_->GetConfig()->DataNode->TestingOptions->EnableTrashScanningBarrier;
    auto staticValue = ChunkStore_->GetStaticDataNodeConfig()->EnableTrashScanningBarrier;
    return dynamicValue.value_or(staticValue);
}

bool TStoreLocation::IsFull() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto available = GetAvailableSpace();
    auto config = GetRuntimeConfig();
    auto watermark = Full_.load() ? config->LowWatermark : config->HighWatermark;
    auto full = available < watermark;
    auto expected = !full;
    if (Full_.compare_exchange_strong(expected, full)) {
        YT_TLOG_DEBUG("Location fullness changed")
            .With("Full", full)
            .With("AvailableSpace", available)
            .With("WatermarkSpace", watermark);
    }
    return full;
}

bool TStoreLocation::HasEnoughSpace(i64 size) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();
    return GetAvailableSpace() - size >= config->DisableWritesWatermark;
}

void TStoreLocation::RemoveChunkFiles(TChunkId chunkId, bool force)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto config = GetRuntimeConfig();

    if (force || config->MaxTrashTtl == TDuration::Zero()) {
        RemoveChunkFilesPermanently(chunkId);
    } else {
        MoveChunkFilesToTrash(chunkId);
    }
}

TJournalManagerConfigPtr TStoreLocation::BuildJournalManagerConfig(
    const TDataNodeConfigPtr& dataNodeConfig,
    const TStoreLocationConfigPtr& storeLocationConfig)
{
    auto journalManagerConfig = CloneYsonStruct(TJournalManagerConfigPtr(dataNodeConfig));
    journalManagerConfig->MultiplexedChangelog = UpdateYsonStruct(dataNodeConfig->MultiplexedChangelog, storeLocationConfig->MultiplexedChangelog);
    journalManagerConfig->HighLatencySplitChangelog = UpdateYsonStruct(dataNodeConfig->HighLatencySplitChangelog, storeLocationConfig->HighLatencySplitChangelog);
    journalManagerConfig->LowLatencySplitChangelog = UpdateYsonStruct(dataNodeConfig->LowLatencySplitChangelog, storeLocationConfig->LowLatencySplitChangelog);
    return journalManagerConfig;
}

void TStoreLocation::UpdateTrashChunkCount(int delta)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TrashChunkCount_ += delta;
}

int TStoreLocation::GetTrashChunkCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return TrashChunkCount_;
}

void TStoreLocation::UpdateTrashSpace(i64 size)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TrashSpace_ += size;
}

i64 TStoreLocation::GetTrashSpace() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return TrashSpace_.load();
}

std::string TStoreLocation::GetTrashPath() const
{
    return NFS::CombinePaths(GetPath(), TrashDirectory);
}

std::string TStoreLocation::GetTrashChunkPath(TChunkId chunkId) const
{
    return NFS::CombinePaths(GetTrashPath(), GetRelativeChunkPath(chunkId));
}

void TStoreLocation::RegisterTrashChunk(TChunkId chunkId)
{
    try {
        auto timestamp = TInstant::Zero();
        i64 diskSpace = 0;
        auto partNames = GetChunkPartNames(chunkId);
        for (const auto& name : partNames) {
            auto directory = NFS::GetDirectoryName(GetTrashChunkPath(chunkId));
            auto fileName = NFS::CombinePaths(directory, name);
            if (NFS::Exists(fileName)) {
                auto statistics = NFS::GetPathStatistics(fileName);
                timestamp = std::max(timestamp, statistics.ModificationTime);
                diskSpace += statistics.Size;
            }
        }

        {
            auto guard = Guard(TrashMapSpinLock_);
            TrashMap_.emplace(timestamp, TTrashChunkEntry{chunkId, diskSpace});
        }

        UpdateTrashChunkCount(+1);
        UpdateTrashSpace(+diskSpace);

        YT_TLOG_DEBUG("Trash chunk registered")
            .With("ChunkId", chunkId)
            .With("Timestamp", timestamp)
            .With("DiskSpace", diskSpace);
    } catch (const std::exception& ex) {
        // This is racy, trash file can be removed anytime.
        YT_TLOG_WARNING("Failed to register trash chunk")
            .With("ChunkId", chunkId)
            .With(ex);
    }
}

void TStoreLocation::OnCheckTrash()
{
    if (!IsEnabled())
        return;

    try {
        CheckTrashTtl();
        CheckTrashWatermark();
    } catch (const std::exception& ex) {
        auto error = TError("Error checking trash")
            .With(ex);
        ScheduleDisable(error);
    }
}

void TStoreLocation::CheckTrashTtl()
{
    auto config = GetRuntimeConfig();
    auto deadline = TInstant::Now() - config->MaxTrashTtl;
    while (!IsShutdownStarted()) {
        TTrashChunkEntry entry;
        {
            auto guard = Guard(TrashMapSpinLock_);
            if (TrashMap_.empty())
                break;
            auto it = TrashMap_.begin();
            if (it->first >= deadline)
                break;
            entry = it->second;
            TrashMap_.erase(it);
        }
        RemoveTrashFiles(entry);
        UpdateTrashChunkCount(-1);
        UpdateTrashSpace(-entry.DiskSpace);
    }
}

void TStoreLocation::CheckTrashWatermark()
{
    if (IsShutdownStarted()) {
        return;
    }

    auto config = GetRuntimeConfig();

    bool needsCleanup;
    i64 availableSpace;
    {
        auto guard = Guard(TrashMapSpinLock_);
        // NB: Available space includes trash disk space.
        availableSpace = GetAvailableSpace() - GetTrashSpace();
        needsCleanup = availableSpace < config->TrashCleanupWatermark && !TrashMap_.empty();
    }

    if (!needsCleanup) {
        return;
    }

    YT_TLOG_INFO("Low available disk space, starting trash cleanup")
        .With("AvailableSpace", availableSpace);

    while (!IsShutdownStarted() && availableSpace < config->TrashCleanupWatermark) {
        TTrashChunkEntry entry;
        {
            auto guard = Guard(TrashMapSpinLock_);
            if (TrashMap_.empty()) {
                break;
            }
            auto it = TrashMap_.begin();
            entry = it->second;
            TrashMap_.erase(it);
        }
        RemoveTrashFiles(entry);
        UpdateTrashChunkCount(-1);
        UpdateTrashSpace(-entry.DiskSpace);
        availableSpace += entry.DiskSpace;
    }

    YT_TLOG_INFO("Finished trash cleanup")
        .With("AvailableSpace", availableSpace);
}

void TStoreLocation::RemoveTrashFiles(const TTrashChunkEntry& entry)
{
    auto partNames = GetChunkPartNames(entry.ChunkId);
    for (const auto& name : partNames) {
        auto directory = NFS::GetDirectoryName(GetTrashChunkPath(entry.ChunkId));
        auto fileName = NFS::CombinePaths(directory, name);
        if (NFS::Exists(fileName)) {
            NFS::Remove(fileName);
        }
    }

    YT_TLOG_DEBUG("Trash chunk removed")
        .With("ChunkId", entry.ChunkId)
        .With("DiskSpace", entry.DiskSpace);
}

void TStoreLocation::MoveChunkFilesToTrash(TChunkId chunkId)
{
    try {
        YT_TLOG_DEBUG("Started moving chunk files to trash")
            .With("ChunkId", chunkId);

        auto partNames = GetChunkPartNames(chunkId);
        auto directory = NFS::GetDirectoryName(GetChunkPath(chunkId));
        auto trashDirectory = NFS::GetDirectoryName(GetTrashChunkPath(chunkId));

        for (const auto& name : partNames) {
            auto srcFileName = NFS::CombinePaths(directory, name);
            auto dstFileName = NFS::CombinePaths(trashDirectory, name);
            if (NFS::Exists(srcFileName)) {
                NFS::Replace(srcFileName, dstFileName);
                NFS::Touch(dstFileName);
            }
        }

        YT_TLOG_DEBUG("Finished moving chunk files to trash")
            .With("ChunkId", chunkId);

        RegisterTrashChunk(chunkId);

        UnlockChunk(chunkId);
    } catch (const std::exception& ex) {
        auto error = TError(
            NChunkClient::EErrorCode::IOError,
            "Error moving chunk %v to trash",
            chunkId)
            .With(ex);
        ScheduleDisable(error);
    }
}

void TStoreLocation::RemoveLocationChunks()
{
    YT_ASSERT_INVOKER_AFFINITY(GetAuxPoolInvoker());

    auto state = GetState();
    YT_TLOG_FATAL_IF(
        state != ELocationState::Disabling,
        "Remove location chunks should be called when state is equal to ELocationState::Disabling");

    auto locationChunks = ChunkStore_->GetLocationChunks(MakeStrong(this));

    try {
        for (const auto& chunk : locationChunks) {
            ChunkStore_->UnregisterChunk(chunk);
        }
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Cannot complete unregister chunk futures")
            .With(ex);
    }
}

bool TStoreLocation::ScheduleDisable(const TError& reason)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (!ChangeState(ELocationState::Disabling, ELocationState::Enabled)) {
        return false;
    }

    YT_TLOG_WARNING("Disabling location")
        .With("LocationUuid", GetUuid())
        .With("LocationIndex", GetIndex())
        .With(reason);

    // No new actions can appear here. Please see TDiskLocation::RegisterAction.
    auto error = TError(NChunkClient::EErrorCode::LocationDisabled,
        "Chunk location at %v is disabled", GetPath())
        .With("location_uuid", GetUuid())
        .With("location_path", GetPath())
        .With("location_disk", StaticConfig_->DeviceName)
        .With(reason);
    LocationDisabledAlert_.Store(error);

    auto dynamicConfig = DynamicConfigManager_->GetConfig()->DataNode;

    if (dynamicConfig->AbortOnLocationDisabled) {
        // Program abort.
        CreateDisableLockFile(reason);
    }

    YT_UNUSED_FUTURE(BIND([=, this, this_ = MakeStrong(this)] {
        try {
            CreateDisableLockFile(reason);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Creating disable lock file failed")
                .With(ex);
        }

        try {
            // Fast removal of chunks is necessary to avoid problems with access to chunks on the node.
            RemoveLocationChunks();
            ChunkStoreHost_->ScheduleMasterHeartbeat();

            ChunkStoreHost_->CancelLocationSessions(MakeStrong(static_cast<TChunkLocation*>(this)));

            WaitFor(BIND(&TStoreLocation::SynchronizeActions, MakeStrong(this))
                .AsyncVia(GetAuxPoolInvoker())
                .Run())
                .ThrowOnError();

            // Additional removal of chunks that were recorded in unfinished sessions.
            RemoveLocationChunks();

            WaitFor(HealthChecker_->Stop())
                .ThrowOnError();

            UnlockChunkLocks();
            ResetLocationStatistic();
            ChunkStoreHost_->ScheduleMasterHeartbeat();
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

i64 TStoreLocation::GetAdditionalSpace() const
{
    return GetTrashSpace();
}

std::optional<TChunkDescriptor> TStoreLocation::RepairBlobChunk(TChunkId chunkId)
{
    auto fileName = GetChunkPath(chunkId);
    auto trashFileName = GetTrashChunkPath(chunkId);

    auto dataFileName = fileName;
    auto metaFileName = fileName + ChunkMetaSuffix;

    auto trashDataFileName = trashFileName;
    auto trashMetaFileName = trashFileName + ChunkMetaSuffix;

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
        // EXT4 specific thing.
        // See https://bugs.launchpad.net/ubuntu/+source/linux/+bug/317781
        YT_TLOG_WARNING("Chunk meta file is empty, removing chunk files")
            .With("MetaFileName", metaFileName);
        NFS::Remove(dataFileName);
        NFS::Remove(metaFileName);
    } else if (!hasMeta && hasData) {
        YT_TLOG_WARNING("Chunk meta file is missing, moving data file to trash")
            .With("MetaFileName", metaFileName)
            .With("DataFileName", dataFileName);
        NFS::Replace(dataFileName, trashDataFileName);
    } else if (!hasData && hasMeta) {
        YT_TLOG_WARNING("Chunk data file is missing, moving meta file to trash")
            .With("DataFileName", dataFileName)
            .With("MetaFileName", metaFileName);
        NFS::Replace(metaFileName, trashMetaFileName);
    }
    return {};
}

std::optional<TChunkDescriptor> TStoreLocation::RepairJournalChunk(TChunkId chunkId)
{
    auto fileName = GetChunkPath(chunkId);
    auto trashFileName = GetTrashChunkPath(chunkId);

    auto dataFileName = fileName;
    auto indexFileName = fileName + "." + ChangelogIndexExtension;
    auto sealedFileName = fileName + "." + SealedFlagExtension;

    auto trashIndexFileName = trashFileName + "." + ChangelogIndexExtension;
    auto trashSealedFileName = trashFileName + "." + SealedFlagExtension;

    bool hasData = NFS::Exists(dataFileName);
    bool hasIndex = NFS::Exists(indexFileName);
    bool hasSealed = NFS::Exists(sealedFileName);

    if (hasData) {
        const auto& dispatcher = ChunkContext_->JournalDispatcher;

        TChunkDescriptor descriptor;
        descriptor.Id = chunkId;

        if (dispatcher->IsJournalSealed(this, chunkId)) {
            // TODO(akozhikhov): Include index data size too.
            descriptor.DiskSpace = NFS::GetPathStatistics(dataFileName).Size;
            descriptor.Sealed = true;
            descriptor.RowCount = -1;
            descriptor.OpeningDelayed = true;

            YT_TLOG_DEBUG("Created journal chunk descriptor with delayed opening")
                .With("ChunkId", chunkId)
                .With("DiskSpace", descriptor.DiskSpace);
        } else {
            // NB: This also creates the index file, if missing.
            auto changelog = WaitFor(dispatcher->OpenJournal(this, chunkId))
                .ValueOrThrow();

            descriptor.DiskSpace = changelog->GetDataSize();
            descriptor.RowCount = changelog->GetRecordCount();
            descriptor.Sealed = false;
        }

        return descriptor;
    }

    if (hasIndex) {
        YT_TLOG_WARNING("Journal data file is missing, moving index file to trash")
            .With("DataFileName", dataFileName)
            .With("IndexFileName", indexFileName);
        NFS::Replace(indexFileName, trashIndexFileName);
    }

    if (hasSealed) {
        YT_TLOG_WARNING("Journal data file is missing, moving seal file to trash")
            .With("DataFileName", dataFileName)
            .With("SealedFileName", sealedFileName);
        NFS::Replace(sealedFileName, trashSealedFileName);
    }

    return {};
}

std::optional<TChunkDescriptor> TStoreLocation::RepairChunk(TChunkId chunkId)
{
    std::optional<TChunkDescriptor> optionalDescriptor;
    auto chunkType = TypeFromId(DecodeChunkId(chunkId).Id);

    const auto& masterCellTags = ChunkStoreHost_->GetMasterCellTags();

    auto chunkMasterCellTag = CellTagFromId(chunkId);
    if (!masterCellTags.contains(chunkMasterCellTag)) {
        YT_TLOG_DEBUG("Chunk from unknown master was scanned")
            .With("ChunkId", chunkId)
            .With("MasterCellTag", chunkMasterCellTag);
    }

    switch (chunkType) {
        case EObjectType::Chunk:
        case EObjectType::ErasureChunk:
            optionalDescriptor = RepairBlobChunk(chunkId);
            break;

        case EObjectType::JournalChunk:
        case EObjectType::ErasureJournalChunk:
            optionalDescriptor = RepairJournalChunk(chunkId);
            break;

        default:
            YT_TLOG_WARNING("Invalid chunk type, skipped")
                .With("ChunkId", chunkId)
                .With("ChunkType", chunkType);
            break;
    }
    return optionalDescriptor;
}

std::vector<std::string> TStoreLocation::GetChunkPartNames(TChunkId chunkId) const
{
    std::string primaryName = ToString(chunkId);
    switch (TypeFromId(DecodeChunkId(chunkId).Id)) {
        case EObjectType::Chunk:
        case EObjectType::ErasureChunk:
            return {
                primaryName,
                primaryName + ChunkMetaSuffix
            };

        case EObjectType::JournalChunk:
        case EObjectType::ErasureJournalChunk:
            return {
                primaryName,
                primaryName + "." + ChangelogIndexExtension,
                primaryName + "." + SealedFlagExtension
            };

        case EObjectType::NbdChunk:
            return {primaryName};

        default:
            YT_ABORT();
    }
}

bool TStoreLocation::ShouldSkipFileName(const std::string& fileName) const
{
    if (TChunkLocation::ShouldSkipFileName(fileName)) {
        return true;
    }

    // Skip trash directory.
    if (fileName.starts_with(TrashDirectory + LOCSLASH_S))
        return true;

    // Skip multiplexed directory.
    if (fileName.starts_with(MultiplexedDirectory + LOCSLASH_S))
        return true;

    return false;
}

void TStoreLocation::DoScanTrash()
{
    while (IsTrashScanStopped()) {
        TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
    }

    YT_TLOG_INFO("Started scanning location trash");

    THashSet<TChunkId> trashChunkIds;
    {
        // Enumerate files under the location's trash directory.
        // Note that some of them might have just been moved there during repair.
        auto fileNames = NFS::EnumerateFiles(GetTrashPath(), std::numeric_limits<int>::max());

        for (const auto& fileName : fileNames) {
            TChunkId chunkId;
            auto bareFileName = NFS::GetFileNameWithoutExtension(fileName);
            if (!TChunkId::FromString(bareFileName, &chunkId)) {
                YT_TLOG_ERROR("Unrecognized file in location trash directory")
                    .With("FileName", fileName);
                continue;
            }
            trashChunkIds.insert(chunkId);
        }

        for (auto chunkId : trashChunkIds) {
            RegisterTrashChunk(chunkId);
        }
    }

    YT_TLOG_INFO("Finished scanning location trash")
        .With("ChunkCount", trashChunkIds.size());
}

void TStoreLocation::DoAsyncScanTrash()
{
    BIND(&TStoreLocation::DoScanTrash, MakeStrong(this))
        .AsyncVia(GetAuxPoolInvoker())
        .Run()
        .Subscribe(BIND([this, this_ = MakeStrong(this)] (const TError& error) {
            if (error.IsOK()) {
                TrashCheckExecutor_->Start();
            } else {
                YT_TLOG_ERROR("Error scanning location trash")
                    .With(error);
            }
        }));
}

std::vector<TChunkDescriptor> TStoreLocation::DoScan()
{
    ForceHashDirectories(GetTrashPath());

    auto result = TChunkLocation::DoScan();

    DoAsyncScanTrash();

    return result;
}

void TStoreLocation::DoStart()
{
    TChunkLocation::DoStart();

    JournalManager_->Initialize();
}

TStoreLocation::TIOStatistics TStoreLocation::GetIOStatistics() const
{
    return IOStatisticsProvider_->Get();
}

TError TStoreLocation::CheckWritable() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (!IsEnabled()) {
        return TError("Location is disabled");
    }

    if (IsFull()) {
        return TError("Location is full");
    }

    if (IsSick()) {
        return TError("Location is sick");
    }

    if (AreWriteSessionsDisabled()) {
        return TError("Write sessions are disabled for this location");
    }

    if (DynamicConfigManager_->GetConfig()->DataNode->EnableWriteThrottlingWritableCheck.value_or(false)) {
        auto throttlingResult = CheckWriteThrottling(TWorkloadDescriptor{}, /*blocksWindowShifted*/ true, /*withProbing*/ false);
        if (throttlingResult.IsEnabled()) {
            return throttlingResult.Error;
        }
    } else {
        auto memoryUsage = GetMaxUsedMemory(EIODirection::Write);
        auto memoryLimit = GetWriteThrottlingLimit();
        if (memoryUsage > memoryLimit) {
            return TError("Location is throttling due to IO writer queue memory limit violation");
        }
    }

    return TError();
}

bool TStoreLocation::AreWriteSessionsDisabled() const
{
    return WriteSessionsDisabled_.load();
}

void TStoreLocation::SetWriteSessionsDisabled(bool disabled)
{
    WriteSessionsDisabled_.store(disabled);
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TStoreLocation& location, IYsonConsumer* consumer)
{
    NYT::NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("location_uuid").Value(location.GetUuid())
            .Item("index").Value(location.GetIndex())
            .Item("path").Value(location.GetPath())
            .Item("disk_family").Value(location.GetDiskFamily())
            .Item("medium").Value(location.GetMediumName())
            .Item("chunk_count").Value(location.GetChunkCount())
        .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDataNode
