#include "materialized_view_coordinator.h"

#include "broker_topic.h"
#include "config.h"
#include "cypress_object_repository.h"
#include "helpers.h"
#include "host.h"
#include "storage_yt_materialized_view.h"

#include <yt/chyt/client/query_service_proxy.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/client/queue_client/consumer_client.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/actions/current_invoker.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/rpc/helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Storages/MaterializedView/RefreshSchedule.h>

#include <util/random/random.h>

#include <algorithm>
#include <atomic>
#include <numeric>
#include <span>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NApi::NNative;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ClickHouseYtLogger;

namespace {

NTabletClient::ETabletState GetConsumerTabletState(
    const NNative::IClientPtr& client,
    const TYPath& consumerPath)
{
    return ConvertTo<NTabletClient::ETabletState>(
        WaitFor(client->GetNode(consumerPath + "/@tablet_state"))
            .ValueOrThrow());
}

void MountConsumerAndWait(
    const NNative::IClientPtr& client,
    const TYPath& consumerPath,
    TDuration timeout)
{
    auto deadline = TInstant::Now() + timeout;

    if (GetConsumerTabletState(client, consumerPath) == NTabletClient::ETabletState::Mounted) {
        return;
    }

    WaitFor(client->MountTable(consumerPath)).ThrowOnError();

    while (GetConsumerTabletState(client, consumerPath) != NTabletClient::ETabletState::Mounted) {
        THROW_ERROR_EXCEPTION_IF(TInstant::Now() >= deadline,
            "Timed out waiting for materialized view queue consumer to become mounted")
            .With("consumer_path", consumerPath)
            .With("timeout", timeout);

        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    }
}

TInstant ToInstant(std::chrono::sys_seconds timepoint)
{
    return TInstant::MicroSeconds(
        std::chrono::duration_cast<std::chrono::microseconds>(timepoint.time_since_epoch()).count());
}

std::chrono::sys_seconds ToChrono(TInstant timepoint)
{
    return std::chrono::sys_seconds(std::chrono::seconds(timepoint.Seconds()));
}

////////////////////////////////////////////////////////////////////////////////

struct TMaterializedViewPartitionProgress
    : public TYsonStruct
{
    TObjectId ObjectId;
    std::optional<int> PartitionIndex;
    i64 NextRowIndex = 0;
    i64 TotalRowCount = 0;
    std::optional<TInstant> LastUpdate;
    std::string LastError;

    REGISTER_YSON_STRUCT(TMaterializedViewPartitionProgress);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("object_id", &TThis::ObjectId);
        registrar.Parameter("partition_index", &TThis::PartitionIndex)
            .Default();
        registrar.Parameter("next_row_index", &TThis::NextRowIndex)
            .Default(0);
        registrar.Parameter("total_row_count", &TThis::TotalRowCount)
            .Default(0);
        registrar.Parameter("last_update", &TThis::LastUpdate)
            .Default();
        registrar.Parameter("last_error", &TThis::LastError)
            .Default();
    }
};

using TMaterializedViewPartitionProgressPtr = TIntrusivePtr<TMaterializedViewPartitionProgress>;
DEFINE_REFCOUNTED_TYPE(TMaterializedViewPartitionProgress)

class TMaterializedViewProgress
    : public TYsonStruct
{
public:
    std::string LastError;
    bool QueueConsumerInitialized = false;
    int NextPartitionIndex = 0;

    std::optional<TInstant> NextRefreshTime;
    std::optional<TInstant> LastCompletedTimeslot;

    const std::vector<TMaterializedViewPartitionProgressPtr>& GetPartitions() const
    {
        return Partitions_;
    }

    void AddPartition(TMaterializedViewPartitionProgressPtr partition)
    {
        Partitions_.push_back(std::move(partition));
        IndexPartition(Partitions_.back());
    }

    TMaterializedViewPartitionProgressPtr FindPartitionProgress(
        TObjectId objectId,
        std::optional<int> partitionIndex) const
    {
        auto partitionIt = PartitionsByKey_.find(std::pair(objectId, partitionIndex));
        return partitionIt != PartitionsByKey_.end() ? partitionIt->second : nullptr;
    }

    bool HasPendingRows() const
    {
        return std::ranges::any_of(Partitions_, [] (const auto& partition) {
            return partition->NextRowIndex < partition->TotalRowCount;
        });
    }

    REGISTER_YSON_STRUCT(TMaterializedViewProgress);

private:
    std::vector<TMaterializedViewPartitionProgressPtr> Partitions_;
    THashMap<std::pair<TObjectId, std::optional<int>>, TMaterializedViewPartitionProgressPtr> PartitionsByKey_;

    void IndexPartition(const TMaterializedViewPartitionProgressPtr& partition)
    {
        PartitionsByKey_.emplace(std::pair(partition->ObjectId, partition->PartitionIndex), partition);
    }

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("partitions", &TThis::Partitions_);
        registrar.Parameter("last_error", &TThis::LastError)
            .Default();
        registrar.Parameter("queue_consumer_initialized", &TThis::QueueConsumerInitialized)
            .Default(false);
        registrar.Parameter("next_partition_index", &TThis::NextPartitionIndex)
            .GreaterThanOrEqual(0)
            .Default(0);
        registrar.Parameter("next_refresh_time", &TThis::NextRefreshTime)
            .Default();
        registrar.Parameter("last_completed_timeslot", &TThis::LastCompletedTimeslot)
            .Default();

        registrar.Postprocessor([] (TThis* progress) {
            progress->PartitionsByKey_.clear();
            progress->PartitionsByKey_.reserve(progress->Partitions_.size());
            for (const auto& partition : progress->Partitions_) {
                progress->IndexPartition(partition);
            }
        });
    }
};

DECLARE_REFCOUNTED_CLASS(TMaterializedViewProgress)
DEFINE_REFCOUNTED_TYPE(TMaterializedViewProgress)

NSecurityClient::TSerializableAccessControlList BuildCreatorAcl(
    const std::string& creator,
    EPermissionSet permissions)
{
    NSecurityClient::TSerializableAccessControlList acl;
    acl.Entries.emplace_back(
        NSecurityClient::ESecurityAction::Allow,
        std::vector{creator},
        permissions,
        NSecurityClient::EAceInheritanceMode::ObjectOnly);
    return acl;
}

class TMaterializedViewProgressStore
    : public TRefCounted
{
public:
    explicit TMaterializedViewProgressStore(TYPath rootPath)
        : ProgressRootPath_(rootPath + "/progress")
        , ConsumerRootPath_(rootPath + "/consumers")
        , ReadCounter_(ClickHouseYtProfiler().Counter("/materialized_views/progress_read_count"))
        , WriteCounter_(ClickHouseYtProfiler().Counter("/materialized_views/progress_write_count"))
    { }

    void EnsureReady(const IClientBasePtr& client)
    {
        TCreateNodeOptions options;
        options.IgnoreExisting = true;
        options.Recursive = true;
        WaitFor(client->CreateNode(ProgressRootPath_, EObjectType::MapNode, options))
            .ThrowOnError();
        WaitFor(client->CreateNode(ConsumerRootPath_, EObjectType::MapNode, options))
            .ThrowOnError();
    }

    TErrorOr<TMaterializedViewProgressPtr> GetProgress(
        const IClientBasePtr& client,
        TObjectId viewId) const
    {
        ReadCounter_.Increment();
        TGetNodeOptions options;
        options.ReadFrom = EMasterChannelKind::Leader;
        return WaitFor(client->GetNode(GetProgressNodePath(viewId), options)
            .Apply(BIND([] (const NYson::TYsonString& yson) {
                return ConvertTo<TMaterializedViewProgressPtr>(yson);
            })));
    }

    void CreateProgress(
        const NApi::ITransactionPtr& transaction,
        TObjectId viewId,
        const std::string& creator,
        TMaterializedViewProgressPtr progress) const
    {
        TCreateNodeOptions options;
        options.Attributes = CreateEphemeralAttributes();
        options.Attributes->Set("acl", BuildCreatorAcl(creator, EPermission::Read | EPermission::Write));
        options.Attributes->Set("value", std::move(progress));
        WaitFor(transaction->CreateNode(
            GetProgressNodePath(viewId),
            EObjectType::Document,
            options))
            .ThrowOnError();
    }

    void SetProgress(
        const NApi::ITransactionPtr& transaction,
        TObjectId viewId,
        TMaterializedViewProgressPtr progress) const
    {
        WriteCounter_.Increment();
        WaitFor(transaction->SetNode(
            GetProgressNodePath(viewId),
            NYson::ConvertToYsonString(progress)))
            .ThrowOnError();
    }

    TError SetError(
        const IClientBasePtr& client,
        TObjectId viewId,
        const TError& error,
        TTransactionId leadershipTransactionId) const
    {
        WriteCounter_.Increment();
        TSetNodeOptions options;
        if (leadershipTransactionId) {
            options.PrerequisiteTransactionIds.push_back(leadershipTransactionId);
        }
        return WaitFor(client->SetNode(
            GetProgressNodePath(viewId) + "/last_error",
            NYson::ConvertToYsonString(error.GetMessage()),
            options));
    }

    void CreateQueueConsumer(
        const IClientBasePtr& client,
        TObjectId viewId,
        const std::string& creator) const
    {
        auto attributes = CreateEphemeralAttributes();
        attributes->Set("acl", BuildCreatorAcl(creator, EPermission::Read | EPermission::Write | EPermission::Mount));
        attributes->Set("dynamic", true);
        attributes->Set("schema", NQueueClient::GetConsumerSchema());
        attributes->Set("treat_as_queue_consumer", true);

        TCreateNodeOptions options;
        options.Attributes = std::move(attributes);
        WaitFor(client->CreateNode(GetConsumerPath(viewId), EObjectType::Table, options))
            .ThrowOnError();
    }

    TYPath PrepareQueueConsumer(
        const NNative::IClientPtr& client,
        TObjectId viewId,
        const TYPath& queuePath,
        bool queueConsumerInitialized,
        TDuration mountTimeout) const
    {
        auto consumerPath = GetConsumerPath(viewId);
        MountConsumerAndWait(client, consumerPath, mountTimeout);

        if (!queueConsumerInitialized) {
            WaitFor(client->RegisterQueueConsumer(queuePath, consumerPath, /*vital*/ true))
                .ThrowOnError();
        }

        return consumerPath;
    }

    TYPath GetProgressNodePath(TObjectId viewId) const
    {
        return ProgressRootPath_ + "/" + ToYPathLiteral(ToString(viewId));
    }

    TYPath GetConsumerPath(TObjectId viewId) const
    {
        return ConsumerRootPath_ + "/" + ToYPathLiteral(ToString(viewId));
    }

private:
    const TYPath ProgressRootPath_;
    const TYPath ConsumerRootPath_;
    const NProfiling::TCounter ReadCounter_;
    const NProfiling::TCounter WriteCounter_;
};

DECLARE_REFCOUNTED_CLASS(TMaterializedViewProgressStore)
DEFINE_REFCOUNTED_TYPE(TMaterializedViewProgressStore)

struct TPartitionInfo
{
    TObjectId ObjectId;
    std::optional<int> PartitionIndex;
    i64 EndOffset = 0;
    i64 FirstOffset = 0;
};

std::vector<TPartitionInfo> BuildBrokerPartitionInfos(
    const TBrokerTopicSnapshot& snapshot,
    TObjectId sourceObjectId)
{
    const auto& offsets = snapshot.Ranges;
    std::vector<TPartitionInfo> result;
    result.reserve(offsets.size());
    for (const auto& partition : offsets) {
        result.push_back({
            .ObjectId = sourceObjectId,
            .PartitionIndex = partition.PartitionIndex,
            .EndOffset = partition.EndOffset,
            .FirstOffset = partition.StartOffset,
        });
    }
    return result;
}

std::vector<TPartitionInfo> FetchPartitionInfos(
    const NNative::IClientPtr& client,
    TTransactionId transactionId,
    EMaterializedViewSourceType sourceType,
    const TYPath& sourcePath,
    const TMasterReadOptions& masterReadOptions)
{
    if (sourceType == EMaterializedViewSourceType::Query) {
        return {};
    }

    if (sourceType == EMaterializedViewSourceType::StaticTable ||
        sourceType == EMaterializedViewSourceType::Queue)
    {
        TGetNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = masterReadOptions;
        options.TransactionId = transactionId;
        options.Attributes = {"id", "type", "dynamic", "row_count", "tablet_count"};
        auto node = ConvertToNode(WaitFor(client->GetNode(sourcePath + "/@", options)).ValueOrThrow())->AsMap();
        if (node->GetChildValueOrThrow<EObjectType>("type") != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Source is not a table")
                .With("source_path", sourcePath);
        }

        auto dynamic = node->GetChildValueOrDefault<bool>("dynamic", false);
        auto expectedDynamic = sourceType == EMaterializedViewSourceType::Queue;
        THROW_ERROR_EXCEPTION_IF(dynamic != expectedDynamic,
            "Materialized view source kind changed")
            .With("source_path", sourcePath)
            .With("expected_dynamic", expectedDynamic)
            .With("actual_dynamic", dynamic);

        auto objectId = node->GetChildValueOrThrow<TObjectId>("id");
        if (sourceType == EMaterializedViewSourceType::StaticTable) {
            auto rowCount = node->FindChildValue<i64>("row_count");
            THROW_ERROR_EXCEPTION_IF(!rowCount,
                "Materialized view source partition has no row count")
                .With("source_path", sourcePath);
            return {TPartitionInfo{
                .ObjectId = objectId,
                .EndOffset = *rowCount,
            }};
        }

        auto tabletCount = node->GetChildValueOrThrow<int>("tablet_count");
        std::vector<int> tabletIndexes(tabletCount);
        std::iota(tabletIndexes.begin(), tabletIndexes.end(), 0);
        auto tabletInfos = WaitFor(client->GetTabletInfos(sourcePath, tabletIndexes))
            .ValueOrThrow();

        std::vector<TPartitionInfo> partitions;
        partitions.reserve(tabletInfos.size());
        for (int index = 0; index < std::ssize(tabletInfos); ++index) {
            partitions.push_back({
                .ObjectId = objectId,
                .PartitionIndex = index,
                .EndOffset = tabletInfos[index].TotalRowCount,
            });
        }
        return partitions;
    }

    if (sourceType == EMaterializedViewSourceType::TableRange) {
        TListNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = masterReadOptions;
        options.TransactionId = transactionId;
        options.Attributes = {"id", "type", "dynamic", "row_count"};
        auto children = ConvertTo<IListNodePtr>(WaitFor(client->ListNode(sourcePath, options))
            .ValueOrThrow())
            ->GetChildren();

        std::vector<TPartitionInfo> partitions;
        for (const auto& child : children) {
            const auto& attributes = child->Attributes();
            if (attributes.Get<EObjectType>("type") != EObjectType::Table) {
                continue;
            }
            auto objectId = attributes.Get<TObjectId>("id");
            THROW_ERROR_EXCEPTION_IF(attributes.Find<bool>("dynamic").value_or(false),
                "Materialized view source partition %v must be static",
                objectId)
                .With("source_path", sourcePath)
                .With("child_object_id", objectId);
            auto rowCount = attributes.Find<i64>("row_count");
            THROW_ERROR_EXCEPTION_IF(!rowCount,
                "Materialized view source partition has no row count")
                .With("source_path", sourcePath)
                .With("source_type", sourceType)
                .With("object_id", objectId);
            partitions.push_back({
                .ObjectId = objectId,
                .EndOffset = *rowCount,
            });
        }
        return partitions;
    }

    YT_ABORT();
}

struct TRefreshTask
{
    TObjectId ObjectId;
    int ProgressIndex = -1;
    int PartitionIndex = -1;
    i64 LowerRowIndex = 0;
    i64 UpperRowIndex = 0;
};

struct TRefreshResult
{
    int ProgressIndex = -1;
    int PartitionIndex = -1;
    i64 OldOffset = 0;
    TErrorOr<i64> Result;
};

bool HaveSourcePartitionsChanged(
    const TMaterializedViewProgressPtr& currentProgress,
    const std::vector<TPartitionInfo>& partitionInfos)
{
    return currentProgress->GetPartitions().size() != partitionInfos.size() ||
        std::ranges::any_of(partitionInfos, [&] (const auto& info) {
            auto partition = currentProgress->FindPartitionProgress(info.ObjectId, info.PartitionIndex);
            return !partition || partition->TotalRowCount != info.EndOffset;
        });
}

TMaterializedViewProgressPtr TryPrepareNextProgress(
    const TMaterializedViewProgressPtr& currentProgress,
    const std::vector<TPartitionInfo>& partitionInfos,
    bool initializeQueueConsumer)
{
    bool sourceChanged = initializeQueueConsumer ||
        HaveSourcePartitionsChanged(currentProgress, partitionInfos);

    if (!sourceChanged && currentProgress->LastError.empty() && !currentProgress->HasPendingRows()) {
        return nullptr;
    }
    if (!sourceChanged) {
        return CloneYsonStruct(currentProgress);
    }

    auto progress = New<TMaterializedViewProgress>();
    progress->LastError = currentProgress->LastError;
    progress->QueueConsumerInitialized = true;
    progress->NextPartitionIndex = currentProgress->NextPartitionIndex;
    for (const auto& info : partitionInfos) {
        auto partition = currentProgress->FindPartitionProgress(info.ObjectId, info.PartitionIndex);
        if (partition) {
            partition = CloneYsonStruct(partition);
        } else {
            partition = New<TMaterializedViewPartitionProgress>();
            partition->ObjectId = info.ObjectId;
            partition->PartitionIndex = info.PartitionIndex;
        }

        THROW_ERROR_EXCEPTION_IF(info.EndOffset < partition->TotalRowCount,
            "Partition is not append-only")
            .With("object_id", info.ObjectId)
            .With("partition_index", info.PartitionIndex);

        partition->TotalRowCount = info.EndOffset;
        progress->AddPartition(std::move(partition));
    }

    return progress;
}

std::vector<TRefreshTask> BuildTasks(
    const TMaterializedViewProgressPtr& nextProgress,
    int maxPartitions,
    i64 maxRows)
{
    std::vector<TRefreshTask> tasks;
    const auto& partitions = nextProgress->GetPartitions();
    int partitionCount = std::ssize(partitions);
    int maxTaskCount = maxPartitions > 0
        ? std::min(partitionCount, maxPartitions)
        : partitionCount;
    tasks.reserve(maxTaskCount);
    int startIndex = nextProgress->NextPartitionIndex;
    for (int offset = 0; offset < partitionCount && std::ssize(tasks) < maxTaskCount; ++offset) {
        int index = (startIndex + offset) % partitionCount;
        const auto& progress = partitions[index];
        if (progress->NextRowIndex == progress->TotalRowCount) {
            continue;
        }

        auto lowerRowIndex = progress->NextRowIndex;
        auto upperRowIndex = progress->TotalRowCount;
        if (maxRows > 0) {
            upperRowIndex = lowerRowIndex + std::min(maxRows, upperRowIndex - lowerRowIndex);
        }

        tasks.push_back({
            .ObjectId = progress->ObjectId,
            .ProgressIndex = index,
            .PartitionIndex = progress->PartitionIndex.value_or(index),
            .LowerRowIndex = lowerRowIndex,
            .UpperRowIndex = upperRowIndex,
        });
    }

    return tasks;
}

TMaterializedViewProgressPtr ApplyRefreshResults(
    const TMaterializedViewProgressPtr& currentProgress,
    TMaterializedViewProgressPtr progress,
    const std::vector<TRefreshResult>& results,
    TInstant now)
{
    const auto& partitions = progress->GetPartitions();
    for (const auto& result : results) {
        const auto& partition = partitions[result.ProgressIndex];
        if (!result.Result.IsOK()) {
            partition->LastError = result.Result.GetMessage();
            continue;
        }

        partition->LastUpdate = now;
        partition->LastError.clear();
        partition->NextRowIndex = result.Result.Value();
    }

    if (!results.empty()) {
        progress->NextPartitionIndex = (results.back().ProgressIndex + 1) % std::ssize(partitions);
    }

    bool allPartitionsFailed = !partitions.empty() &&
        std::ranges::all_of(partitions, [] (const auto& partition) {
            return !partition->LastError.empty();
        });

    progress->LastError = allPartitionsFailed ? "All materialized view partitions are in a failed state" : "";

    if (results.empty() && *progress == *currentProgress) {
        return nullptr;
    }
    return progress;
}

struct TProcessedCounter
    : public TRefCounted
{
    std::atomic<i64> Value = 0;
    std::atomic<bool> Retired = false;
};

class TMaterializedViewRefreshHandler
{
public:
    TMaterializedViewRefreshHandler(
        THost* host,
        NRpc::IChannelFactoryPtr channelFactory,
        TMaterializedViewsConfigPtr config,
        TMaterializedViewProgressStorePtr progressStore,
        TMasterReadOptions masterReadOptions,
        TTransactionId leadershipTransactionId,
        NProfiling::TCounter refreshCounter,
        NProfiling::TCounter refreshTransactionStartCounter,
        const TCypressObjectRepository::TMaterializedView& view)
        : Host_(host)
        , ChannelFactory_(std::move(channelFactory))
        , Config_(std::move(config))
        , ProgressStore_(std::move(progressStore))
        , MasterReadOptions_(std::move(masterReadOptions))
        , LeadershipTransactionId_(leadershipTransactionId)
        , RefreshCounter_(std::move(refreshCounter))
        , RefreshTransactionStartCounter_(std::move(refreshTransactionStartCounter))
        , ProfilingProducer_(New<NProfiling::TBufferedProducer>())
        , ProcessedCounter_(New<TProcessedCounter>())
    {
        auto profiler = ClickHouseYtProfiler()
            .WithTag("view", view.ObjectName)
            .WithTag("view_id", ToString(view.ObjectId));
        profiler.AddProducer("/materialized_views", ProfilingProducer_);
        // Keep the final counter value alive until its first collection after retirement.
        profiler.AddFuncCounter(
            "/materialized_views/processed_offset_count",
            ProcessedCounter_,
            [counter = ProcessedCounter_.Get(), keepAlive = ProcessedCounter_] () mutable {
                bool retired = counter->Retired.load(std::memory_order::acquire);
                auto value = counter->Value.load(std::memory_order::relaxed);
                if (retired) {
                    keepAlive.Reset();
                }
                return value;
            });
    }

    TMaterializedViewRefreshHandler(const TMaterializedViewRefreshHandler&) = delete;
    TMaterializedViewRefreshHandler& operator=(const TMaterializedViewRefreshHandler&) = delete;

    ~TMaterializedViewRefreshHandler()
    {
        ProfilingProducer_->SetEnabled(false);
        ProcessedCounter_->Retired.store(true, std::memory_order::release);
    }

    void Execute(const TCypressObjectRepository::TMaterializedView& view);

private:
    class TRefreshAttempt;
    class TScheduledRefreshAttempt;
    class TIncrementalRefreshAttempt;

    THost* const Host_;
    const NRpc::IChannelFactoryPtr ChannelFactory_;
    const TMaterializedViewsConfigPtr Config_;
    const TMaterializedViewProgressStorePtr ProgressStore_;
    const TMasterReadOptions MasterReadOptions_;
    const TTransactionId LeadershipTransactionId_;
    const NProfiling::TCounter RefreshCounter_;
    const NProfiling::TCounter RefreshTransactionStartCounter_;
    const NProfiling::TBufferedProducerPtr ProfilingProducer_;
    const TIntrusivePtr<TProcessedCounter> ProcessedCounter_;

    TMaterializedViewProgressPtr CachedProgress_;

    void ReportProgress(
        const TMaterializedViewProgressPtr& progress,
        std::span<const TRefreshResult> committedResults = {})
    {
        i64 processedCount = 0;
        for (const auto& result : committedResults) {
            if (result.Result.IsOK()) {
                processedCount += result.Result.Value() - result.OldOffset;
            }
        }
        ProcessedCounter_->Value.fetch_add(processedCount, std::memory_order::relaxed);

        i64 lag = 0;
        i64 maxPartitionLag = 0;
        int pendingPartitionCount = 0;
        int failedPartitionCount = 0;
        for (const auto& partition : progress->GetPartitions()) {
            auto partitionLag = partition->TotalRowCount - partition->NextRowIndex;
            lag += partitionLag;
            maxPartitionLag = std::max(maxPartitionLag, partitionLag);
            pendingPartitionCount += partitionLag > 0;
            failedPartitionCount += !partition->LastError.empty();
        }

        NProfiling::TSensorBuffer buffer;
        buffer.AddGauge("/lag_offset_count", lag);
        buffer.AddGauge("/max_partition_lag_offset_count", maxPartitionLag);
        buffer.AddGauge("/pending_partition_count", pendingPartitionCount);
        buffer.AddGauge("/failed_partition_count", failedPartitionCount);
        ProfilingProducer_->Update(std::move(buffer));
    }
};

class TMaterializedViewRefreshHandler::TRefreshAttempt
{
public:
    TRefreshAttempt(
        TMaterializedViewRefreshHandler* handler,
        const TCypressObjectRepository::TMaterializedView& view)
        : Handler_(handler)
        , View_(view)
    { }

    void Execute()
    {
        try {
            DoExecute();
        } catch (const std::exception& ex) {
            OnRefreshError(TError(ex));
            return;
        }

        auto error = FinishRefresh();
        if (!error.IsOK()) {
            Handler_->CachedProgress_.Reset();
            YT_TLOG_WARNING("Failed to finish materialized view refresh")
                .With("View", View_.ObjectName)
                .With(error);
        }
    }

protected:
    TMaterializedViewRefreshHandler* const Handler_;
    const TCypressObjectRepository::TMaterializedView& View_;

    NNative::IClientPtr Client_;
    NApi::ITransactionPtr Transaction_;

    ~TRefreshAttempt() = default;

    virtual bool CanSkipRefresh() const = 0;
    virtual TMaterializedViewProgressPtr RunWithProgressLock() = 0;
    virtual TError OnCommitted() = 0;

    std::shared_ptr<DB::ASTInsertQuery> LockTargetAndBuildInsert(
        ELockMode lockMode,
        bool skipOnConflict)
    {
        auto targetLock = WaitFor(Transaction_->LockNode(View_.TargetPath, lockMode));
        if (skipOnConflict && targetLock.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)) {
            return {};
        }
        auto targetObjectId = targetLock
            .ValueOrThrow().NodeId;
        ValidateTarget(targetObjectId);

        const auto& create = View_.CreateQuery->as<const DB::ASTCreateQuery&>();
        auto insertQuery = std::make_shared<DB::ASTInsertQuery>();
        insertQuery->table_id.table_name = FromObjectId(targetObjectId);
        insertQuery->select = create.select->clone();
        insertQuery->children.push_back(insertQuery->select);
        return insertQuery;
    }

    TFuture<void> ExecuteRefreshQuery(
        std::string query,
        int partitionIndex,
        TTransactionId transactionId,
        THashMap<std::string, std::string> settings)
    {
        const auto& testingConfig = Handler_->Host_->GetConfig()->QuerySettings->Testing;
        bool failResponse = testingConfig->FailMaterializedViewRefreshQueryResponseForPartition == partitionIndex;
        return OKFuture
            .Apply(BIND([this, query = std::move(query), transactionId, settings = std::move(settings)] {
                return CreateRefreshQueryRequest(query, transactionId, settings)->Invoke();
            }))
            .Apply(BIND([failResponse] (const TQueryServiceProxy::TRspExecuteQueryPtr& response) {
                FromProto<TError>(response->error())
                    .ThrowOnError();
                THROW_ERROR_EXCEPTION_IF(failResponse, "Testing lost materialized view refresh query response");
            }));
    }

    void CheckRefreshQueryFailpoint() const
    {
        THROW_ERROR_EXCEPTION_IF(Handler_->Host_->GetConfig()->QuerySettings->Testing->ThrowExceptionAfterRefreshQuery,
            "Testing exception after materialized view refresh query");
    }

    TError PublishCommittedProgress(std::span<const TRefreshResult> results = {})
    {
        Handler_->ReportProgress(NextProgress_, results);
        if (Handler_->Host_->GetConfig()->QuerySettings->Testing->ThrowExceptionAfterRefreshCommit) {
            return TError("Testing exception after materialized view refresh transaction commit");
        }

        Handler_->CachedProgress_ = std::move(NextProgress_);
        return {};
    }

private:
    TMaterializedViewProgressPtr NextProgress_;

    void DoExecute()
    {
        Client_ = Handler_->Host_->CreateClient(View_.Creator);
        if (CanSkipRefresh() || !StartRefresh()) {
            return;
        }

        NextProgress_ = RunWithProgressLock();
        if (NextProgress_) {
            Handler_->ProgressStore_->SetProgress(Transaction_, View_.ObjectId, NextProgress_);
        }
    }

    void OnRefreshError(const TError& error)
    {
        YT_TLOG_WARNING("Materialized view refresh failed")
            .With("View", View_.ObjectName)
            .With(error);

        if (Transaction_) {
            auto abortError = WaitFor(Transaction_->Abort());
            if (!abortError.IsOK()) {
                YT_TLOG_WARNING("Failed to abort materialized view refresh transaction")
                    .With("View", View_.ObjectName)
                    .With(abortError);
            }
            Transaction_.Reset();
        }

        auto setError = Handler_->ProgressStore_->SetError(
            Handler_->Host_->GetRootClient(),
            View_.ObjectId,
            error,
            Handler_->LeadershipTransactionId_);
        if (!setError.IsOK()) {
            YT_TLOG_WARNING("Failed to persist materialized view refresh error")
                .With("View", View_.ObjectName)
                .With(setError);
            Handler_->CachedProgress_.Reset();
        } else {
            Handler_->CachedProgress_->LastError = error.GetMessage();
        }
    }

    bool StartRefresh()
    {
        TTransactionStartOptions options;
        options.Timeout = Handler_->Config_->TransactionTimeout;
        if (Handler_->LeadershipTransactionId_) {
            options.PrerequisiteTransactionIds.push_back(Handler_->LeadershipTransactionId_);
        }
        Handler_->RefreshTransactionStartCounter_.Increment();
        Transaction_ = WaitFor(Client_->StartTransaction(ETransactionType::Master, options))
            .ValueOrThrow();

        auto refreshLockPath = Handler_->ProgressStore_->GetProgressNodePath(View_.ObjectId);
        auto refreshLockOrError = WaitFor(Transaction_->LockNode(refreshLockPath, ELockMode::Exclusive));
        if (refreshLockOrError.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)) {
            return false;
        }
        refreshLockOrError.ThrowOnError();

        return true;
    }

    TError FinishRefresh()
    {
        if (!Transaction_) {
            return {};
        }

        if (!NextProgress_) {
            return WaitFor(Transaction_->Abort());
        }

        auto error = WaitFor(Transaction_->Commit());
        if (!error.IsOK()) {
            auto abortError = WaitFor(Transaction_->Abort());
            if (!abortError.IsOK()) {
                YT_TLOG_WARNING("Failed to abort materialized view refresh transaction")
                    .With("View", View_.ObjectName)
                    .With(abortError);
            }
            return error;
        }

        return OnCommitted();
    }

    void ValidateTarget(TObjectId targetId) const
    {
        TGetNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = Handler_->MasterReadOptions_;
        options.Attributes = {"type", "dynamic"};
        auto node = ConvertToNode(WaitFor(Transaction_->GetNode(FromObjectId(targetId) + "/@", options))
            .ValueOrThrow())->AsMap();

        if (node->GetChildValueOrThrow<EObjectType>("type") != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Materialized view target %v must be a table", View_.TargetPath)
                .With("target_path", View_.TargetPath);
        }

        if (node->GetChildValueOrDefault<bool>("dynamic", false)) {
            THROW_ERROR_EXCEPTION("Materialized view target table must be static")
                .With("target_path", View_.TargetPath);
        }
    }

    TQueryServiceProxy::TReqExecuteQueryPtr CreateRefreshQueryRequest(
        const std::string& query,
        TTransactionId transactionId,
        const THashMap<std::string, std::string>& settings)
    {
        auto instances = Handler_->Host_->GetDiscoveryNodes();
        if (instances.empty()) {
            THROW_ERROR_EXCEPTION("Cannot execute query since there are no active clique instances");
        }

        auto instanceIt = instances.begin();
        std::advance(instanceIt, RandomNumber<size_t>(instances.size()));
        const auto& [instanceId, attributes] = *instanceIt;
        auto instanceCookie = attributes->Get<int>("job_cookie");
        auto endpoint = NNet::BuildServiceAddress(
            attributes->Get<TString>("host"),
            attributes->Get<int>("rpc_port"));

        YT_TLOG_INFO("Executing materialized view refresh query on clique instance")
            .With("View", View_.ObjectName)
            .With("InstanceId", instanceId)
            .With("InstanceCookie", instanceCookie)
            .With("Endpoint", endpoint);

        TQueryServiceProxy proxy(Handler_->ChannelFactory_->CreateChannel(endpoint));
        proxy.SetDefaultTimeout(Handler_->Config_->QueryTimeout);

        auto req = proxy.ExecuteQuery();
        NRpc::SetAuthenticationIdentity(req, NRpc::TAuthenticationIdentity(View_.Creator));
        ToProto(req->mutable_query_id(), TQueryId::Create());
        ToProto(req->mutable_parent_transaction_id(), transactionId);
        auto* chytRequest = req->mutable_chyt_request();
        chytRequest->set_query(query);
        for (const auto& [key, value] : settings) {
            (*chytRequest->mutable_settings())[key] = value;
        }

        return req;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMaterializedViewRefreshHandler::TScheduledRefreshAttempt final
    : public TRefreshAttempt
{
public:
    using TRefreshAttempt::TRefreshAttempt;

private:
    bool CanSkipRefresh() const override
    {
        // Retry failed refreshes on every scan so recovery can happen between scheduled timeslots.
        // TODO(buyval01): Support ClickHouse REFRESH SETTINGS for retry limits and backoff.
        const auto& nextRefreshTime = Handler_->CachedProgress_->NextRefreshTime;
        return nextRefreshTime && TInstant::Now() < *nextRefreshTime;
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        auto progress = Handler_->ProgressStore_->GetProgress(Transaction_, View_.ObjectId)
            .ValueOrThrow();
        auto startTime = TInstant::Now();
        if (progress->NextRefreshTime && startTime < *progress->NextRefreshTime) {
            return {};
        }

        const auto& create = View_.CreateQuery->as<const DB::ASTCreateQuery&>();
        YT_VERIFY(create.refresh_strategy);
        const auto& strategy = *create.refresh_strategy;

        auto insertQuery = LockTargetAndBuildInsert(ELockMode::Exclusive, /*skipOnConflict*/ false);
        TRichYPath targetPath(TYPath(insertQuery->table_id.table_name));
        targetPath.SetAppend(strategy.append);
        insertQuery->table_id = DB::StorageID("YT", ToString(targetPath));

        // Local overwrite inserts (e.g. aggregates and UNION) reject parallel writers.
        WaitFor(ExecuteRefreshQuery(
            insertQuery->formatWithSecretsOneLine(),
            /*partitionIndex*/ -1,
            Transaction_->GetId(),
            {{"max_insert_threads", "1"}}))
            .ThrowOnError();
        CheckRefreshQueryFailpoint();

        DB::RefreshSchedule schedule(strategy);
        auto timeslotChrono = schedule.timeslotForCompletedRefresh(
            ToChrono(progress->LastCompletedTimeslot.value_or(startTime)),
            ToChrono(startTime),
            ToChrono(TInstant::Now()),
            /*out_of_schedule*/ !progress->LastCompletedTimeslot);
        progress->NextRefreshTime = ComputeNextRefreshTime(schedule, timeslotChrono);
        progress->LastCompletedTimeslot = ToInstant(timeslotChrono);
        progress->LastError.clear();
        return progress;
    }

    TError OnCommitted() override
    {
        // The refresh query skips invalidation while its parent transaction is open.
        InvalidateTargetAttributes();
        return PublishCommittedProgress();
    }

    void InvalidateTargetAttributes() const
    {
        try {
            Handler_->Host_->InvalidateCachedObjectAttributesGlobally(
                {{View_.TargetPath, NHydra::NullRevision}},
                EInvalidateCacheMode::Sync,
                Handler_->Host_->GetConfig()->QuerySettings->Caching->InvalidateRequestTimeout);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to invalidate materialized view target attributes after refresh commit")
                .With("View", View_.ObjectName)
                .With("TargetPath", View_.TargetPath)
                .With(TError(ex));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMaterializedViewRefreshHandler::TIncrementalRefreshAttempt final
    : public TRefreshAttempt
{
public:
    TIncrementalRefreshAttempt(
        TMaterializedViewRefreshHandler* handler,
        const TCypressObjectRepository::TMaterializedView& view)
        : TRefreshAttempt(handler, view)
        , CurrentProgress_(handler->CachedProgress_)
    { }

private:
    const TMaterializedViewProgressPtr CurrentProgress_;

    NQueueClient::ISubConsumerClientPtr SubConsumerClient_;
    std::vector<TRefreshResult> RefreshResults_;

    bool CanSkipRefresh() const override
    {
        const auto& partitions = CurrentProgress_->GetPartitions();
        bool isQueue = View_.SourceType == EMaterializedViewSourceType::Queue;
        if ((isQueue && !CurrentProgress_->QueueConsumerInitialized) ||
            !CurrentProgress_->LastError.empty() ||
            CurrentProgress_->HasPendingRows())
        {
            return false;
        }

        try {
            // The source may change before the refresh takes its snapshot lock.
            auto partitionInfos = FetchPartitionInfos(
                Client_,
                /*transactionId*/ {},
                View_.SourceType,
                View_.SourcePath,
                Handler_->MasterReadOptions_);
            if (HaveSourcePartitionsChanged(CurrentProgress_, partitionInfos)) {
                return false;
            }

            if (!isQueue) {
                return true;
            }

            auto consumerPath = Handler_->ProgressStore_->GetConsumerPath(View_.ObjectId);
            if (GetConsumerTabletState(Client_, consumerPath) != NTabletClient::ETabletState::Mounted) {
                return false;
            }

            auto subConsumerClient = NQueueClient::CreateSubConsumerClient(
                /*consumerClusterClient*/ Client_,
                /*queueClusterClient*/ Client_,
                std::move(consumerPath),
                View_.SourcePath);
            auto offsets = WaitFor(subConsumerClient->CollectPartitions(std::ssize(partitions)))
                .ValueOrThrow();
            return std::ranges::none_of(offsets, [&] (const auto& offset) {
                auto partition = CurrentProgress_->FindPartitionProgress(
                    partitionInfos.front().ObjectId,
                    offset.PartitionIndex);
                return !partition || offset.NextRowIndex < partition->NextRowIndex;
            });
        } catch (const std::exception&) {
            // The locked path reports errors and repairs queue consumers.
            return false;
        }
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        auto progress = PrepareIncrementalRefresh();
        if (!progress) {
            return {};
        }

        auto tasks = PreparePartitionTasks(progress);
        if (!tasks.empty()) {
            if (auto insertQuery = LockTargetAndBuildInsert(ELockMode::Shared, /*skipOnConflict*/ true)) {
                RunPartitionQueries(tasks, BuildPartitionQueries(insertQuery.get(), tasks));
                CheckRefreshQueryFailpoint();
            }
        }

        return ApplyRefreshResults(
            CurrentProgress_,
            std::move(progress),
            RefreshResults_,
            TInstant::Now());
    }

    TError OnCommitted() override
    {
        auto error = PublishCommittedProgress(RefreshResults_);
        if (!error.IsOK() || RefreshResults_.empty()) {
            return error;
        }
        return FinishRefreshTasks();
    }

    TMaterializedViewProgressPtr PrepareIncrementalRefresh()
    {
        auto sourceObjectId = WaitFor(Transaction_->LockNode(View_.SourcePath, ELockMode::Snapshot))
            .ValueOrThrow().NodeId;

        std::optional<TYPath> consumerPath;
        if (View_.SourceType == EMaterializedViewSourceType::Queue) {
            consumerPath = Handler_->ProgressStore_->PrepareQueueConsumer(
                Client_,
                View_.ObjectId,
                View_.SourcePath,
                CurrentProgress_->QueueConsumerInitialized,
                Handler_->Config_->TableMountTimeout);
        }

        auto partitionInfos = FetchPartitionInfos(
            Client_,
            Transaction_->GetId(),
            View_.SourceType,
            FromObjectId(sourceObjectId),
            Handler_->MasterReadOptions_);

        auto nextProgress = TryPrepareNextProgress(
            CurrentProgress_,
            partitionInfos,
            consumerPath.has_value() && !CurrentProgress_->QueueConsumerInitialized);
        if (consumerPath) {
            SubConsumerClient_ = NQueueClient::CreateSubConsumerClient(
                Client_,
                Client_,
                std::move(*consumerPath),
                View_.SourcePath);
            RecoverConsumerOffsetsIfNeeded(sourceObjectId, nextProgress ? nextProgress : CurrentProgress_);
        }
        return nextProgress;
    }

    std::vector<TRefreshTask> PreparePartitionTasks(const TMaterializedViewProgressPtr& progress)
    {
        auto tasks = BuildTasks(
            progress,
            Handler_->Config_->MaxPartitionsPerRefresh,
            Handler_->Config_->MaxRowsPerRefresh);

        if (View_.SourceType == EMaterializedViewSourceType::TableRange) {
            std::vector<TFuture<TLockNodeResult>> lockFutures;
            lockFutures.reserve(tasks.size());
            for (const auto& task : tasks) {
                lockFutures.push_back(
                    Transaction_->LockNode(FromObjectId(task.ObjectId), ELockMode::Snapshot));
            }
            WaitFor(AllSucceeded(std::move(lockFutures)))
                .ThrowOnError();
        }

        return tasks;
    }

    DB::ASTPtr BuildTaskSource(const TRefreshTask& task, const std::string& alias) const
    {
        TReadLimit lower;
        lower.SetRowIndex(task.LowerRowIndex);
        TReadLimit upper;
        upper.SetRowIndex(task.UpperRowIndex);
        if (View_.SourceType == EMaterializedViewSourceType::Queue) {
            lower.SetTabletIndex(task.PartitionIndex);
            upper.SetTabletIndex(task.PartitionIndex);
        }
        TRichYPath rangedSourcePath(FromObjectId(task.ObjectId));
        rangedSourcePath.SetRanges({TReadRange(std::move(lower), std::move(upper))});

        auto table = std::make_shared<DB::ASTTableIdentifier>(ToString(rangedSourcePath));
        if (!alias.empty()) {
            table->setAlias(alias);
        }

        return table;
    }

    std::vector<std::string> BuildPartitionQueries(
        DB::ASTInsertQuery* insertQuery,
        const std::vector<TRefreshTask>& tasks) const
    {
        auto& selectWithUnion = insertQuery->select->as<DB::ASTSelectWithUnionQuery&>();
        if (!selectWithUnion.list_of_selects || selectWithUnion.list_of_selects->children.size() != 1) {
            THROW_ERROR_EXCEPTION("Materialized view SELECT must contain a single query");
        }
        auto& select = selectWithUnion.list_of_selects->children[0]->as<DB::ASTSelectQuery&>();
        auto* tableExpression = GetSingleTableExpressionOrThrow(&select);

        auto alias = tableExpression->table_function
            ? tableExpression->table_function->tryGetAlias()
            : tableExpression->database_and_table_name->tryGetAlias();
        tableExpression->table_function.reset();

        std::vector<std::string> queries;
        queries.reserve(tasks.size());
        for (const auto& task : tasks) {
            tableExpression->database_and_table_name = BuildTaskSource(task, alias);
            queries.push_back(insertQuery->formatWithSecretsOneLine());
        }
        return queries;
    }

    void RunPartitionQueries(const std::vector<TRefreshTask>& tasks, std::vector<std::string> queries)
    {
        THashMap<std::string, std::string> settings;
        if (View_.SourceType == EMaterializedViewSourceType::Queue) {
            settings.emplace("chyt.dynamic_table.enable_dynamic_store_read", "1");
        }

        std::vector<TFuture<TRefreshResult>> taskFutures;
        taskFutures.reserve(tasks.size());
        for (int index = 0; index < std::ssize(tasks); ++index) {
            taskFutures.push_back(BIND([
                this,
                task = tasks[index],
                query = std::move(queries[index]),
                settings
            ] () mutable {
                TTransactionStartOptions options{
                    .Timeout = Handler_->Config_->TransactionTimeout,
                    .ParentId = Transaction_->GetId(),
                };
                auto transaction = WaitFor(Client_->StartTransaction(ETransactionType::Master, options))
                    .ValueOrThrow();

                TRefreshResult result{
                    .ProgressIndex = task.ProgressIndex,
                    .PartitionIndex = task.PartitionIndex,
                    .OldOffset = task.LowerRowIndex,
                    .Result = task.UpperRowIndex,
                };

                auto error = WaitFor(ExecuteRefreshQuery(
                    std::move(query),
                    task.PartitionIndex,
                    transaction->GetId(),
                    std::move(settings)));
                if (!error.IsOK()) {
                    // Parent commit aborts any nested transaction whose explicit abort did not succeed.
                    YT_UNUSED_FUTURE(transaction->Abort());
                    result.Result = std::move(error);
                } else {
                    WaitFor(transaction->Commit())
                        .ThrowOnError();
                }
                return result;
            }).AsyncVia(GetCurrentInvoker()).Run());
        }

        auto taskResults = WaitFor(AllSet(std::move(taskFutures)))
            .ValueOrThrow();
        RefreshResults_.reserve(taskResults.size());
        for (auto& resultOrError : taskResults) {
            auto& result = resultOrError
                .ValueOrThrow();
            if (!result.Result.IsOK()) {
                YT_TLOG_WARNING("Materialized view partition refresh failed")
                    .With("View", View_.ObjectName)
                    .With("PartitionIndex", result.PartitionIndex)
                    .With(result.Result);
            }
            RefreshResults_.push_back(std::move(result));
        }
    }

    TError FinishRefreshTasks()
    {
        const auto& testingConfig = Handler_->Host_->GetConfig()->QuerySettings->Testing;
        try {
            if (auto breakpointFilename = testingConfig->MaterializedViewConsumerCommitBreakpoint) {
                HandleBreakpoint(*breakpointFilename, Handler_->Host_->GetRootClient());
            }
        } catch (const std::exception& ex) {
            return TError(ex);
        }

        auto error = CommitConsumerPersistedOffsets();
        if (!error.IsOK()) {
            return error;
        }

        auto successCount = std::count_if(RefreshResults_.begin(), RefreshResults_.end(), [] (const auto& result) {
            return result.Result.IsOK();
        });
        YT_TLOG_INFO("Materialized view refresh completed")
            .With("View", View_.ObjectName)
            .With("SuccessfulPartitionCount", successCount)
            .With("FailedPartitionCount", std::ssize(RefreshResults_) - successCount);
        return {};
    }

    void RecoverConsumerOffsetsIfNeeded(TObjectId sourceObjectId, const TMaterializedViewProgressPtr& progress)
    {
        const auto& partitions = progress->GetPartitions();
        auto partitionCount = std::ssize(partitions);
        auto partitionInfos = WaitFor(SubConsumerClient_->CollectPartitions(partitionCount))
            .ValueOrThrow();
        NApi::ITransactionPtr transaction;
        for (const auto& info : partitionInfos) {
            auto partition = progress->FindPartitionProgress(sourceObjectId, info.PartitionIndex);
            THROW_ERROR_EXCEPTION_IF(!partition,
                "Materialized view has no progress for queue partition %v",
                info.PartitionIndex)
                .With("source_object_id", sourceObjectId);
            auto nextRowIndex = partition->NextRowIndex;
            if (info.NextRowIndex >= nextRowIndex) {
                continue;
            }

            if (!transaction) {
                transaction = WaitFor(Client_->StartTransaction(ETransactionType::Tablet))
                    .ValueOrThrow();
            }
            SubConsumerClient_->Advance(transaction, info.PartitionIndex, info.NextRowIndex, nextRowIndex);
        }
        if (transaction) {
            WaitFor(transaction->Commit())
                .ThrowOnError();
        }
    }

    TError CommitConsumerPersistedOffsets()
    {
        try {
            if (!SubConsumerClient_) {
                return {};
            }

            auto transaction = WaitFor(Client_->StartTransaction(ETransactionType::Tablet))
                .ValueOrThrow();
            for (const auto& result : RefreshResults_) {
                if (!result.Result.IsOK()) {
                    continue;
                }
                SubConsumerClient_->Advance(transaction, result.PartitionIndex, result.OldOffset, result.Result.Value());
            }
            WaitFor(transaction->Commit())
                .ThrowOnError();
            return {};
        } catch (const std::exception& ex) {
            return TError(ex);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

void TMaterializedViewRefreshHandler::Execute(const TCypressObjectRepository::TMaterializedView& view)
{
    if (!CachedProgress_) {
        auto progressOrError = ProgressStore_->GetProgress(Host_->GetRootClient(), view.ObjectId);
        if (!progressOrError.IsOK()) {
            YT_TLOG_WARNING("Failed to read materialized view progress")
                .With("View", view.ObjectName)
                .With(progressOrError);
            return;
        }
        CachedProgress_ = std::move(progressOrError.Value());
        ReportProgress(CachedProgress_);
    }

    if (view.SourceType == EMaterializedViewSourceType::Query) {
        TScheduledRefreshAttempt(this, view).Execute();
    } else {
        TIncrementalRefreshAttempt(this, view).Execute();
    }
    RefreshCounter_.Increment();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TMaterializedViewCoordinator::TImpl
    : public TRefCounted
{
public:
    TImpl(
        THost* host,
        TCypressObjectRepositoryPtr repository,
        TMaterializedViewsConfigPtr config,
        NRpc::IChannelFactoryPtr channelFactory)
        : Host_(host)
        , Repository_(std::move(repository))
        , Config_(std::move(config))
        , ChannelFactory_(std::move(channelFactory))
        , ProgressStore_(New<TMaterializedViewProgressStore>(Config_->RootPath))
        , MasterReadOptions_(*Host_->GetConfig()->TableAttributeCache->MasterReadOptions)
        , ActionQueue_(New<TActionQueue>("MaterializedViews"))
        , Invoker_(ActionQueue_->GetInvoker())
        , PeriodicExecutor_(New<TPeriodicExecutor>(
            Invoker_,
            BIND(&TImpl::ScanNonThrowing, MakeWeak(this)),
            Config_->ScanPeriod))
        , RefreshCounter_(ClickHouseYtProfiler().Counter("/materialized_views/refresh_count"))
        , RefreshTransactionStartCounter_(ClickHouseYtProfiler().Counter("/materialized_views/refresh_transaction_start_count"))
    { }

    void Start()
    {
        ProgressStore_->EnsureReady(Host_->GetRootClient());
        PeriodicExecutor_->Start();
    }

    void InitializeProgress(
        const NNative::IClientPtr& client,
        const NApi::ITransactionPtr& transaction,
        TObjectId viewId,
        const TMaterializedViewConfiguration& config)
    {
        ProgressStore_->EnsureReady(transaction);

        auto progress = New<TMaterializedViewProgress>();
        std::vector<TPartitionInfo> partitionInfos;
        if (config.SourceType == EMaterializedViewSourceType::BrokerTopic) {
            partitionInfos = BuildBrokerPartitionInfos(config.BrokerSnapshot, config.SourceObjectId);
        } else {
            partitionInfos = FetchPartitionInfos(
                client,
                transaction->GetId(),
                config.SourceType,
                FromObjectId(config.SourceObjectId),
                MasterReadOptions_);
        }

        progress->NextRefreshTime = config.NextRefreshTime;
        progress->LastCompletedTimeslot = config.LastCompletedTimeslot;
        for (const auto& info : partitionInfos) {
            auto partition = New<TMaterializedViewPartitionProgress>();
            partition->ObjectId = info.ObjectId;
            partition->PartitionIndex = info.PartitionIndex;
            partition->NextRowIndex = config.Populate ? info.FirstOffset : info.EndOffset;
            partition->TotalRowCount = info.EndOffset;
            progress->AddPartition(std::move(partition));
        }

        ProgressStore_->CreateProgress(transaction, viewId, config.Creator, std::move(progress));
        if (config.SourceType == EMaterializedViewSourceType::Queue) {
            ProgressStore_->CreateQueueConsumer(transaction, viewId, config.Creator);
        }
    }

private:
    THost* const Host_;
    const TCypressObjectRepositoryPtr Repository_;
    const TMaterializedViewsConfigPtr Config_;
    const NRpc::IChannelFactoryPtr ChannelFactory_;
    const TMaterializedViewProgressStorePtr ProgressStore_;
    const TMasterReadOptions MasterReadOptions_;
    const TActionQueuePtr ActionQueue_;
    const IInvokerPtr Invoker_;
    const TPeriodicExecutorPtr PeriodicExecutor_;
    const NProfiling::TCounter RefreshCounter_;
    const NProfiling::TCounter RefreshTransactionStartCounter_;

    std::optional<TTransactionId> LeadershipTransactionId_;
    THashMap<TObjectId, TMaterializedViewRefreshHandler> RefreshHandlers_;

    void ScanNonThrowing()
    {
        try {
            Scan();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Materialized view coordinator scan failed")
                .With(ex);
        }
    }

    void Scan()
    {
        auto leadershipTransactionId = Host_->GetLeadershipTransactionId();
        if (leadershipTransactionId != LeadershipTransactionId_) {
            RefreshHandlers_.clear();
            LeadershipTransactionId_ = leadershipTransactionId;
        }
        if (!leadershipTransactionId) {
            return;
        }

        auto views = Repository_->GetAllMaterializedViews();
        THashSet<TObjectId> viewIds;
        for (const auto& view : views) {
            if (Host_->GetLeadershipTransactionId() != leadershipTransactionId) {
                RefreshHandlers_.clear();
                LeadershipTransactionId_.reset();
                return;
            }
            if (view.SourceType == EMaterializedViewSourceType::BrokerTopic) {
                continue;
            }
            viewIds.insert(view.ObjectId);

            auto [it, _] = RefreshHandlers_.try_emplace(
                view.ObjectId,
                Host_,
                ChannelFactory_,
                Config_,
                ProgressStore_,
                MasterReadOptions_,
                *leadershipTransactionId,
                RefreshCounter_,
                RefreshTransactionStartCounter_,
                view);
            it->second.Execute(view);
        }

        DropMissingKeys(RefreshHandlers_, viewIds);
    }
};

////////////////////////////////////////////////////////////////////////////////

TMaterializedViewCoordinator::TMaterializedViewCoordinator(
    THost* host,
    TCypressObjectRepositoryPtr repository,
    TMaterializedViewsConfigPtr config,
    NRpc::IChannelFactoryPtr channelFactory)
    : Impl_(New<TImpl>(
        host,
        std::move(repository),
        std::move(config),
        std::move(channelFactory)))
{ }

TMaterializedViewCoordinator::~TMaterializedViewCoordinator() = default;

void TMaterializedViewCoordinator::Start()
{
    Impl_->Start();
}

void TMaterializedViewCoordinator::InitializeProgress(
    const NNative::IClientPtr& client,
    const NApi::ITransactionPtr& transaction,
    TObjectId viewId,
    const TMaterializedViewConfiguration& config)
{
    Impl_->InitializeProgress(client, transaction, viewId, config);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
