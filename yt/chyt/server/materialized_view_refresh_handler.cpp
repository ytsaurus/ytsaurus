#include "materialized_view_refresh_handler.h"

#include "broker_topic.h"
#include "config.h"
#include "helpers.h"
#include "host.h"
#include "query_execution.h"
#include "storage_yt_materialized_view.h"

#include <yt/chyt/client/query_service_proxy.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/client_common.h>
#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/queue_client/consumer_client.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/current_invoker.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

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
#include <iterator>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace NYT::NClickHouseServer::NMaterializedView {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

constinit const auto Logger = ClickHouseYtLogger;

constexpr i64 MaxTabletRefreshRowCount = 10'000;

////////////////////////////////////////////////////////////////////////////////

struct TMaterializedViewPartitionProgress
    : public TYsonStruct
{
    TObjectId ObjectId;
    std::optional<int> PartitionIndex;
    i64 InitialRowIndex = 0;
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
        registrar.Parameter("initial_row_index", &TThis::InitialRowIndex)
            .Default(0)
            .DontSerializeDefault();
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

////////////////////////////////////////////////////////////////////////////////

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

using TMaterializedViewProgressPtr = TIntrusivePtr<TMaterializedViewProgress>;

////////////////////////////////////////////////////////////////////////////////

NTabletClient::ETabletState GetTabletState(
    const NNative::IClientPtr& client,
    const TYPath& path)
{
    return ConvertTo<NTabletClient::ETabletState>(
        WaitFor(client->GetNode(path + "/@tablet_state"))
            .ValueOrThrow());
}

void MountTableAndWait(
    const NNative::IClientPtr& client,
    const TYPath& path,
    TDuration timeout)
{
    auto deadline = TInstant::Now() + timeout;

    if (GetTabletState(client, path) == NTabletClient::ETabletState::Mounted) {
        return;
    }

    WaitFor(client->MountTable(path))
        .ThrowOnError();

    while (GetTabletState(client, path) != NTabletClient::ETabletState::Mounted) {
        THROW_ERROR_EXCEPTION_IF(TInstant::Now() >= deadline,
            "Timed out waiting for materialized view table %v to become mounted",
            path)
            .With("table_path", path)
            .With("timeout", timeout);

        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    }
}

NSecurityClient::TSerializableAccessControlList BuildUserAcl(
    const std::string& user,
    EPermissionSet permissions)
{
    NSecurityClient::TSerializableAccessControlList acl;
    acl.Entries.emplace_back(
        NSecurityClient::ESecurityAction::Allow,
        std::vector{user},
        permissions,
        NSecurityClient::EAceInheritanceMode::ObjectOnly);
    return acl;
}

////////////////////////////////////////////////////////////////////////////////

TYPath GetProgressNodePath(const TYPath& rootPath, TObjectId viewId)
{
    return rootPath + "/progress/" + ToYPathLiteral(ToString(viewId));
}

TYPath GetTabletProgressPath(const TYPath& rootPath)
{
    return rootPath + "/progress/checkpoints";
}

class TMaterializedViewProgressStore
    : public TRefCounted
{
public:
    explicit TMaterializedViewProgressStore(TYPath rootPath)
        : RootPath_(std::move(rootPath))
        , ReadCounter_(ClickHouseYtProfiler().Counter("/materialized_views/progress_read_count"))
        , WriteCounter_(ClickHouseYtProfiler().Counter("/materialized_views/progress_write_count"))
    { }

    void EnsureReady(const IClientBasePtr& client)
    {
        TCreateNodeOptions options;
        options.IgnoreExisting = true;
        options.Recursive = true;
        for (auto suffix : {"/progress", "/consumers"}) {
            WaitFor(client->CreateNode(RootPath_ + suffix, EObjectType::MapNode, options))
                .ThrowOnError();
        }
    }

    TErrorOr<TMaterializedViewProgressPtr> GetProgress(
        const IClientBasePtr& client,
        TObjectId viewId) const
    {
        ReadCounter_.Increment();
        TGetNodeOptions options;
        options.ReadFrom = EMasterChannelKind::Leader;
        return WaitFor(client->GetNode(GetProgressNodePath(RootPath_, viewId), options)
            .Apply(BIND([] (const NYson::TYsonString& yson) {
                return ConvertTo<TMaterializedViewProgressPtr>(yson);
            })));
    }

    void CreateProgress(
        const ITransactionPtr& transaction,
        TObjectId viewId,
        const std::string& creator,
        TMaterializedViewProgressPtr progress) const
    {
        TCreateNodeOptions options;
        options.Attributes = CreateEphemeralAttributes();
        options.Attributes->Set("acl", BuildUserAcl(creator, EPermission::Read | EPermission::Write));
        options.Attributes->Set("value", std::move(progress));
        WaitFor(transaction->CreateNode(
            GetProgressNodePath(RootPath_, viewId),
            EObjectType::Document,
            options))
            .ThrowOnError();
    }

    void SetProgress(
        const ITransactionPtr& transaction,
        TObjectId viewId,
        TMaterializedViewProgressPtr progress) const
    {
        WriteCounter_.Increment();
        WaitFor(transaction->SetNode(
            GetProgressNodePath(RootPath_, viewId),
            NYson::ConvertToYsonString(progress)))
            .ThrowOnError();
    }

    void EnsureTabletProgressTable(
        const NNative::IClientPtr& serviceClient,
        const ITransactionPtr& transaction) const
    {
        static const TTableSchema Schema(
            {
                TColumnSchema("view_id", EValueType::String).SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("part_index", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("progress", EValueType::String),
            },
            /*strict*/ true,
            /*uniqueKeys*/ true);

        auto path = GetTabletProgressPath(RootPath_);
        auto acl = BuildUserAcl(
            serviceClient->GetOptions().GetAuthenticatedUser(),
            EPermission::Read | EPermission::Write | EPermission::Mount);
        TCreateNodeOptions createOptions;
        createOptions.IgnoreExisting = true;
        createOptions.Attributes = CreateEphemeralAttributes();
        createOptions.Attributes->Set("acl", acl);
        createOptions.Attributes->Set("inherit_acl", false);
        createOptions.Attributes->Set("dynamic", true);
        createOptions.Attributes->Set("schema", Schema);
        WaitFor(transaction->CreateNode(path, EObjectType::Table, createOptions))
            .ThrowOnError();

        TGetNodeOptions getOptions;
        getOptions.TransactionId = transaction->GetId();
        getOptions.ReadFrom = EMasterChannelKind::Leader;
        getOptions.Attributes = {"dynamic", "schema", "inherit_acl", "acl"};
        auto attributes = ConvertToNode(WaitFor(serviceClient->GetNode(path + "/@", getOptions))
            .ValueOrThrow())->AsMap();
        THROW_ERROR_EXCEPTION_IF(!attributes->GetChildValueOrThrow<bool>("dynamic"),
            "Materialized view checkpoint table %v must be dynamic",
            path);
        THROW_ERROR_EXCEPTION_IF(attributes->GetChildValueOrThrow<TTableSchema>("schema") != Schema,
            "Materialized view checkpoint table %v has an incompatible schema",
            path);
        THROW_ERROR_EXCEPTION_IF(
            attributes->GetChildValueOrThrow<bool>("inherit_acl") ||
            attributes->GetChildValueOrThrow<NSecurityClient::TSerializableAccessControlList>("acl") != acl,
            "Materialized view checkpoint table %v has an incompatible ACL",
            path);
    }

    TMaterializedViewProgressPtr FindTabletProgress(
        const NNative::IClientPtr& client,
        const ITransactionPtr& transaction,
        TObjectId viewId,
        TDuration mountTimeout) const
    {
        ReadCounter_.Increment();
        auto path = GetTabletProgressPath(RootPath_);
        MountTableAndWait(client, path, mountTimeout);

        auto viewKey = ToString(viewId);
        TLookupRowsOptions options;
        options.Timestamp = transaction->GetStartTimestamp();
        options.ColumnFilter = TColumnFilter({TabletProgressNameTable_->GetIdOrThrow("progress")});
        std::string yson;
        for (i64 index = 0; ; ++index) {
            TUnversionedRowsBuilder keys;
            keys.AddRow(viewKey, index);
            auto rowset = WaitFor(client->LookupRows(path, TabletProgressNameTable_, keys.Build(), options))
                .ValueOrThrow().Rowset;
            const auto& rows = rowset->GetRows();
            if (rows.empty()) {
                if (index == 0) {
                    return nullptr;
                }
                THROW_ERROR_EXCEPTION("Missing checkpoint part %v for materialized view %v",
                    index,
                    viewId);
            }

            const auto& row = rows[0];
            THROW_ERROR_EXCEPTION_IF(row.GetCount() != 1 || row[0].Type != EValueType::String,
                "Invalid checkpoint part %v for materialized view %v",
                index,
                viewId);
            auto part = row[0].AsStringBuf();
            if (index == 0 && std::ssize(part) < MaxStringValueLength) {
                return ConvertTo<TMaterializedViewProgressPtr>(NYson::TYsonStringBuf(part));
            }
            yson.append(part.data(), part.size());
            if (std::ssize(part) < MaxStringValueLength) {
                return ConvertTo<TMaterializedViewProgressPtr>(NYson::TYsonStringBuf(TStringBuf(yson)));
            }
        }
    }

    void WriteTabletProgress(
        const ITransactionPtr& transaction,
        TObjectId viewId,
        const TMaterializedViewProgressPtr& progress) const
    {
        WriteCounter_.Increment();
        TUnversionedRowsBuilder rows;
        auto viewKey = ToString(viewId);
        auto yson = NYson::ConvertToYsonString(progress);
        auto remaining = yson.AsStringBuf();
        i64 index = 0;
        // A short final part terminates the checkpoint even when the previous one was longer.
        while (std::ssize(remaining) >= MaxStringValueLength) {
            rows.AddRow(viewKey, index++, remaining.Head(MaxStringValueLength));
            remaining.remove_prefix(MaxStringValueLength);
        }
        rows.AddRow(viewKey, index, remaining);
        transaction->WriteRows(GetTabletProgressPath(RootPath_), TabletProgressNameTable_, rows.Build());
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
            GetProgressNodePath(RootPath_, viewId) + "/last_error",
            NYson::ConvertToYsonString(error.GetMessage()),
            options));
    }

    void CreateQueueConsumer(
        const IClientBasePtr& client,
        TObjectId viewId,
        const std::string& creator) const
    {
        auto attributes = CreateEphemeralAttributes();
        attributes->Set("acl", BuildUserAcl(creator, EPermission::Read | EPermission::Write | EPermission::Mount));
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
        MountTableAndWait(client, consumerPath, mountTimeout);

        if (!queueConsumerInitialized) {
            WaitFor(client->RegisterQueueConsumer(queuePath, consumerPath, /*vital*/ true))
                .ThrowOnError();
        }

        return consumerPath;
    }

    TYPath GetConsumerPath(TObjectId viewId) const
    {
        return RootPath_ + "/consumers/" + ToYPathLiteral(ToString(viewId));
    }

private:
    const TYPath RootPath_;
    const TNameTablePtr TabletProgressNameTable_ = TNameTable::FromKeyColumns({"view_id", "part_index", "progress"});
    const NProfiling::TCounter ReadCounter_;
    const NProfiling::TCounter WriteCounter_;
};

using TMaterializedViewProgressStorePtr = TIntrusivePtr<TMaterializedViewProgressStore>;

////////////////////////////////////////////////////////////////////////////////

struct TPartitionInfo
{
    TObjectId ObjectId;
    std::optional<int> PartitionIndex;
    i64 EndOffset = 0;
    i64 FirstOffset = 0;
};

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

TRefreshResult MakeRefreshResult(const TRefreshTask& task, const TError& error)
{
    return {
        .ProgressIndex = task.ProgressIndex,
        .PartitionIndex = task.PartitionIndex,
        .OldOffset = task.LowerRowIndex,
        .Result = error.IsOK() ? TErrorOr<i64>(task.UpperRowIndex) : TErrorOr<i64>(error),
    };
}

struct TMaterializedViewRefreshContext
{
    THost* Host = nullptr;
    NRpc::IChannelFactoryPtr ChannelFactory;
    TMaterializedViewProgressStorePtr ProgressStore;
    TMaterializedViewsConfigPtr Config;
    TMasterReadOptions MasterReadOptions;
    NProfiling::TCounter RefreshCounter;
    NProfiling::TCounter RefreshTransactionStartCounter;
};

////////////////////////////////////////////////////////////////////////////////

TInstant ToInstant(std::chrono::sys_seconds timepoint)
{
    return TInstant::MicroSeconds(
        std::chrono::duration_cast<std::chrono::microseconds>(timepoint.time_since_epoch()).count());
}

std::chrono::sys_seconds ToChrono(TInstant timepoint)
{
    return std::chrono::sys_seconds(std::chrono::seconds(timepoint.Seconds()));
}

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
            partition->InitialRowIndex = info.FirstOffset;
            partition->NextRowIndex = info.FirstOffset;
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

////////////////////////////////////////////////////////////////////////////////

struct TRefreshInitializationContext
{
    const TMaterializedViewRefreshContext& Context;
    const NNative::IClientPtr& Client;
    const ITransactionPtr& Transaction;
    TObjectId ViewId;
    const TMaterializedViewConfiguration& Config;

    void CreateProgress(std::span<const TPartitionInfo> partitionInfos) const
    {
        auto progress = New<TMaterializedViewProgress>();
        progress->NextRefreshTime = Config.NextRefreshTime;
        progress->LastCompletedTimeslot = Config.LastCompletedTimeslot;
        for (const auto& info : partitionInfos) {
            auto partition = New<TMaterializedViewPartitionProgress>();
            partition->ObjectId = info.ObjectId;
            partition->PartitionIndex = info.PartitionIndex;
            partition->NextRowIndex = Config.Populate ? info.FirstOffset : info.EndOffset;
            partition->TotalRowCount = info.EndOffset;
            progress->AddPartition(std::move(partition));
        }

        Context.ProgressStore->CreateProgress(Transaction, ViewId, Config.Creator, std::move(progress));
        if (Config.TargetDynamic) {
            Context.ProgressStore->EnsureTabletProgressTable(Context.Host->GetRootClient(), Transaction);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TRefreshState
{
public:
    const TMaterializedViewRefreshContext Context;
    TMaterializedViewProgressPtr CachedProgress;
    bool TabletProgressReconciled = false;

    explicit TRefreshState(TMaterializedViewRefreshContext context)
        : Context(std::move(context))
    { }

    TRefreshState(const TRefreshState&) = delete;
    TRefreshState& operator=(const TRefreshState&) = delete;

    ~TRefreshState()
    {
        if (ProfilingProducer_) {
            ProfilingProducer_->SetEnabled(false);
            ProcessedCounter_->Retired.store(true, std::memory_order::release);
        }
    }

    bool EnsureProgress(const TCypressObjectRepository::TMaterializedView& view)
    {
        if (!ProfilingProducer_) {
            RegisterProfiling(view);
        }

        if (!CachedProgress) {
            auto progressOrError = Context.ProgressStore->GetProgress(Context.Host->GetRootClient(), view.ObjectId);
            if (!progressOrError.IsOK()) {
                YT_TLOG_WARNING("Failed to read materialized view progress")
                    .With("View", view.ObjectName)
                    .With(progressOrError);
                return false;
            }
            CachedProgress = std::move(progressOrError.Value());
            if (view.TargetDynamic && !LastCountedProgress_) {
                LastCountedProgress_ = CachedProgress;
            }
            ReportProgress(CachedProgress);
        }

        return true;
    }

    void ReconcileProcessedOffsets(const TMaterializedViewProgressPtr& progress)
    {
        i64 processedCount = 0;
        for (const auto& partition : progress->GetPartitions()) {
            auto previous = LastCountedProgress_->FindPartitionProgress(partition->ObjectId, partition->PartitionIndex);
            auto oldOffset = previous ? previous->NextRowIndex : partition->InitialRowIndex;
            processedCount += partition->NextRowIndex - oldOffset;
        }
        ProcessedCounter_->Value.fetch_add(processedCount, std::memory_order::relaxed);
        LastCountedProgress_ = progress;
    }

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

private:
    struct TProcessedCounter
        : public TRefCounted
    {
        std::atomic<i64> Value = 0;
        std::atomic<bool> Retired = false;
    };

    NProfiling::TBufferedProducerPtr ProfilingProducer_;
    TIntrusivePtr<TProcessedCounter> ProcessedCounter_;
    TMaterializedViewProgressPtr LastCountedProgress_;

    void RegisterProfiling(const TCypressObjectRepository::TMaterializedView& view)
    {
        auto profilingProducer = New<NProfiling::TBufferedProducer>();
        auto processedCounter = New<TProcessedCounter>();

        auto profiler = ClickHouseYtProfiler()
            .WithTag("view", view.ObjectName)
            .WithTag("view_id", ToString(view.ObjectId));
        profiler.AddProducer("/materialized_views", profilingProducer);
        // Keep the final counter value alive until its first collection after retirement.
        profiler.AddFuncCounter(
            "/materialized_views/processed_offset_count",
            processedCounter,
            [counter = processedCounter.Get(), keepAlive = processedCounter] () mutable {
                bool retired = counter->Retired.load(std::memory_order::acquire);
                auto value = counter->Value.load(std::memory_order::relaxed);
                if (retired) {
                    keepAlive.Reset();
                }
                return value;
            });

        ProfilingProducer_ = std::move(profilingProducer);
        ProcessedCounter_ = std::move(processedCounter);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TRefreshAttempt
{
public:
    TRefreshAttempt(
        TRefreshState* state,
        const TCypressObjectRepository::TMaterializedView& view,
        TTransactionId leadershipTransactionId)
        : Context_(state->Context)
        , View_(view)
        , CurrentProgress_(state->CachedProgress)
        , State_(state)
        , LeadershipTransactionId_(leadershipTransactionId)
    { }

    TRefreshAttempt(const TRefreshAttempt&) = delete;
    TRefreshAttempt& operator=(const TRefreshAttempt&) = delete;

    virtual ~TRefreshAttempt() = default;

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
            State_->CachedProgress.Reset();
            State_->TabletProgressReconciled = false;
            YT_TLOG_WARNING("Failed to finish materialized view refresh")
                .With("View", View_.ObjectName)
                .With(error);
        }
    }

protected:
    const TMaterializedViewRefreshContext& Context_;
    const TCypressObjectRepository::TMaterializedView& View_;
    TMaterializedViewProgressPtr CurrentProgress_;
    TMaterializedViewProgressPtr NextProgress_;

    NNative::IClientPtr Client_;
    ITransactionPtr Transaction_;
    NProto::TChytRequest QueryRequest_;
    std::vector<TRefreshResult> RefreshResults_;

    virtual bool PrepareRefresh() = 0;
    virtual TMaterializedViewProgressPtr RunWithProgressLock() = 0;

    virtual void ValidateSourceBeforeCommit() const
    { }

    virtual void OnRefreshCommitted()
    {
        if (View_.TargetDynamic) {
            State_->ReportProgress(NextProgress_);
        } else {
            State_->ReportProgress(NextProgress_, RefreshResults_);
        }

        const auto& testingConfig = Context_.Host->GetConfig()->QuerySettings->Testing;
        THROW_ERROR_EXCEPTION_IF(!View_.TargetDynamic && testingConfig->ThrowExceptionAfterRefreshCommit,
            "Testing exception after materialized view refresh transaction commit");

        if (!RefreshResults_.empty()) {
            if (const auto& breakpointFilename = testingConfig->MaterializedViewConsumerCommitBreakpoint) {
                HandleBreakpoint(*breakpointFilename, Context_.Host->GetRootClient());
            }
        }
    }

    TObjectId LockSource()
    {
        return WaitFor(Transaction_->LockNode(View_.SourcePath, ELockMode::Snapshot))
            .ValueOrThrow().NodeId;
    }

    template <class TCheck>
    bool ShouldRefresh(TCheck check) const
    {
        if ((View_.TargetDynamic && !State_->TabletProgressReconciled) ||
            !CurrentProgress_->LastError.empty() ||
            CurrentProgress_->HasPendingRows())
        {
            return true;
        }

        try {
            return check();
        } catch (const std::exception&) {
            // The locked path reports errors and repairs queue consumers.
            return true;
        }
    }

    template <class TBuildQueries>
    TMaterializedViewProgressPtr RunIncrementalRefresh(
        TMaterializedViewProgressPtr nextProgress,
        TBuildQueries buildQueries)
    {
        if (!nextProgress) {
            return {};
        }

        auto maxRows = Context_.Config->MaxRowsPerRefresh;
        if (View_.TargetDynamic && (maxRows == 0 || maxRows > MaxTabletRefreshRowCount)) {
            maxRows = MaxTabletRefreshRowCount;
        }
        auto tasks = BuildTasks(nextProgress, Context_.Config->MaxPartitionsPerRefresh, maxRows);

        if (!tasks.empty()) {
            if (View_.TargetDynamic) {
                return RunTabletRefresh(tasks, std::move(nextProgress), buildQueries);
            }

            auto queries = buildQueries(tasks);
            if (!queries.empty()) {
                YT_VERIFY(queries.size() == tasks.size());
                RefreshResults_ = RunRefreshTasks(tasks, std::move(queries));
                ValidateSourceBeforeCommit();
            }
        }

        auto progress = ApplyRefreshResults(
            CurrentProgress_,
            std::move(nextProgress),
            RefreshResults_,
            TInstant::Now());
        if (progress && TabletTransaction_) {
            CommitTabletProgress(progress)
                .ThrowOnError();
        }
        return progress;
    }

    std::shared_ptr<DB::ASTInsertQuery> LockTargetAndBuildInsert(
        ELockMode lockMode,
        bool skipOnConflict)
    {
        if (!TargetObjectId_) {
            auto targetLock = WaitFor(Transaction_->LockNode(View_.TargetPath, lockMode));
            if (skipOnConflict && targetLock.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)) {
                return {};
            }
            TargetObjectId_ = targetLock
                .ValueOrThrow().NodeId;
            ValidateTarget(TargetObjectId_);
        }

        const auto& create = View_.CreateQuery->as<const DB::ASTCreateQuery&>();
        auto insertQuery = std::make_shared<DB::ASTInsertQuery>();
        insertQuery->table_id.table_name = FromObjectId(TargetObjectId_);
        insertQuery->select = create.select->clone();
        insertQuery->children.push_back(insertQuery->select);

        for (const auto& [name, value] : GetMaterializedViewOverflowSettings()) {
            (*QueryRequest_.mutable_settings())[name] = value.safeGet<std::string>();
        }

        return insertQuery;
    }

    TFuture<void> ExecuteRefreshQuery(
        std::string query,
        int partitionIndex,
        TTransactionId transactionId)
    {
        const auto& testingConfig = Context_.Host->GetConfig()->QuerySettings->Testing;
        bool failResponse = testingConfig->FailMaterializedViewRefreshQueryResponseForPartition == partitionIndex;
        return OKFuture
            .Apply(BIND([this, query = std::move(query), transactionId] {
                return CreateRefreshQueryRequest(query, transactionId)->Invoke();
            }))
            .Apply(BIND([failResponse] (const TQueryServiceProxy::TRspExecuteQueryPtr& response) {
                FromProto<TError>(response->error())
                    .ThrowOnError();
                THROW_ERROR_EXCEPTION_IF(failResponse, "Testing lost materialized view refresh query response");
            }));
    }

    void CheckRefreshQueryFailpoint() const
    {
        THROW_ERROR_EXCEPTION_IF(Context_.Host->GetConfig()->QuerySettings->Testing->ThrowExceptionAfterRefreshQuery,
            "Testing exception after materialized view refresh query");
    }

    static DB::ASTPtr BuildTableSource(const TRefreshTask& task, bool useTabletIndex)
    {
        TReadLimit lower;
        lower.SetRowIndex(task.LowerRowIndex);
        TReadLimit upper;
        upper.SetRowIndex(task.UpperRowIndex);
        if (useTabletIndex) {
            lower.SetTabletIndex(task.PartitionIndex);
            upper.SetTabletIndex(task.PartitionIndex);
        }
        TRichYPath rangedSourcePath(FromObjectId(task.ObjectId));
        rangedSourcePath.SetRanges({TReadRange(std::move(lower), std::move(upper))});
        return std::make_shared<DB::ASTTableIdentifier>(ToString(rangedSourcePath));
    }

    std::vector<std::string> BuildTableQueries(
        std::span<const TRefreshTask> tasks,
        bool useTabletIndex)
    {
        return BuildRefreshQueries(tasks, [&] (const TRefreshTask& task) {
            return BuildTableSource(task, useTabletIndex);
        });
    }

    template <class TBuildSource>
    std::vector<std::string> BuildRefreshQueries(
        std::span<const TRefreshTask> tasks,
        TBuildSource buildSource)
    {
        auto insertQuery = LockTargetAndBuildInsert(ELockMode::Shared, /*skipOnConflict*/ true);
        if (!insertQuery) {
            return {};
        }

        auto& selectWithUnion = insertQuery->select->as<DB::ASTSelectWithUnionQuery&>();
        if (!selectWithUnion.list_of_selects || selectWithUnion.list_of_selects->children.size() != 1) {
            THROW_ERROR_EXCEPTION("Materialized view SELECT must contain a single query");
        }
        auto& select = selectWithUnion.list_of_selects->children[0]->as<DB::ASTSelectQuery&>();
        auto* tableExpression = GetSingleTableExpressionOrThrow(&select);

        auto originalSource = tableExpression->table_function
            ? std::exchange(tableExpression->table_function, {})
            : std::exchange(tableExpression->database_and_table_name, {});
        auto childIt = std::ranges::find(tableExpression->children, originalSource);
        YT_VERIFY(childIt != tableExpression->children.end());
        auto alias = originalSource->tryGetAlias();

        std::vector<std::string> queries;
        queries.reserve(tasks.size());
        for (const auto& task : tasks) {
            THROW_ERROR_EXCEPTION_IF(task.ObjectId == TargetObjectId_,
                "Materialized view target table %v cannot also be its source",
                View_.TargetPath)
                .With("target_path", View_.TargetPath);

            DB::ASTPtr source = buildSource(task);
            if (!alias.empty()) {
                source->setAlias(alias);
            }
            auto& taskSource = source->as<DB::ASTTableIdentifier>()
                ? tableExpression->database_and_table_name
                : tableExpression->table_function;
            taskSource = std::move(source);
            *childIt = taskSource;
            queries.push_back(insertQuery->formatWithSecretsOneLine());
        }
        return queries;
    }

private:
    TRefreshState* const State_;
    const TTransactionId LeadershipTransactionId_;

    ITransactionPtr TabletTransaction_;
    TObjectId TargetObjectId_;

    void OnRefreshError(const TError& error)
    {
        State_->TabletProgressReconciled = false;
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

        auto setError = Context_.ProgressStore->SetError(
            Context_.Host->GetRootClient(),
            View_.ObjectId,
            error,
            LeadershipTransactionId_);
        if (!setError.IsOK()) {
            YT_TLOG_WARNING("Failed to persist materialized view refresh error")
                .With("View", View_.ObjectName)
                .With(setError);
            State_->CachedProgress.Reset();
        } else {
            State_->CachedProgress->LastError = error.GetMessage();
        }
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

        try {
            OnRefreshCommitted();
        } catch (const std::exception& ex) {
            return TError(ex);
        }
        State_->CachedProgress = std::move(NextProgress_);

        if (!RefreshResults_.empty()) {
            auto successCount = std::count_if(RefreshResults_.begin(), RefreshResults_.end(), [] (const auto& result) {
                return result.Result.IsOK();
            });
            YT_TLOG_DEBUG("Materialized view refresh completed")
                .With("View", View_.ObjectName)
                .With("SuccessfulPartitionCount", successCount)
                .With("FailedPartitionCount", std::ssize(RefreshResults_) - successCount);
        }
        return {};
    }

    bool StartRefresh()
    {
        TTransactionStartOptions options;
        options.Timeout = Context_.Config->TransactionTimeout;
        if (LeadershipTransactionId_) {
            options.PrerequisiteTransactionIds.push_back(LeadershipTransactionId_);
        }
        Context_.RefreshTransactionStartCounter.Increment();
        Transaction_ = WaitFor(Client_->StartTransaction(ETransactionType::Master, options))
            .ValueOrThrow();

        auto refreshLockPath = GetProgressNodePath(Context_.Config->RootPath, View_.ObjectId);
        auto refreshLockOrError = WaitFor(Transaction_->LockNode(refreshLockPath, ELockMode::Exclusive));
        if (refreshLockOrError.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)) {
            return false;
        }
        refreshLockOrError
            .ThrowOnError();

        return true;
    }

    void DoExecute()
    {
        Client_ = Context_.Host->CreateClient(View_.Creator);
        if (!PrepareRefresh() || !StartRefresh()) {
            return;
        }

        if (View_.TargetDynamic) {
            TabletTransaction_ = StartTabletTransaction();
            if (auto progress = Context_.ProgressStore->FindTabletProgress(
                Context_.Host->GetRootClient(),
                TabletTransaction_,
                View_.ObjectId,
                Context_.Config->TableMountTimeout))
            {
                State_->ReconcileProcessedOffsets(progress);
                progress->LastError = CurrentProgress_->LastError;
                progress->QueueConsumerInitialized = CurrentProgress_->QueueConsumerInitialized;
                CurrentProgress_ = std::move(progress);
            }
            State_->TabletProgressReconciled = true;
        }

        NextProgress_ = RunWithProgressLock();
        if (View_.TargetDynamic && !NextProgress_ && *CurrentProgress_ != *State_->CachedProgress) {
            NextProgress_ = CurrentProgress_;
        }
        if (NextProgress_) {
            Context_.ProgressStore->SetProgress(
                Transaction_,
                View_.ObjectId,
                NextProgress_);
        }
    }

    void ValidateTarget(TObjectId targetId) const
    {
        TGetNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = Context_.MasterReadOptions;
        options.Attributes = {"type", "dynamic", "atomicity"};
        auto node = ConvertToNode(WaitFor(Transaction_->GetNode(FromObjectId(targetId) + "/@", options))
            .ValueOrThrow())->AsMap();

        if (node->GetChildValueOrThrow<EObjectType>("type") != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Materialized view target %v must be a table", View_.TargetPath)
                .With("target_path", View_.TargetPath);
        }

        bool dynamic = node->GetChildValueOrDefault<bool>("dynamic", false);
        THROW_ERROR_EXCEPTION_IF(dynamic && View_.SourceType == EMaterializedViewSourceType::Query,
            "Materialized view target table %v must be static",
            View_.TargetPath)
            .With("target_path", View_.TargetPath);
        THROW_ERROR_EXCEPTION_IF(dynamic != View_.TargetDynamic,
            "Materialized view target table %v changed its dynamic attribute",
            View_.TargetPath)
            .With("expected_dynamic", View_.TargetDynamic);
        THROW_ERROR_EXCEPTION_IF(dynamic && node->GetChildValueOrThrow<EAtomicity>("atomicity") != EAtomicity::Full,
            "Materialized view target table %v requires full atomicity",
            View_.TargetPath);
    }

    ITransactionPtr StartTabletTransaction() const
    {
        TTransactionStartOptions options;
        options.Timeout = Context_.Config->TransactionTimeout;
        return WaitFor(Context_.Host->GetRootClient()->StartTransaction(ETransactionType::Tablet, options))
            .ValueOrThrow();
    }

    TError CommitTabletProgress(const TMaterializedViewProgressPtr& progress)
    {
        ValidateSourceBeforeCommit();
        Context_.ProgressStore->WriteTabletProgress(TabletTransaction_, View_.ObjectId, progress);
        TTransactionCommitOptions options;
        options.PrerequisiteTransactionIds.push_back(Transaction_->GetId());
        return WaitFor(TabletTransaction_->Commit(options));
    }

    template <class TBuildQueries>
    TMaterializedViewProgressPtr RunTabletRefresh(
        std::span<const TRefreshTask> tasks,
        TMaterializedViewProgressPtr progress,
        const TBuildQueries& buildQueries)
    {
        static const THashSet<TErrorCode> RowErrors{
            NTableClient::EErrorCode::KeyCannotBeNaN,
            NTableClient::EErrorCode::StringLikeValueLengthLimitExceeded,
            NTableClient::EErrorCode::RowWeightLimitExceeded,
            NTableClient::EErrorCode::TooManyValuesInRow,
            NTableClient::EErrorCode::SchemaViolation,
            NTabletClient::EErrorCode::TooManyRowsInTransaction,
            NTabletClient::EErrorCode::UniqueIndexConflict,
        };

        // Splitting a SELECT range can change its aggregates, even on a retry.
        int batchSize = 0;
        while (!tasks.empty()) {
            if (batchSize == 0) {
                i64 remaining = MaxTabletRefreshRowCount;
                for (const auto& task : tasks) {
                    auto rowCount = task.UpperRowIndex - task.LowerRowIndex;
                    if (rowCount > remaining) {
                        break;
                    }
                    ++batchSize;
                    remaining -= rowCount;
                }
                YT_VERIFY(batchSize > 0);
            }

            auto batch = tasks.first(batchSize);
            auto queries = buildQueries(batch);
            if (queries.empty()) {
                return {};
            }
            YT_VERIFY(queries.size() == batch.size());

            std::vector<TRefreshResult> results;
            auto error = RunLocalPartitionQueries(batch, std::move(queries), &results);
            if (error.IsOK()) {
                CheckRefreshQueryFailpoint();
                auto nextProgress = ApplyRefreshResults(
                    progress,
                    CloneYsonStruct(progress),
                    results,
                    TInstant::Now());
                error = CommitTabletProgress(nextProgress);
                if (error.IsOK()) {
                    THROW_ERROR_EXCEPTION_IF(Context_.Host->GetConfig()->QuerySettings->Testing->ThrowExceptionAfterRefreshCommit,
                        "Testing exception after materialized view refresh tablet transaction commit");
                    State_->ReconcileProcessedOffsets(nextProgress);
                    progress = std::move(nextProgress);
                } else if (!error.FindMatching(RowErrors)) {
                    // Reconcile ambiguous commits against the checkpoint on the next scan.
                    error.ThrowOnError();
                }
            } else {
                WaitFor(TabletTransaction_->Abort())
                    .ThrowOnError();
                if (error.GetCode() == NYT::EErrorCode::Timeout) {
                    error.ThrowOnError();
                }
            }

            if (!error.IsOK()) {
                TabletTransaction_ = StartTabletTransaction();
                if (batchSize > 1) {
                    batchSize /= 2;
                    continue;
                }

                results.front().Result = error;
                progress = ApplyRefreshResults(
                    progress,
                    CloneYsonStruct(progress),
                    results,
                    TInstant::Now());
                CommitTabletProgress(progress)
                    .ThrowOnError();
            }

            std::ranges::move(results, std::back_inserter(RefreshResults_));
            tasks = tasks.subspan(batchSize);
            batchSize = 0;
            if (!tasks.empty()) {
                TabletTransaction_ = StartTabletTransaction();
            }
        }

        return progress;
    }

    TError RunLocalPartitionQueries(
        std::span<const TRefreshTask> tasks,
        std::vector<std::string> queries,
        std::vector<TRefreshResult>* results)
    {
        std::vector<std::pair<std::string, std::string>> settings{{"max_insert_threads", "1"}};
        for (const auto& [key, value] : QueryRequest_.settings()) {
            settings.emplace_back(key, value);
        }
        const auto& testingConfig = Context_.Host->GetConfig()->QuerySettings->Testing;

        results->reserve(tasks.size());
        for (int index = 0; index < std::ssize(tasks); ++index) {
            const auto& task = tasks[index];
            auto execution = CreateQueryExecution(Context_.Host, {
                .Query = std::move(queries[index]),
                .User = View_.Creator,
                .QueryId = TQueryId::Create(),
                .Settings = settings,
                .ParentTransactionId = Transaction_->GetId(),
                .WriteTransaction = TabletTransaction_,
                .Timeout = Context_.Config->QueryTimeout,
            });
            TError error = execution->Execute();
            if (error.IsOK() && testingConfig->FailMaterializedViewRefreshQueryResponseForPartition == task.PartitionIndex) {
                error = TError("Testing lost materialized view refresh query response");
            }

            results->push_back(MakeRefreshResult(task, error));
            if (!error.IsOK()) {
                return error;
            }
        }
        return {};
    }

    std::vector<TRefreshResult> RunRefreshTasks(
        std::span<const TRefreshTask> tasks,
        std::vector<std::string> queries)
    {
        std::vector<TFuture<TRefreshResult>> taskFutures;
        taskFutures.reserve(tasks.size());
        for (int index = 0; index < std::ssize(tasks); ++index) {
            taskFutures.push_back(BIND([this, task = tasks[index], query = std::move(queries[index])] () mutable {
                TTransactionStartOptions options{
                    .Timeout = Context_.Config->TransactionTimeout,
                    .ParentId = Transaction_->GetId(),
                };
                auto transaction = WaitFor(Client_->StartTransaction(ETransactionType::Master, options))
                    .ValueOrThrow();

                auto error = WaitFor(ExecuteRefreshQuery(std::move(query), task.PartitionIndex, transaction->GetId()));
                if (!error.IsOK()) {
                    // Parent commit aborts any nested transaction whose explicit abort did not succeed.
                    YT_UNUSED_FUTURE(transaction->Abort());
                    YT_TLOG_WARNING("Materialized view partition refresh failed")
                        .With("View", View_.ObjectName)
                        .With("PartitionIndex", task.PartitionIndex)
                        .With(error);
                } else {
                    WaitFor(transaction->Commit())
                        .ThrowOnError();
                }
                return MakeRefreshResult(task, error);
            }).AsyncVia(GetCurrentInvoker()).Run());
        }

        auto taskResults = WaitFor(AllSet(std::move(taskFutures)))
            .ValueOrThrow();
        std::vector<TRefreshResult> results;
        results.reserve(taskResults.size());
        for (auto& result : taskResults) {
            results.push_back(std::move(result)
                .ValueOrThrow());
        }

        CheckRefreshQueryFailpoint();

        return results;
    }

    TQueryServiceProxy::TReqExecuteQueryPtr CreateRefreshQueryRequest(
        const std::string& query,
        TTransactionId transactionId)
    {
        auto instances = Context_.Host->GetDiscoveryNodes();
        if (instances.empty()) {
            THROW_ERROR_EXCEPTION("Cannot execute query since there are no active clique instances");
        }

        auto instanceIt = instances.begin();
        std::advance(instanceIt, RandomNumber<size_t>(instances.size()));
        const auto& [instanceId, attributes] = *instanceIt;
        auto instanceCookie = attributes->Get<int>("job_cookie");
        auto endpoint = NNet::BuildServiceAddress(
            attributes->Get<std::string>("host"),
            attributes->Get<int>("rpc_port"));

        YT_TLOG_DEBUG("Executing materialized view refresh query on clique instance")
            .With("View", View_.ObjectName)
            .With("InstanceId", instanceId)
            .With("InstanceCookie", instanceCookie)
            .With("Endpoint", endpoint);

        TQueryServiceProxy proxy(Context_.ChannelFactory->CreateChannel(endpoint));
        proxy.SetDefaultTimeout(Context_.Config->QueryTimeout);

        auto req = proxy.ExecuteQuery();
        NRpc::SetAuthenticationIdentity(req, NRpc::TAuthenticationIdentity(View_.Creator));
        ToProto(req->mutable_query_id(), TQueryId::Create());
        ToProto(req->mutable_parent_transaction_id(), transactionId);
        auto* chytRequest = req->mutable_chyt_request();
        *chytRequest = QueryRequest_;
        chytRequest->set_query(query);

        return req;
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TAttempt>
class TMaterializedViewRefreshHandler final
    : public IMaterializedViewRefreshHandler
{
public:
    explicit TMaterializedViewRefreshHandler(TMaterializedViewRefreshContext context)
        : State_(std::move(context))
    { }

    void Initialize(
        const NNative::IClientPtr& client,
        const ITransactionPtr& transaction,
        TObjectId viewId,
        const TMaterializedViewConfiguration& config) const override
    {
        State_.Context.ProgressStore->EnsureReady(transaction);
        TAttempt::Initialize({
            .Context = State_.Context,
            .Client = client,
            .Transaction = transaction,
            .ViewId = viewId,
            .Config = config,
        });
    }

    void Execute(
        const TCypressObjectRepository::TMaterializedView& view,
        TTransactionId leadershipTransactionId) override
    {
        if (State_.EnsureProgress(view)) {
            TAttempt(&State_, view, leadershipTransactionId).Execute();
            State_.Context.RefreshCounter.Increment();
        }
    }

private:
    TRefreshState State_;
};

////////////////////////////////////////////////////////////////////////////////

IMapNodePtr FetchSourceTableAttributes(
    const NNative::IClientPtr& client,
    TTransactionId transactionId,
    const TYPath& sourcePath,
    const TMasterReadOptions& masterReadOptions,
    bool expectedDynamic)
{
    TGetNodeOptions options;
    static_cast<TMasterReadOptions&>(options) = masterReadOptions;
    options.TransactionId = transactionId;
    options.Attributes = {"id", "type", "dynamic", "row_count", "tablet_count"};
    auto node = ConvertToNode(WaitFor(client->GetNode(sourcePath + "/@", options))
        .ValueOrThrow())->AsMap();
    if (node->GetChildValueOrThrow<EObjectType>("type") != EObjectType::Table) {
        THROW_ERROR_EXCEPTION("Source is not a table")
            .With("source_path", sourcePath);
    }

    auto dynamic = node->GetChildValueOrDefault<bool>("dynamic", false);
    THROW_ERROR_EXCEPTION_IF(dynamic != expectedDynamic,
        "Materialized view source kind changed")
        .With("source_path", sourcePath)
        .With("expected_dynamic", expectedDynamic)
        .With("actual_dynamic", dynamic);

    return node;
}

////////////////////////////////////////////////////////////////////////////////

class TTableRefreshAttempt final
    : public TRefreshAttempt
{
public:
    using TRefreshAttempt::TRefreshAttempt;

    static void Initialize(const TRefreshInitializationContext& init)
    {
        init.CreateProgress(FetchPartitions(
            init.Context,
            init.Client,
            init.Transaction->GetId(),
            FromObjectId(init.Config.SourceObjectId),
            init.Config.SourceType));
    }

private:
    static std::vector<TPartitionInfo> FetchPartitions(
        const TMaterializedViewRefreshContext& context,
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath,
        EMaterializedViewSourceType sourceType)
    {
        if (sourceType == EMaterializedViewSourceType::TableRange) {
            return FetchTableRange(context, client, transactionId, sourcePath);
        }

        auto node = FetchSourceTableAttributes(
            client,
            transactionId,
            sourcePath,
            context.MasterReadOptions,
            /*expectedDynamic*/ false);
        auto objectId = node->GetChildValueOrThrow<TObjectId>("id");
        auto rowCount = node->FindChildValue<i64>("row_count");
        THROW_ERROR_EXCEPTION_IF(!rowCount,
            "Materialized view source partition has no row count")
            .With("source_path", sourcePath);
        return {TPartitionInfo{
            .ObjectId = objectId,
            .EndOffset = *rowCount,
        }};
    }

    static std::vector<TPartitionInfo> FetchTableRange(
        const TMaterializedViewRefreshContext& context,
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath)
    {
        TListNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = context.MasterReadOptions;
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
                .With("source_type", EMaterializedViewSourceType::TableRange)
                .With("object_id", objectId);
            partitions.push_back({
                .ObjectId = objectId,
                .EndOffset = *rowCount,
            });
        }
        return partitions;
    }

    bool PrepareRefresh() override
    {
        return ShouldRefresh([&] {
            auto partitions = FetchPartitions(
                Context_,
                Client_,
                /*transactionId*/ {},
                View_.SourcePath,
                View_.SourceType);
            return HaveSourcePartitionsChanged(CurrentProgress_, partitions);
        });
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        auto sourceObjectId = LockSource();
        auto partitions = FetchPartitions(
            Context_,
            Client_,
            Transaction_->GetId(),
            FromObjectId(sourceObjectId),
            View_.SourceType);
        auto progress = TryPrepareNextProgress(CurrentProgress_, partitions, /*initializeQueueConsumer*/ false);
        THashSet<TObjectId> lockedSources;
        return RunIncrementalRefresh(std::move(progress), [&] (std::span<const TRefreshTask> tasks) {
            if (View_.SourceType == EMaterializedViewSourceType::TableRange) {
                LockTaskSources(tasks, &lockedSources);
            }
            return BuildTableQueries(tasks, /*useTabletIndex*/ false);
        });
    }

    void LockTaskSources(std::span<const TRefreshTask> tasks, THashSet<TObjectId>* lockedSources) const
    {
        std::vector<TFuture<TLockNodeResult>> lockFutures;
        lockFutures.reserve(tasks.size());
        for (const auto& task : tasks) {
            if (lockedSources->insert(task.ObjectId).second) {
                lockFutures.push_back(Transaction_->LockNode(FromObjectId(task.ObjectId), ELockMode::Snapshot));
            }
        }
        WaitFor(AllSucceeded(std::move(lockFutures)))
            .ThrowOnError();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TQueueRefreshAttempt final
    : public TRefreshAttempt
{
public:
    using TRefreshAttempt::TRefreshAttempt;

    static void Initialize(const TRefreshInitializationContext& init)
    {
        init.CreateProgress(FetchPartitions(
            init.Context,
            init.Client,
            init.Transaction->GetId(),
            FromObjectId(init.Config.SourceObjectId)));
        init.Context.ProgressStore->CreateQueueConsumer(init.Transaction, init.ViewId, init.Config.Creator);
    }

private:
    NQueueClient::ISubConsumerClientPtr SubConsumerClient_;

    static std::vector<TPartitionInfo> FetchPartitions(
        const TMaterializedViewRefreshContext& context,
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath)
    {
        auto node = FetchSourceTableAttributes(
            client,
            transactionId,
            sourcePath,
            context.MasterReadOptions,
            /*expectedDynamic*/ true);
        auto objectId = node->GetChildValueOrThrow<TObjectId>("id");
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
                .FirstOffset = tabletInfos[index].TrimmedRowCount,
            });
        }
        return partitions;
    }

    bool PrepareRefresh() override
    {
        return ShouldRefresh([&] {
            return !IsSourceIdle();
        });
    }

    bool IsSourceIdle() const
    {
        if (!CurrentProgress_->QueueConsumerInitialized) {
            return false;
        }

        auto partitionInfos = FetchPartitions(Context_, Client_, /*transactionId*/ {}, View_.SourcePath);
        if (HaveSourcePartitionsChanged(CurrentProgress_, partitionInfos)) {
            return false;
        }

        auto consumerPath = Context_.ProgressStore->GetConsumerPath(View_.ObjectId);
        if (GetTabletState(Client_, consumerPath) != NTabletClient::ETabletState::Mounted) {
            return false;
        }

        auto subConsumerClient = NQueueClient::CreateSubConsumerClient(
            /*consumerClusterClient*/ Client_,
            /*queueClusterClient*/ Client_,
            std::move(consumerPath),
            View_.SourcePath);
        auto offsets = WaitFor(subConsumerClient->CollectPartitions(std::ssize(partitionInfos)))
            .ValueOrThrow();
        return std::ranges::none_of(offsets, [&] (const auto& offset) {
            auto partition = CurrentProgress_->FindPartitionProgress(
                partitionInfos.front().ObjectId,
                offset.PartitionIndex);
            return !partition || offset.NextRowIndex < partition->NextRowIndex;
        });
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        auto sourceObjectId = LockSource();
        THROW_ERROR_EXCEPTION_IF(sourceObjectId != View_.SourceObjectId,
            "Materialized view source queue has been replaced")
            .With("source_path", View_.SourcePath)
            .With("expected_source_id", View_.SourceObjectId)
            .With("actual_source_id", sourceObjectId);

        auto consumerPath = Context_.ProgressStore->PrepareQueueConsumer(
            Client_,
            View_.ObjectId,
            View_.SourcePath,
            CurrentProgress_->QueueConsumerInitialized,
            Context_.Config->TableMountTimeout);
        auto partitions = FetchPartitions(Context_, Client_, Transaction_->GetId(), FromObjectId(sourceObjectId));
        for (const auto& info : partitions) {
            auto partition = CurrentProgress_->FindPartitionProgress(info.ObjectId, info.PartitionIndex);
            auto nextRowIndex = partition ? partition->NextRowIndex : 0;
            THROW_ERROR_EXCEPTION_IF(nextRowIndex < info.FirstOffset,
                "Unprocessed materialized view source rows were trimmed")
                .With("source_path", View_.SourcePath)
                .With("partition_index", info.PartitionIndex)
                .With("next_row_index", nextRowIndex)
                .With("trimmed_row_count", info.FirstOffset);
        }

        auto nextProgress = TryPrepareNextProgress(
            CurrentProgress_,
            partitions,
            !CurrentProgress_->QueueConsumerInitialized);
        SubConsumerClient_ = NQueueClient::CreateSubConsumerClient(
            /*consumerClusterClient*/ Client_,
            /*queueClusterClient*/ Client_,
            std::move(consumerPath),
            View_.SourcePath);
        RecoverConsumerOffsets(sourceObjectId, nextProgress ? nextProgress : CurrentProgress_);

        (*QueryRequest_.mutable_settings())["chyt.dynamic_table.enable_dynamic_store_read"] = "1";
        return RunIncrementalRefresh(std::move(nextProgress), [&] (std::span<const TRefreshTask> tasks) {
            return BuildTableQueries(tasks, /*useTabletIndex*/ true);
        });
    }

    void OnRefreshCommitted() override
    {
        TRefreshAttempt::OnRefreshCommitted();
        if (RefreshResults_.empty()) {
            return;
        }

        if (View_.TargetDynamic) {
            RecoverConsumerOffsets(View_.SourceObjectId, NextProgress_);
            return;
        }

        auto transaction = WaitFor(Client_->StartTransaction(ETransactionType::Tablet))
            .ValueOrThrow();
        for (const auto& result : RefreshResults_) {
            if (!result.Result.IsOK()) {
                continue;
            }
            SubConsumerClient_->Advance(
                transaction,
                result.PartitionIndex,
                /*oldOffset*/ result.OldOffset,
                /*newOffset*/ result.Result.Value());
        }
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }

    void RecoverConsumerOffsets(
        TObjectId sourceObjectId,
        const TMaterializedViewProgressPtr& progress) const
    {
        const auto& partitions = progress->GetPartitions();
        auto partitionCount = std::ssize(partitions);
        auto partitionInfos = WaitFor(SubConsumerClient_->CollectPartitions(partitionCount))
            .ValueOrThrow();
        ITransactionPtr transaction;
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
            SubConsumerClient_->Advance(
                transaction,
                info.PartitionIndex,
                /*oldOffset*/ info.NextRowIndex,
                /*newOffset*/ nextRowIndex);
        }
        if (transaction) {
            WaitFor(transaction->Commit())
                .ThrowOnError();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

void ValidateBrokerProgress(
    const TMaterializedViewProgressPtr& progress,
    const std::vector<TPartitionInfo>& partitionInfos)
{
    for (const auto& partition : progress->GetPartitions()) {
        auto it = std::ranges::lower_bound(
            partitionInfos,
            partition->PartitionIndex,
            std::ranges::less{},
            &TPartitionInfo::PartitionIndex);
        THROW_ERROR_EXCEPTION_IF(it == partitionInfos.end() || it->PartitionIndex != partition->PartitionIndex,
            "Broker partition %v disappeared",
            partition->PartitionIndex)
            .With("partition", partition->PartitionIndex);
        THROW_ERROR_EXCEPTION_IF(partition->NextRowIndex < it->FirstOffset,
            "Broker partition %v starts at offset %v after materialized view checkpoint %v",
            partition->PartitionIndex,
            it->FirstOffset,
            partition->NextRowIndex)
            .With("partition", partition->PartitionIndex)
            .With("next_offset", partition->NextRowIndex)
            .With("first_offset", it->FirstOffset);
    }
}

class TBrokerRefreshAttempt final
    : public TRefreshAttempt
{
public:
    using TRefreshAttempt::TRefreshAttempt;

    static void Initialize(const TRefreshInitializationContext& init)
    {
        init.CreateProgress(BuildPartitionInfos(init.Config.BrokerSnapshot, init.Config.SourceObjectId));
    }

private:
    DB::StorageID SourceTableId_ = DB::StorageID::createEmpty();
    std::vector<TPartitionInfo> PartitionInfos_;

    static std::vector<TPartitionInfo> BuildPartitionInfos(
        const TBrokerTopicSnapshot& snapshot,
        TObjectId sourceObjectId)
    {
        std::vector<TPartitionInfo> result;
        result.reserve(snapshot.Ranges.size());
        for (const auto& range : snapshot.Ranges) {
            result.push_back({
                .ObjectId = sourceObjectId,
                .PartitionIndex = range.PartitionIndex,
                .EndOffset = range.EndOffset,
                .FirstOffset = range.StartOffset,
            });
        }
        return result;
    }

    DB::StoragePtr ResolveSource() const
    {
        auto* host = Context_.Host;
        auto table = host->GetCypressObjectRepository()->TryGetPersistedTable(SourceTableId_);
        THROW_ERROR_EXCEPTION_IF(!table || table->ObjectId != View_.SourceObjectId,
            "Broker table %Qv changed after the materialized view was created",
            SourceTableId_.getFullTableName());

        auto storage = CreateStorageBrokerTable(
            SourceTableId_,
            table->CreateQuery->as<DB::ASTCreateQuery&>(),
            table->ObjectId,
            host->GetContext());
        auto source = TryGetPersistedBrokerTableSource(storage);
        THROW_ERROR_EXCEPTION_IF(!source || source->SourceIdentity != View_.BrokerSourceIdentity,
            "Broker source %Qv changed after the materialized view was created",
            SourceTableId_.getFullTableName());
        return storage;
    }

    bool PrepareRefresh() override
    {
        const auto& create = View_.CreateQuery->as<const DB::ASTCreateQuery&>();
        const auto* selects = create.select ? create.select->list_of_selects.get() : nullptr;
        THROW_ERROR_EXCEPTION_IF(!selects || selects->children.size() != 1,
            "Broker materialized view %Qv requires a single SELECT query",
            View_.ObjectName);
        const auto* tableExpression = GetSingleTableExpressionOrThrow(
            selects->children[0]->as<const DB::ASTSelectQuery>());
        const auto* identifier = tableExpression->database_and_table_name
            ? tableExpression->database_and_table_name->as<const DB::ASTTableIdentifier>()
            : nullptr;
        THROW_ERROR_EXCEPTION_IF(!identifier, "Broker materialized view %Qv has no source table", View_.ObjectName);
        SourceTableId_ = identifier->getTableId();

        THROW_ERROR_EXCEPTION_IF(!View_.BrokerTopicId && !Context_.Config->AllowBrokerTopicsWithoutId,
            "Materialized view %Qv has no saved broker topic ID",
            View_.ObjectName);
        const auto& fetcher = Context_.Host->GetBrokerMetadataFetcher();
        auto snapshot = WaitFor(fetcher->FetchSnapshot(ResolveSource()))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_IF(snapshot.TopicId != View_.BrokerTopicId,
            "Broker topic ID changed for materialized view %Qv",
            View_.ObjectName);
        PartitionInfos_ = BuildPartitionInfos(snapshot, View_.SourceObjectId);
        return ShouldRefresh([&] {
            return HaveSourcePartitionsChanged(CurrentProgress_, PartitionInfos_);
        });
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        TLockNodeOptions options;
        options.TransactionId = Transaction_->GetId();
        WaitFor(Context_.Host->GetSqlObjectsClient()->LockNode(
            FromObjectId(View_.SourceObjectId),
            ELockMode::Snapshot,
            options))
            .ThrowOnError();

        ValidateBrokerProgress(CurrentProgress_, PartitionInfos_);
        auto nextProgress = TryPrepareNextProgress(
            CurrentProgress_,
            PartitionInfos_,
            /*initializeQueueConsumer*/ false);
        return RunIncrementalRefresh(std::move(nextProgress), [&] (std::span<const TRefreshTask> tasks) {
            return BuildBrokerQueries(tasks);
        });
    }

    void ValidateSourceBeforeCommit() const override
    {
        const auto& fetcher = Context_.Host->GetBrokerMetadataFetcher();
        auto topicId = WaitFor(fetcher->FetchTopicId(ResolveSource()))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_IF(topicId != View_.BrokerTopicId,
            "Broker topic ID changed while refreshing materialized view %Qv",
            View_.ObjectName);
    }

    std::vector<std::string> BuildBrokerQueries(std::span<const TRefreshTask> tasks)
    {
        return BuildRefreshQueries(tasks, [&] (const TRefreshTask& task) {
            return BuildBrokerTopicRangeTableFunction(
                SourceTableId_,
                View_.SourceObjectId,
                View_.BrokerSourceIdentity,
                {
                    .PartitionIndex = task.PartitionIndex,
                    .StartOffset = task.LowerRowIndex,
                    .EndOffset = task.UpperRowIndex,
                });
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

class TScheduledRefreshAttempt final
    : public TRefreshAttempt
{
public:
    using TRefreshAttempt::TRefreshAttempt;

    static void Initialize(const TRefreshInitializationContext& init)
    {
        init.CreateProgress(/*partitionInfos*/ {});
    }

private:
    bool PrepareRefresh() override
    {
        // Retry failed refreshes on every scan so recovery can happen between scheduled timeslots.
        // TODO(buyval01): Support ClickHouse REFRESH SETTINGS for retry limits and backoff.
        const auto& nextRefreshTime = CurrentProgress_->NextRefreshTime;
        return !nextRefreshTime || TInstant::Now() >= *nextRefreshTime;
    }

    TMaterializedViewProgressPtr RunWithProgressLock() override
    {
        auto progress = Context_.ProgressStore->GetProgress(Transaction_, View_.ObjectId)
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
        (*QueryRequest_.mutable_settings())["max_insert_threads"] = "1";
        WaitFor(ExecuteRefreshQuery(
            insertQuery->formatWithSecretsOneLine(),
            /*partitionIndex*/ -1,
            Transaction_->GetId()))
            .ThrowOnError();
        CheckRefreshQueryFailpoint();

        DB::RefreshSchedule schedule(strategy);
        auto timeslotChrono = schedule.timeslotForCompletedRefresh(
            /*last_completed_timeslot*/ ToChrono(progress->LastCompletedTimeslot.value_or(startTime)),
            /*start_time*/ ToChrono(startTime),
            /*end_time*/ ToChrono(TInstant::Now()),
            /*out_of_schedule*/ !progress->LastCompletedTimeslot);
        progress->NextRefreshTime = ComputeNextRefreshTime(schedule, timeslotChrono);
        progress->LastCompletedTimeslot = ToInstant(timeslotChrono);
        progress->LastError.clear();
        return progress;
    }

    void OnRefreshCommitted() override
    {
        // The refresh query skips invalidation while its parent transaction is open.
        try {
            Context_.Host->InvalidateCachedObjectAttributesGlobally(
                {{View_.TargetPath, NHydra::NullRevision}},
                EInvalidateCacheMode::Sync,
                Context_.Host->GetConfig()->QuerySettings->Caching->InvalidateRequestTimeout);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to invalidate materialized view target attributes after refresh commit")
                .With("View", View_.ObjectName)
                .With("TargetPath", View_.TargetPath)
                .With(TError(ex));
        }
        TRefreshAttempt::OnRefreshCommitted();
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

struct TMaterializedViewRefreshHandlerFactory::TImpl
{
    const TMaterializedViewRefreshContext Context;
};

TMaterializedViewRefreshHandlerFactory::TMaterializedViewRefreshHandlerFactory(
    THost* host,
    TMaterializedViewsConfigPtr config,
    NRpc::IChannelFactoryPtr channelFactory)
    : Impl_(std::make_unique<TImpl>(TMaterializedViewRefreshContext{
        .Host = host,
        .ChannelFactory = std::move(channelFactory),
        .ProgressStore = New<TMaterializedViewProgressStore>(config->RootPath),
        .Config = std::move(config),
        .MasterReadOptions = *host->GetConfig()->TableAttributeCache->MasterReadOptions,
        .RefreshCounter = ClickHouseYtProfiler().Counter("/materialized_views/refresh_count"),
        .RefreshTransactionStartCounter = ClickHouseYtProfiler().Counter(
            "/materialized_views/refresh_transaction_start_count"),
    }))
{ }

TMaterializedViewRefreshHandlerFactory::~TMaterializedViewRefreshHandlerFactory() = default;

void TMaterializedViewRefreshHandlerFactory::Initialize() const
{
    const auto& context = Impl_->Context;
    context.ProgressStore->EnsureReady(context.Host->GetRootClient());
}

std::unique_ptr<IMaterializedViewRefreshHandler> TMaterializedViewRefreshHandlerFactory::Create(
    EMaterializedViewSourceType sourceType) const
{
    const auto& context = Impl_->Context;
    switch (sourceType) {
        case EMaterializedViewSourceType::StaticTable:
        case EMaterializedViewSourceType::TableRange:
            return std::make_unique<TMaterializedViewRefreshHandler<TTableRefreshAttempt>>(context);
        case EMaterializedViewSourceType::Queue:
            return std::make_unique<TMaterializedViewRefreshHandler<TQueueRefreshAttempt>>(context);
        case EMaterializedViewSourceType::BrokerTopic:
            return std::make_unique<TMaterializedViewRefreshHandler<TBrokerRefreshAttempt>>(context);
        case EMaterializedViewSourceType::Query:
            return std::make_unique<TMaterializedViewRefreshHandler<TScheduledRefreshAttempt>>(context);
    }
    YT_ABORT();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer::NMaterializedView
