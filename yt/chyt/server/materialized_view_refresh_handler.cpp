#include "materialized_view_refresh_handler.h"

#include "config.h"
#include "helpers.h"
#include "host.h"
#include "storage_yt_materialized_view.h"

#include <yt/chyt/client/query_service_proxy.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/client_common.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/queue_client/consumer_client.h>

#include <yt/yt/client/security_client/acl.h>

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
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

constinit const auto Logger = ClickHouseYtLogger;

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

    WaitFor(client->MountTable(consumerPath))
        .ThrowOnError();

    while (GetConsumerTabletState(client, consumerPath) != NTabletClient::ETabletState::Mounted) {
        THROW_ERROR_EXCEPTION_IF(TInstant::Now() >= deadline,
            "Timed out waiting for materialized view queue consumer to become mounted")
            .With("consumer_path", consumerPath)
            .With("timeout", timeout);

        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    }
}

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

////////////////////////////////////////////////////////////////////////////////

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
        const ITransactionPtr& transaction,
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
        const ITransactionPtr& transaction,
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

class TMaterializedViewRefreshHandler
    : public IMaterializedViewRefreshHandler
{
public:
    explicit TMaterializedViewRefreshHandler(TMaterializedViewRefreshContext context)
        : Context_(std::move(context))
    { }

    TMaterializedViewRefreshHandler(const TMaterializedViewRefreshHandler&) = delete;
    TMaterializedViewRefreshHandler& operator=(const TMaterializedViewRefreshHandler&) = delete;

    ~TMaterializedViewRefreshHandler() override
    {
        if (ProfilingProducer_) {
            ProfilingProducer_->SetEnabled(false);
            ProcessedCounter_->Retired.store(true, std::memory_order::release);
        }
    }

    void Execute(
        const TCypressObjectRepository::TMaterializedView& view,
        TTransactionId leadershipTransactionId) override
    {
        if (!ProfilingProducer_) {
            RegisterProfiling(view);
        }

        if (!CachedProgress_) {
            auto progressOrError = Context_.ProgressStore->GetProgress(Context_.Host->GetRootClient(), view.ObjectId);
            if (!progressOrError.IsOK()) {
                YT_TLOG_WARNING("Failed to read materialized view progress")
                    .With("View", view.ObjectName)
                    .With(progressOrError);
                return;
            }
            CachedProgress_ = std::move(progressOrError.Value());
            ReportProgress(CachedProgress_);
        }

        TRefreshAttempt(this, view, leadershipTransactionId).Execute();
        Context_.RefreshCounter.Increment();
    }

    void Initialize(
        const NNative::IClientPtr& client,
        const ITransactionPtr& transaction,
        TObjectId viewId,
        const TMaterializedViewConfiguration& config) const override
    {
        Context_.ProgressStore->EnsureReady(transaction);

        auto partitionInfos = FetchInitialPartitions(client, transaction->GetId(), config);

        auto progress = New<TMaterializedViewProgress>();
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

        Context_.ProgressStore->CreateProgress(transaction, viewId, config.Creator, std::move(progress));
        InitializeSource(transaction, viewId, config.Creator);
    }

protected:
    const TMaterializedViewRefreshContext Context_;

    TMaterializedViewProgressPtr CachedProgress_;

    class TRefreshAttempt
    {
    public:
        TRefreshAttempt(
            TMaterializedViewRefreshHandler* handler,
            const TCypressObjectRepository::TMaterializedView& view,
            TTransactionId leadershipTransactionId)
            : Handler_(handler)
            , Context_(handler->Context_)
            , View_(view)
            , LeadershipTransactionId_(leadershipTransactionId)
            , CurrentProgress_(handler->CachedProgress_)
        { }

        TRefreshAttempt(const TRefreshAttempt&) = delete;
        TRefreshAttempt& operator=(const TRefreshAttempt&) = delete;

        ~TRefreshAttempt()
        {
            Handler_->ResetAttemptState();
        }

        void Execute()
        {
            try {
                DoExecute();
            } catch (const std::exception& ex) {
                OnRefreshError(TError(ex));
                return;
            }

            auto error = FinishRefresh();
            if (error.IsOK() && !RefreshResults_.empty()) {
                error = FinishRefreshTasks();
            }
            if (!error.IsOK()) {
                Handler_->SetCachedProgress(/*progress*/ {});
                YT_TLOG_WARNING("Failed to finish materialized view refresh")
                    .With("View", View_.ObjectName)
                    .With(error);
            }
        }

        TMaterializedViewProgressPtr RunIncrementalRefresh(TObjectId sourceObjectId)
        {
            auto nextProgress = Handler_->PrepareProgress(Client_, Transaction_->GetId(), View_, sourceObjectId);
            if (!nextProgress) {
                return {};
            }

            auto tasks = BuildTasks(
                nextProgress,
                Context_.Config->MaxPartitionsPerRefresh,
                Context_.Config->MaxRowsPerRefresh);

            Handler_->LockTaskSources(Transaction_, tasks);

            RefreshResults_ = RunRefreshTasks(tasks);

            return ApplyRefreshResults(
                CurrentProgress_,
                std::move(nextProgress),
                RefreshResults_,
                TInstant::Now());
        }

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

    private:
        TMaterializedViewRefreshHandler* const Handler_;
        const TMaterializedViewRefreshContext& Context_;
        const TCypressObjectRepository::TMaterializedView& View_;
        const TTransactionId LeadershipTransactionId_;
        const TMaterializedViewProgressPtr CurrentProgress_;

        NNative::IClientPtr Client_;
        ITransactionPtr Transaction_;
        TMaterializedViewProgressPtr NextProgress_;
        std::vector<TRefreshResult> RefreshResults_;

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

            auto setError = Context_.ProgressStore->SetError(
                Context_.Host->GetRootClient(),
                View_.ObjectId,
                error,
                LeadershipTransactionId_);
            if (!setError.IsOK()) {
                YT_TLOG_WARNING("Failed to persist materialized view refresh error")
                    .With("View", View_.ObjectName)
                    .With(setError);
                Handler_->SetCachedProgress(/*progress*/ {});
            } else {
                CurrentProgress_->LastError = error.GetMessage();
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

            Handler_->OnRefreshCommitted(View_);

            Handler_->ReportProgress(NextProgress_, RefreshResults_);
            if (Context_.Host->GetConfig()->QuerySettings->Testing->ThrowExceptionAfterRefreshCommit) {
                return TError("Testing exception after materialized view refresh transaction commit");
            }

            Handler_->SetCachedProgress(std::move(NextProgress_));
            return {};
        }

        TError FinishRefreshTasks()
        {
            const auto& testingConfig = Context_.Host->GetConfig()->QuerySettings->Testing;
            try {
                if (auto breakpointFilename = testingConfig->MaterializedViewConsumerCommitBreakpoint) {
                    HandleBreakpoint(*breakpointFilename, Context_.Host->GetRootClient());
                }
                Handler_->CommitOffsets(Client_, RefreshResults_);
            } catch (const std::exception& ex) {
                return TError(ex);
            }

            auto successCount = std::count_if(RefreshResults_.begin(), RefreshResults_.end(), [] (const auto& result) {
                return result.Result.IsOK();
            });
            YT_TLOG_DEBUG("Materialized view refresh completed")
                .With("View", View_.ObjectName)
                .With("SuccessfulPartitionCount", successCount)
                .With("FailedPartitionCount", std::ssize(RefreshResults_) - successCount);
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

            auto refreshLockPath = Context_.ProgressStore->GetProgressNodePath(View_.ObjectId);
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
            if (Handler_->CanSkipRefresh(Client_, View_) || !StartRefresh()) {
                return;
            }

            NextProgress_ = Handler_->RunWithProgressLock(this, Transaction_, View_);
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

        std::vector<TRefreshResult> RunRefreshTasks(const std::vector<TRefreshTask>& tasks)
        {
            if (tasks.empty()) {
                return {};
            }

            auto insertQuery = LockTargetAndBuildInsert(ELockMode::Shared, /*skipOnConflict*/ true);
            if (!insertQuery) {
                return {};
            }

            auto queries = Handler_->BuildRefreshQueries(insertQuery.get(), tasks);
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

                    TRefreshResult result{
                        .ProgressIndex = task.ProgressIndex,
                        .PartitionIndex = task.PartitionIndex,
                        .OldOffset = task.LowerRowIndex,
                        .Result = task.UpperRowIndex,
                    };

                    auto error = WaitFor(ExecuteRefreshQuery(std::move(query), task.PartitionIndex, transaction->GetId()));
                    if (!error.IsOK()) {
                        // Parent commit aborts any nested transaction whose explicit abort did not succeed.
                        YT_UNUSED_FUTURE(transaction->Abort());
                        YT_TLOG_WARNING("Materialized view partition refresh failed")
                            .With("View", View_.ObjectName)
                            .With("PartitionIndex", task.PartitionIndex)
                            .With(error);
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
            chytRequest->set_query(query);
            Handler_->ConfigureRefreshRequest(chytRequest);

            return req;
        }
    };

    virtual std::vector<TPartitionInfo> FetchInitialPartitions(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TMaterializedViewConfiguration& config) const
    {
        return FetchPartitions(client, transactionId, FromObjectId(config.SourceObjectId));
    }

    virtual std::vector<TPartitionInfo> FetchPartitions(
        const NNative::IClientPtr& /*client*/,
        TTransactionId /*transactionId*/,
        const TYPath& /*sourcePath*/) const
    {
        return {};
    }

    virtual void InitializeSource(
        const ITransactionPtr& /*transaction*/,
        TObjectId /*viewId*/,
        const std::string& /*creator*/) const
    { }

    virtual bool CanSkipRefresh(
        const NNative::IClientPtr& client,
        const TCypressObjectRepository::TMaterializedView& view) const
    {
        if (!CachedProgress_->LastError.empty() || CachedProgress_->HasPendingRows()) {
            return false;
        }

        try {
            // The source may change before the refresh takes its snapshot lock.
            return IsSourceIdle(client, view);
        } catch (const std::exception&) {
            // The locked path reports errors and repairs queue consumers.
            return false;
        }
    }

    virtual TMaterializedViewProgressPtr RunWithProgressLock(
        TRefreshAttempt* attempt,
        const ITransactionPtr& transaction,
        const TCypressObjectRepository::TMaterializedView& view)
    {
        auto sourceObjectId = WaitFor(transaction->LockNode(view.SourcePath, ELockMode::Snapshot))
            .ValueOrThrow().NodeId;
        return attempt->RunIncrementalRefresh(sourceObjectId);
    }

    virtual void OnRefreshCommitted(const TCypressObjectRepository::TMaterializedView& /*view*/) const
    { }

    virtual bool IsSourceIdle(
        const NNative::IClientPtr& client,
        const TCypressObjectRepository::TMaterializedView& view) const
    {
        auto partitionInfos = FetchPartitions(client, /*transactionId*/ {}, view.SourcePath);
        return !HaveSourcePartitionsChanged(CachedProgress_, partitionInfos);
    }

    virtual TMaterializedViewProgressPtr PrepareProgress(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TCypressObjectRepository::TMaterializedView& /*view*/,
        TObjectId sourceObjectId)
    {
        return FetchNextProgress(client, transactionId, sourceObjectId, /*initializeQueueConsumer*/ false);
    }

    virtual void LockTaskSources(
        const ITransactionPtr& /*transaction*/,
        std::span<const TRefreshTask> /*tasks*/) const
    { }

    virtual void ConfigureRefreshRequest(NProto::TChytRequest* /*request*/) const
    { }

    virtual void CommitOffsets(
        const NNative::IClientPtr& /*client*/,
        std::span<const TRefreshResult> /*results*/) const
    { }

    virtual void ResetAttemptState() noexcept
    { }

    TMaterializedViewProgressPtr FetchNextProgress(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        TObjectId sourceObjectId,
        bool initializeQueueConsumer) const
    {
        return TryPrepareNextProgress(
            CachedProgress_,
            FetchPartitions(client, transactionId, FromObjectId(sourceObjectId)),
            initializeQueueConsumer);
    }

    virtual DB::ASTPtr BuildTaskSource(const TRefreshTask& task) const
    {
        return BuildTableSource(task, /*tabletIndex*/ std::nullopt);
    }

    static DB::ASTPtr BuildTableSource(const TRefreshTask& task, std::optional<int> tabletIndex)
    {
        TReadLimit lower;
        lower.SetRowIndex(task.LowerRowIndex);
        TReadLimit upper;
        upper.SetRowIndex(task.UpperRowIndex);
        if (tabletIndex) {
            lower.SetTabletIndex(*tabletIndex);
            upper.SetTabletIndex(*tabletIndex);
        }
        TRichYPath rangedSourcePath(FromObjectId(task.ObjectId));
        rangedSourcePath.SetRanges({TReadRange(std::move(lower), std::move(upper))});
        return std::make_shared<DB::ASTTableIdentifier>(ToString(rangedSourcePath));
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

    void SetCachedProgress(TMaterializedViewProgressPtr progress)
    {
        CachedProgress_ = std::move(progress);
    }

    std::vector<std::string> BuildRefreshQueries(
        DB::ASTInsertQuery* insertQuery,
        std::span<const TRefreshTask> tasks) const
    {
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
            auto source = BuildTaskSource(task);
            if (!alias.empty()) {
                source->setAlias(alias);
            }
            tableExpression->database_and_table_name = std::move(source);
            *childIt = tableExpression->database_and_table_name;
            queries.push_back(insertQuery->formatWithSecretsOneLine());
        }
        return queries;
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

class TStaticTableMaterializedViewRefreshHandler final
    : public TMaterializedViewRefreshHandler
{
public:
    using TMaterializedViewRefreshHandler::TMaterializedViewRefreshHandler;

protected:
    std::vector<TPartitionInfo> FetchPartitions(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath) const override
    {
        auto node = FetchSourceTableAttributes(
            client,
            transactionId,
            sourcePath,
            Context_.MasterReadOptions,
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
};

////////////////////////////////////////////////////////////////////////////////

class TTableRangeMaterializedViewRefreshHandler final
    : public TMaterializedViewRefreshHandler
{
public:
    using TMaterializedViewRefreshHandler::TMaterializedViewRefreshHandler;

protected:
    std::vector<TPartitionInfo> FetchPartitions(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath) const override
    {
        TListNodeOptions options;
        static_cast<TMasterReadOptions&>(options) = Context_.MasterReadOptions;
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

    void LockTaskSources(
        const ITransactionPtr& transaction,
        std::span<const TRefreshTask> tasks) const override
    {
        std::vector<TFuture<TLockNodeResult>> lockFutures;
        lockFutures.reserve(tasks.size());
        for (const auto& task : tasks) {
            lockFutures.push_back(transaction->LockNode(FromObjectId(task.ObjectId), ELockMode::Snapshot));
        }
        WaitFor(AllSucceeded(std::move(lockFutures)))
            .ThrowOnError();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TQueueMaterializedViewRefreshHandler final
    : public TMaterializedViewRefreshHandler
{
public:
    using TMaterializedViewRefreshHandler::TMaterializedViewRefreshHandler;

protected:
    std::vector<TPartitionInfo> FetchPartitions(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TYPath& sourcePath) const override
    {
        auto node = FetchSourceTableAttributes(
            client,
            transactionId,
            sourcePath,
            Context_.MasterReadOptions,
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
            });
        }
        return partitions;
    }

    void InitializeSource(
        const ITransactionPtr& transaction,
        TObjectId viewId,
        const std::string& creator) const override
    {
        Context_.ProgressStore->CreateQueueConsumer(transaction, viewId, creator);
    }

    bool IsSourceIdle(
        const NNative::IClientPtr& client,
        const TCypressObjectRepository::TMaterializedView& view) const override
    {
        if (!CachedProgress_->QueueConsumerInitialized) {
            return false;
        }

        auto partitionInfos = FetchPartitions(client, /*transactionId*/ {}, view.SourcePath);
        if (HaveSourcePartitionsChanged(CachedProgress_, partitionInfos)) {
            return false;
        }

        auto consumerPath = Context_.ProgressStore->GetConsumerPath(view.ObjectId);
        if (GetConsumerTabletState(client, consumerPath) != NTabletClient::ETabletState::Mounted) {
            return false;
        }

        auto subConsumerClient = NQueueClient::CreateSubConsumerClient(
            /*consumerClusterClient*/ client,
            /*queueClusterClient*/ client,
            std::move(consumerPath),
            view.SourcePath);
        auto offsets = WaitFor(subConsumerClient->CollectPartitions(std::ssize(partitionInfos)))
            .ValueOrThrow();
        return std::ranges::none_of(offsets, [&] (const auto& offset) {
            auto partition = CachedProgress_->FindPartitionProgress(
                partitionInfos.front().ObjectId,
                offset.PartitionIndex);
            return !partition || offset.NextRowIndex < partition->NextRowIndex;
        });
    }

    TMaterializedViewProgressPtr PrepareProgress(
        const NNative::IClientPtr& client,
        TTransactionId transactionId,
        const TCypressObjectRepository::TMaterializedView& view,
        TObjectId sourceObjectId) override
    {
        auto consumerPath = Context_.ProgressStore->PrepareQueueConsumer(
            client,
            view.ObjectId,
            view.SourcePath,
            CachedProgress_->QueueConsumerInitialized,
            Context_.Config->TableMountTimeout);
        auto nextProgress = FetchNextProgress(
            client,
            transactionId,
            sourceObjectId,
            !CachedProgress_->QueueConsumerInitialized);

        SubConsumerClient_ = NQueueClient::CreateSubConsumerClient(
            /*consumerClusterClient*/ client,
            /*queueClusterClient*/ client,
            std::move(consumerPath),
            view.SourcePath);
        RecoverConsumerOffsets(client, sourceObjectId, nextProgress ? nextProgress : CachedProgress_);
        return nextProgress;
    }

    void ConfigureRefreshRequest(NProto::TChytRequest* request) const override
    {
        (*request->mutable_settings())["chyt.dynamic_table.enable_dynamic_store_read"] = "1";
    }

    void CommitOffsets(
        const NNative::IClientPtr& client,
        std::span<const TRefreshResult> results) const override
    {
        auto transaction = WaitFor(client->StartTransaction(ETransactionType::Tablet))
            .ValueOrThrow();
        for (const auto& result : results) {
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

    void ResetAttemptState() noexcept override
    {
        SubConsumerClient_.Reset();
    }

    DB::ASTPtr BuildTaskSource(const TRefreshTask& task) const override
    {
        return BuildTableSource(task, task.PartitionIndex);
    }

private:
    NQueueClient::ISubConsumerClientPtr SubConsumerClient_;

    void RecoverConsumerOffsets(
        const NNative::IClientPtr& client,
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
                transaction = WaitFor(client->StartTransaction(ETransactionType::Tablet))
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

class TBrokerMaterializedViewRefreshHandler final
    : public TMaterializedViewRefreshHandler
{
public:
    using TMaterializedViewRefreshHandler::TMaterializedViewRefreshHandler;

private:
    std::vector<TPartitionInfo> FetchInitialPartitions(
        const NNative::IClientPtr& /*client*/,
        TTransactionId /*transactionId*/,
        const TMaterializedViewConfiguration& config) const override
    {
        const auto& ranges = config.BrokerSnapshot.Ranges;
        std::vector<TPartitionInfo> result;
        result.reserve(ranges.size());
        for (const auto& range : ranges) {
            result.push_back({
                .ObjectId = config.SourceObjectId,
                .PartitionIndex = range.PartitionIndex,
                .EndOffset = range.EndOffset,
                .FirstOffset = range.StartOffset,
            });
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TScheduledMaterializedViewRefreshHandler final
    : public TMaterializedViewRefreshHandler
{
public:
    using TMaterializedViewRefreshHandler::TMaterializedViewRefreshHandler;

private:
    bool CanSkipRefresh(
        const NNative::IClientPtr& /*client*/,
        const TCypressObjectRepository::TMaterializedView& /*view*/) const override
    {
        // Retry failed refreshes on every scan so recovery can happen between scheduled timeslots.
        // TODO(buyval01): Support ClickHouse REFRESH SETTINGS for retry limits and backoff.
        const auto& nextRefreshTime = CachedProgress_->NextRefreshTime;
        return nextRefreshTime && TInstant::Now() < *nextRefreshTime;
    }

    TMaterializedViewProgressPtr RunWithProgressLock(
        TRefreshAttempt* attempt,
        const ITransactionPtr& transaction,
        const TCypressObjectRepository::TMaterializedView& view) override
    {
        auto progress = Context_.ProgressStore->GetProgress(transaction, view.ObjectId)
            .ValueOrThrow();
        auto startTime = TInstant::Now();
        if (progress->NextRefreshTime && startTime < *progress->NextRefreshTime) {
            return {};
        }

        const auto& create = view.CreateQuery->as<const DB::ASTCreateQuery&>();
        YT_VERIFY(create.refresh_strategy);
        const auto& strategy = *create.refresh_strategy;

        auto insertQuery = attempt->LockTargetAndBuildInsert(ELockMode::Exclusive, /*skipOnConflict*/ false);
        TRichYPath targetPath(TYPath(insertQuery->table_id.table_name));
        targetPath.SetAppend(strategy.append);
        insertQuery->table_id = DB::StorageID("YT", ToString(targetPath));

        WaitFor(attempt->ExecuteRefreshQuery(
            insertQuery->formatWithSecretsOneLine(),
            /*partitionIndex*/ -1,
            transaction->GetId()))
            .ThrowOnError();
        attempt->CheckRefreshQueryFailpoint();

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

    void ConfigureRefreshRequest(NProto::TChytRequest* request) const override
    {
        // Local overwrite inserts (e.g. aggregates and UNION) reject parallel writers.
        (*request->mutable_settings())["max_insert_threads"] = "1";
    }

    void OnRefreshCommitted(const TCypressObjectRepository::TMaterializedView& view) const override
    {
        // The refresh query skips invalidation while its parent transaction is open.
        try {
            Context_.Host->InvalidateCachedObjectAttributesGlobally(
                {{view.TargetPath, NHydra::NullRevision}},
                EInvalidateCacheMode::Sync,
                Context_.Host->GetConfig()->QuerySettings->Caching->InvalidateRequestTimeout);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to invalidate materialized view target attributes after refresh commit")
                .With("View", view.ObjectName)
                .With("TargetPath", view.TargetPath)
                .With(TError(ex));
        }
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
            return std::make_unique<TStaticTableMaterializedViewRefreshHandler>(context);
        case EMaterializedViewSourceType::TableRange:
            return std::make_unique<TTableRangeMaterializedViewRefreshHandler>(context);
        case EMaterializedViewSourceType::Queue:
            return std::make_unique<TQueueMaterializedViewRefreshHandler>(context);
        case EMaterializedViewSourceType::BrokerTopic:
            return std::make_unique<TBrokerMaterializedViewRefreshHandler>(context);
        case EMaterializedViewSourceType::Query:
            return std::make_unique<TScheduledMaterializedViewRefreshHandler>(context);
    }
    YT_ABORT();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer::NMaterializedView
