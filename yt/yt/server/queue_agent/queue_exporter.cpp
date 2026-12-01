#include "queue_exporter.h"

#include "helpers.h"
#include "pass_profiler.h"
#include "private.h"
#include "queue_export_manager.h"

#include <yt/yt/ytlib/chunk_client/chunk_spec_fetcher.h>
#include <yt/yt/ytlib/chunk_client/chunk_teleporter.h>
#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>
#include <yt/yt/ytlib/transaction_client/transaction_manager.h>

#include <yt/yt/client/chunk_client/data_statistics.h>
#include <yt/yt/client/chunk_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/client/queue_client/config.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <library/cpp/cron_expression/cron_expression.h>

#include <util/generic/map.h>

namespace NYT::NQueueAgent {

using namespace NApi;
using namespace NAlertManager;
using namespace NConcurrency;
using namespace NChunkClient;
using namespace NCypressClient;
using namespace NHiveClient;
using namespace NProfiling;
using namespace NObjectClient;
using namespace NQueueClient;
using namespace NRpc;
using namespace NSecurityClient;
using namespace NTableClient;
using namespace NTracing;
using namespace NTransactionClient;
using namespace NLogging;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NChunkClient::NProto;
using namespace NTableClient::NProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// The following terminology is used for queue static table exports.
//
// _Exporter_ launches _export tasks_, which export queue data into _exported tables_, and each _exported table_ corresponds to distinct _export (unix) timestamp_.
// The term _export_ itself refers to the described process.
//
// The following convention is used for export unix timestamps.
//
// Queue rows are divided in ranges. Each range
// is described by unix timestamp range [period * k; period * (k + 1)).
// For a fixed period, right bound is used to describe this unix timestamp range and is called export unix timestamp, e.g. export unix timestamp T corresponds
// to range [T - period; T).
//
// Row belongs to the range with export unix timestamp T, iff unix timestamp from its chunk max timestamp
// lies in [T - period; T) or, in case there already is an exported table with such export unix timestamp T, first vacant export unix timestamp.
// The latter can happen if row was flushed too late to be a part of exported table with export unix timestamp T.
//
// The following convention is used for handling time.
//
// Both TInstant and Unix Time measure time since epoch (timezone is UTC).
// TInstant has granularity in milliseconds and we convert it to Unix Time by discarding milliseconds.
// Unix timestamp T corresponds to TInstant::Seconds(T).
// Most of calculations are done with unix time, since we chose our granularity to be in seconds.

//! Find export unix ts range containing #now for a given #exportConfig.
//!
//! Returns [#beginTs; endTs), where endTs is also export unix ts describing the range.
//! Alternatively, beginTs is export unix ts that comes before endTs.
std::pair<ui64, ui64> GetExportUnixTsRange(
    TInstant now,
    const TQueueStaticExportConfigPtr exportConfig)
{
    if (exportConfig->ExportPeriod) {
        auto period = exportConfig->ExportPeriod->Seconds();
        YT_VERIFY(period > 0);

        std::pair<ui64, ui64> result;
        result.first = (now.Seconds() / period) * period;
        result.second = result.first + period;
        return result;
    }

    static const auto UTCTimezone = NDatetime::TTimeZone{};

    TCronExpression cronExpression{*exportConfig->ExportCronSchedule};
    auto nowCivilSecond = NDatetime::Convert(now, UTCTimezone);
    auto endCivilSecond = cronExpression.CronNext(nowCivilSecond);
    return std::pair<ui64, ui64>{
        NDatetime::Convert(cronExpression.CronPrev(endCivilSecond), UTCTimezone).Seconds(),
        NDatetime::Convert(endCivilSecond, UTCTimezone).Seconds()};
}

std::pair<ui64, ui64> GetExportUnixTsRange(
    ui64 unixTs,
    const TQueueStaticExportConfigPtr exportConfig)
{
    return GetExportUnixTsRange(TInstant::Seconds(unixTs), exportConfig);
}

//! The greatest export unix ts lower than #now according to #exportPeriod.
ui64 GetExportUnixTsUpperBound(
    TInstant now,
    const TQueueStaticExportConfigPtr exportConfig)
{
    return GetExportUnixTsRange(now, exportConfig).first;
}

//! Calculate how long the export period before timestamp #exportUnixTs was, according to the provided #exportConfig.
//!
//! \note Function throws if #exportUnixTs is not a valid export timestamp.
ui64 GetLastExportPeriod(ui64 exportUnixTs, const TQueueStaticExportConfigPtr exportConfig)
{
    if (exportConfig->ExportPeriod) {
        return exportConfig->ExportPeriod->Seconds();
    }

    static const auto UTCTimezone = NDatetime::TTimeZone{};

    TCronExpression cronExpression{*exportConfig->ExportCronSchedule};
    auto exportUnixTsCivilSecond = NDatetime::Convert(TInstant::Seconds(exportUnixTs), UTCTimezone);
    if (cronExpression.CronPrev(cronExpression.CronNext(exportUnixTsCivilSecond)) != exportUnixTsCivilSecond) {
        THROW_ERROR_EXCEPTION("Value of exportUnixTs is not a valid export timestamp")
            << TErrorAttribute("exportUnixTs", exportUnixTs)
            << TErrorAttribute("cronExpression", *exportConfig->ExportCronSchedule);
    }
    return exportUnixTs - NDatetime::Convert(cronExpression.CronPrev(exportUnixTsCivilSecond), UTCTimezone).Seconds();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TQueueTabletExportProgress::Register(TRegistrar registrar)
{
    registrar.Parameter("last_chunk", &TThis::LastChunk)
        .Default(NullChunkId);
    registrar.Parameter("max_timestamp", &TThis::MaxTimestamp)
        .Default(NullTimestamp);
    registrar.Parameter("row_count", &TThis::RowCount)
        .Default(0);
    registrar.Parameter("chunk_count", &TThis::ChunkCount)
        .Default(0);
}

////////////////////////////////////////////////////////////////////////////////

void TQueueExportProgress::Update(i64 tabletIndex, TChunkId chunkId, TTimestamp maxTimestamp, i64 rowCount)
{
    auto tabletProgressIt = Tablets.find(tabletIndex);
    if (tabletProgressIt == Tablets.end()) {
        tabletProgressIt = Tablets.emplace(tabletIndex, New<TQueueTabletExportProgress>()).first;
    }

    tabletProgressIt->second->LastChunk = chunkId;
    ++tabletProgressIt->second->ChunkCount;
    tabletProgressIt->second->MaxTimestamp = std::max(tabletProgressIt->second->MaxTimestamp, maxTimestamp);
    tabletProgressIt->second->RowCount = rowCount;
}

void TQueueExportProgress::Register(TRegistrar registrar)
{
    registrar.Parameter("last_successful_export_task_instant", &TThis::LastSuccessfulExportTaskInstant)
        .Default(TInstant::Zero());
    registrar.Parameter("last_export_task_instant", &TThis::LastExportTaskInstant)
        .Default(TInstant::Zero());
    registrar.Parameter("last_successful_export_iteration_instant", &TThis::LastSuccessfulExportIterationInstant)
        .Default(TInstant::Zero());
    registrar.Parameter("last_export_unix_ts", &TThis::LastExportUnixTs)
        .Default(0)
        .Alias("last_exported_fragment_unix_ts");
    registrar.Parameter("tablets", &TThis::Tablets)
        .Default();
    registrar.Parameter("queue_object_id", &TThis::QueueObjectId)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

struct TProgressDiff
{
    i64 RowCount = 0;
    i64 ChunkCount = 0;

    TProgressDiff(const TQueueExportProgressPtr& currentProgress, const TQueueExportProgressPtr& newProgress)
    {
        for (const auto& [tabletIndex, newTabletProgress] : newProgress->Tablets) {
            auto currentTabletProgress = currentProgress->Tablets.Value(tabletIndex, New<TQueueTabletExportProgress>());
            RowCount += newTabletProgress->RowCount - currentTabletProgress->RowCount;
            ChunkCount += newTabletProgress->ChunkCount - currentTabletProgress->ChunkCount;
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TQueueExportTask
    : public TRefCounted
{
public:
    TQueueExportTask(
        NNative::IClientPtr client,
        IInvokerPtr invoker,
        TYPath queue,
        TQueueStaticExportConfigPtr exportConfig,
        TQueueExporterDynamicConfig dynamicConfig,
        bool isInitialInvocation,
        TQueueExportProfilingCountersPtr profilingCounters,
        const TLogger& logger)
        : Client_(std::move(client))
        , Invoker_(std::move(invoker))
        , Connection_(std::move(Client_->GetNativeConnection()))
        , ProfilingCounters_(std::move(profilingCounters))
        , Queue_(std::move(queue))
        , ExportConfig_(std::move(exportConfig))
        , DynamicConfig_(std::move(dynamicConfig))
        , IsInitialInvocation_(isInitialInvocation)
        , Logger(logger.WithTag(
            "ExportDirectory: %v, ExportPeriod: %v, ExportCronSchedule: %v, IsInitialInvocation: %v",
            ExportConfig_->ExportDirectory,
            ExportConfig_->ExportPeriod,
            ExportConfig_->ExportCronSchedule,
            IsInitialInvocation_))
    { }

    TFuture<void> Run()
    {
        return BIND(&TQueueExportTask::DoRun, MakeStrong(this))
            .AsyncVia(Invoker_)
            .Run();
    }

    TError GetExportError() const
    {
        return ExportError_;
    }

    TQueueExportProgressPtr GetExportProgress() const
    {
        return QueueExportProgress_;
    }

private:
    const NNative::IClientPtr Client_;
    const IInvokerPtr Invoker_;
    const NNative::IConnectionPtr Connection_;
    const TQueueExportProfilingCountersPtr ProfilingCounters_;

    const TYPath Queue_;
    const TQueueStaticExportConfigPtr ExportConfig_;
    const TQueueExporterDynamicConfig DynamicConfig_;

    const bool IsInitialInvocation_;

    const TLogger Logger;

    //! Options used for Cypress requests.
    TTransactionalOptions Options_;

    //! Instant of current export task.
    TInstant TaskInstant_;

    //! Upper bound on export unix ts of exported tables created in this export task.
    //! NB: We use the instant above to compute this value, i.e. it corresponds to the host's physical time.
    //! This is fine, see the comment for Run above.
    ui64 ExportUnixTsUpperBound_;
    //! Corresponds to the queue being exported.
    TUserObject QueueObject_;
    TTableSchemaPtr QueueSchema_;
    TMasterTableSchemaId QueueSchemaId_;
    //! Original chunk specs fetched from master.
    std::vector<TChunkSpec> ChunkSpecs_;
    //! Grouping of chunk specs by their corresponding export unix ts.
    TMap<ui64, std::vector<const TChunkSpec*>> ChunkSpecsToExportByUnixTs_;
    //! Ids of hunk chunks referenced by corresponding group of chunk specs scheduled for export.
    THashMap<ui64, std::vector<TChunkId>> HunkChunkIdsToExportByUnixTs_;
    // Export task part error.
    TError ExportError_;
    //! Most recent export progress.
    // Corresponds to export progress currently stored in export directory attribute.
    TQueueExportProgressPtr QueueExportProgress_;

    static constexpr TStringBuf ExportProgressAttributeName_ = "queue_static_export_progress";
    static constexpr TStringBuf ExportDestinationAttributeName_ = "queue_static_export_destination";
    static constexpr TStringBuf ExporterAttributeName_ = "queue_static_exporter";

    struct TTaskPart final
    {
        //! Export unix ts of exported table to be created.
        const ui64 ExportUnixTs;

        //! Chunk specs corresponding to exported table to be created.
        const std::vector<const TChunkSpec*>& ChunkSpecsToExport;

        //! Ids of hunk chunks referenced by chunks corresponding to this task part.
        const std::vector<TChunkId>* HunkChunkIdsToExport = nullptr;

        //! Options used for Cypress requests.
        TTransactionalOptions TransactionOptions;
        //! Corresponds to the actual output table created.
        TUserObject DestinationObject;
        TTransactionPtr UploadTransaction;

        //! Data statistics collected from attaching chunks.
        TDataStatistics DataStatistics;

        bool ShouldExportHunkChunks() const
        {
            return HunkChunkIdsToExport && !HunkChunkIdsToExport->empty();
        }
    };

    std::vector<TTaskPart> TaskParts_;

    //! Performs the following steps:
    //!   1) Starts transaction, obtain locks on input queue (snapshot) and <export_directory>/@queue_static_exporter attribute (shared).
    //!   2) Determines export unix ts upper bound as the most recent exported table that can be created according to the current physical time.
    //!   3) Fetches chunk specs, skipping dynamic stores, already exported chunks and chunks with timestamp larger than
    //!      the export unix timestamp upper bound.
    //!   4) Groups together chunk specs by export unix ts corresponding to their export unix ts.
    //!   5) For tables with hunk chunks drops groups starting with the first one that has a reference to an unsealed hunk chunk.
    //!   6) Creates at most MaxExportedTableCountPerTask exported tables, stopping at the first failure.
    //!
    //! NB: We use the host's physical time to compute the unix ts of the next table to export.
    //! We rely on this time being mostly monotonous and not too different from the cluster time obtained via timestamp generation.
    //! In any case, we will only produce an output table if its unix ts is strictly greater than the one of the last exported table.
    //! If the physical time diverges from the cluster time, the only effect is that some chunks might end up being
    //! exported into later tables, which is perfectly fine.
    void DoRun()
    {
        YT_LOG_INFO("Started export task");
        auto logFinally = Finally([&] {
            YT_LOG_INFO("Finished export task");
        });

        auto transaction = WaitFor(Client_->StartTransaction(ETransactionType::Master))
            .ValueOrThrow();

        auto transactionId = transaction->GetId();
        auto queueObjectId = WaitFor(transaction->LockNode(Queue_, ELockMode::Snapshot))
            .ValueOrThrow()
            .NodeId;

        // We take a shared lock with some fixed fictional attribute key (#ExporterAttributeName_),
        // which acts as exclusive lock for this export directory across all queue agent instances.
        WaitFor(transaction->LockNode(
            ExportConfig_->ExportDirectory,
            ELockMode::Shared,
            TLockNodeOptions{
                .AttributeKey = TString(ExporterAttributeName_),
            }))
            .ThrowOnError();

        Options_.TransactionId = transactionId;

        YT_LOG_INFO("Started export transaction and locked nodes (TransactionId: %v)",
            transactionId);

        TaskInstant_ = TInstant::Now();
        ExportUnixTsUpperBound_ = GetExportUnixTsUpperBound(TaskInstant_, ExportConfig_);

        QueueObject_ = TUserObject(FromObjectId(queueObjectId), transactionId);

        PrepareQueueForExport();
        auto currentExportProgress = ValidateDestinationAndFetchProgress();
        YT_VERIFY(currentExportProgress);
        QueueExportProgress_ = currentExportProgress;
        if (currentExportProgress->LastExportUnixTs >= ExportUnixTsUpperBound_) {
            if (IsInitialInvocation_) {
                YT_LOG_WARNING(
                    "Rows corresponding to this export unix ts have already been exported according to the last export unix ts (ExportUnixTsUpperBound: %v, LastExportUnixTs: %v)",
                    ExportUnixTsUpperBound_,
                    currentExportProgress->LastExportUnixTs);
                return;
            } else {
                THROW_ERROR_EXCEPTION(
                    "Rows corresponding to export unix ts %v have already been exported as last export unix ts is %v",
                    ExportUnixTsUpperBound_,
                    currentExportProgress->LastExportUnixTs);
            }
        }

        FetchChunkSpecs();
        SelectChunkSpecsToExport(currentExportProgress);
        PrepareTaskParts();

        int exportedTableCount = 0;
        auto newExportProgress = CloneYsonStruct(currentExportProgress);
        newExportProgress->QueueObjectId = QueueObject_.ObjectId;

        if (TaskParts_.empty()) {
            // NB(apachee): New export progress is taking into account if there are chunks
            // to export, meaning in this case only last successful export task instant would
            // be changed.
            YT_LOG_DEBUG("No chunks to export, committing export transaction prematurely (TransactionId: %v)",
                transactionId);
        } else {
            for (auto& taskPart : TaskParts_) {
                auto taskPartError = RunTaskPart(taskPart, transaction);
                if (!taskPartError.IsOK()) {
                    YT_LOG_ERROR(taskPartError);
                    ExportError_ = taskPartError;
                    break;
                }

                AdvanceExportProgress(taskPart, newExportProgress);

                ++exportedTableCount;
            }
        }

        int skippedTableCount = std::ssize(TaskParts_) - exportedTableCount;

        newExportProgress->LastExportTaskInstant = TaskInstant_;
        if (skippedTableCount == 0) {
            newExportProgress->LastSuccessfulExportTaskInstant = TaskInstant_;
            newExportProgress->LastSuccessfulExportIterationInstant = TaskInstant_;
        } else {
            YT_VERIFY(!ExportError_.IsOK());
        }

        auto diff = UpdateCypressExportProgress(currentExportProgress, newExportProgress);

        auto commitResultOrError = WaitFor(transaction->Commit());
        THROW_ERROR_EXCEPTION_IF_FAILED(
            commitResultOrError,
            "Error committing main export task transaction for queue %v",
            Queue_);

        QueueExportProgress_ = newExportProgress;

        YT_LOG_DEBUG("Finished creating exported tables (PreparedTableCount: %v, ExportedTableCount: %v, SkippedTableCount: %v)",
            TaskParts_.size(),
            exportedTableCount,
            skippedTableCount);

        ProfilingCounters_->ExportedRows.Increment(diff.RowCount);
        ProfilingCounters_->ExportedChunks.Increment(diff.ChunkCount);
        ProfilingCounters_->ExportedTables.Increment(exportedTableCount);
        ProfilingCounters_->SkippedTables.Increment(skippedTableCount);
    }

    void PrepareTaskParts()
    {
        TaskParts_.reserve(ChunkSpecsToExportByUnixTs_.size());

        int preparedTableCount = 0;

        for (const auto& [exportUnixTs, chunkSpecs] : ChunkSpecsToExportByUnixTs_) {
            if (preparedTableCount >= DynamicConfig_.MaxExportedTableCountPerTask) {
                break;
            }

            TaskParts_.push_back(TTaskPart{
                .ExportUnixTs = exportUnixTs,
                .ChunkSpecsToExport = chunkSpecs,
            });

            auto hunkChunkIdsIt = HunkChunkIdsToExportByUnixTs_.find(exportUnixTs);
            if (hunkChunkIdsIt != HunkChunkIdsToExportByUnixTs_.end()) {
                TaskParts_.back().HunkChunkIdsToExport = &hunkChunkIdsIt->second;
            }

            ++preparedTableCount;
        }

        YT_LOG_DEBUG("Prepared for creating exported tables (TableCount: %v, AvailableTableCount: %v, MaxExportedTableCountPerTask: %v)",
            preparedTableCount,
            ChunkSpecsToExportByUnixTs_.size(),
            DynamicConfig_.MaxExportedTableCountPerTask);
    }

    TError RunTaskPart(TTaskPart& taskPart, const ITransactionPtr& parentTransaction)
    {
        if (taskPart.ChunkSpecsToExport.empty()) {
            return TError();
        }

        try {
            GuardedRunTaskPart(taskPart, parentTransaction);
        } catch (const std::exception& ex) {
            return TError("Queue export task part failed")
                << ex
                << TErrorAttribute("export_unix_ts", taskPart.ExportUnixTs);
        }
        return TError();
    }

    void GuardedRunTaskPart(TTaskPart& taskPart, const ITransactionPtr& parentTransaction)
    {
        auto taskPartTransaction = WaitFor(parentTransaction->StartTransaction(ETransactionType::Master))
            .ValueOrThrow();
        taskPart.TransactionOptions.TransactionId = taskPartTransaction->GetId();

        CreateOutputTable(taskPart);
        BeginUpload(taskPart);
        TeleportChunkMeta(taskPart);
        AttachChunks(taskPart);
        EndUpload(taskPart);

        WaitFor(taskPartTransaction->Commit())
            .ThrowOnError();
    }

    //! Advances #progress in-place by taking into account chunks from task part.
    void AdvanceExportProgress(const TTaskPart& taskPart, TQueueExportProgressPtr& progress) const
    {
        for (const auto chunkSpec : taskPart.ChunkSpecsToExport) {
            TInputChunkPtr chunk = New<TInputChunk>(*chunkSpec);
            // NB: This is guaranteed by setting omit_dynamic_stores(true) while fetching.
            YT_VERIFY(!chunk->IsDynamicStore());

            auto chunkFormat = FromProto<EChunkFormat>(chunkSpec->chunk_meta().format());
            ValidateTableChunkFormatVersioned(chunkFormat, /*versioned*/ false);

            auto miscExt = GetProtoExtension<TMiscExt>(chunkSpec->chunk_meta().extensions());
            auto maxTimestamp = FromProto<TTimestamp>(miscExt.max_timestamp());

            progress->Update(
                chunkSpec->tablet_index(),
                chunk->GetChunkId(),
                maxTimestamp,
                chunkSpec->table_row_index() + miscExt.row_count());
        }

        progress->LastExportUnixTs = taskPart.ExportUnixTs;
    }

    ui64 GetMinExportUnixTs(TTimestamp timestamp)
    {
        // NB: The timestamp is in range [unixTs, unixTs + 1). Since our granularity is in seconds, we can compute the
        // next export unix ts as the strict next tick for the lower bound.
        return GetExportUnixTsRange(UnixTimeFromTimestamp(timestamp), ExportConfig_).second;
    }

    static void GetAndFillBasicAttributes(
        const TLogger& logger,
        const NNative::IClientPtr& client,
        TUserObject& object,
        bool populateSecurityTags)
    {
        const auto& Logger = logger;

        YT_LOG_DEBUG("Started collecting basic attributes");

        auto proxy = CreateObjectServiceReadProxy(client, TMasterReadOptions().ReadFrom);
        auto req = TObjectYPathProxy::GetBasicAttributes(object.GetPath());
        req->set_populate_security_tags(populateSecurityTags);
        SetTransactionId(req, *object.TransactionId);

        auto rspOrError = WaitFor(proxy.Execute(req));
        THROW_ERROR_EXCEPTION_IF_FAILED(
            rspOrError,
            "Error getting basic attributes of queue %v", object.GetPath());

        const auto& rsp = rspOrError.Value();

        object.ObjectId = FromProto<TObjectId>(rsp->object_id());
        object.Type = TypeFromId(object.ObjectId);
        object.ExternalCellTag = FromProto<TCellTag>(rsp->external_cell_tag());
        object.ExternalTransactionId = rsp->has_external_transaction_id()
            ? FromProto<TTransactionId>(rsp->external_transaction_id())
            : *object.TransactionId;
        if (populateSecurityTags) {
            object.SecurityTags =
                FromProto<std::vector<TSecurityTag>>(rsp->security_tags().items());
        }

        YT_LOG_DEBUG("Finished collecting basic attributes");
    }

    IAttributeDictionaryPtr FetchNodeAttributes(const TYPath& path, const std::vector<TStringBuf>& attributeKeys) const
    {
        YT_LOG_DEBUG(
            "Started fetching attributes (Path: %v, PathRequestedAttributes: %v)",
            path,
            attributeKeys);

        // TODO(achulkov2): Change to simple Client_->GetNode with attributes.
        auto proxy = CreateObjectServiceReadProxy(Client_, TMasterReadOptions().ReadFrom);
        auto req = TYPathProxy::Get(path + "/@");
        SetTransactionId(req, Options_.TransactionId);
        ToProto(req->mutable_attributes()->mutable_keys(), attributeKeys);

        auto rspOrError = WaitFor(proxy.Execute(req));
        THROW_ERROR_EXCEPTION_IF_FAILED(
            rspOrError,
            "Error fetching attributes %v for path %v",
            attributeKeys,
            path);

        YT_LOG_DEBUG(
            "Finished fetching attributes (Path: %v, PathRequestedAttributes: %v)",
            path,
            attributeKeys);
        return ConvertToAttributes(TYsonString(rspOrError.Value()->value()));
    }

    void PrepareQueueForExport()
    {
        GetAndFillBasicAttributes(Logger, Client_, QueueObject_, /*populateSecurityTags*/ true);
        YT_VERIFY(QueueObject_.GetObjectIdPath() == QueueObject_.GetPath());

        if (QueueObject_.Type != EObjectType::Table) {
            THROW_ERROR_EXCEPTION(
                "Invalid type of %v: expected %Qlv, %Qlv found",
                Queue_,
                EObjectType::Table,
                QueueObject_.Type);
        }

        auto attributes = FetchNodeAttributes(
            QueueObject_.GetPath(), {"chunk_count", "dynamic", "schema", "schema_id"});

        if (!attributes->Get<bool>("dynamic")) {
            THROW_ERROR_EXCEPTION("Queue %v should be a dynamic table", Queue_);
        }

        QueueSchema_ = attributes->Get<TTableSchemaPtr>("schema");
        QueueSchemaId_ = attributes->Get<TMasterTableSchemaId>("schema_id");
        if (QueueSchema_->IsSorted()) {
            THROW_ERROR_EXCEPTION("Queue %v should be an ordered dynamic table", Queue_);
        }

        if (!ExportConfig_->EnableExportFromQueueWithHunks && QueueSchema_->HasHunkColumns()) {
            THROW_ERROR_EXCEPTION("Exporting queue %v that contains hunk columns is disabled", Queue_);
        }

        QueueObject_.ChunkCount = attributes->Get<i64>("chunk_count");
    }

    TQueueExportProgressPtr ValidateDestinationAndFetchProgress()
    {
        auto exportDirectoryAttributes = FetchNodeAttributes(
            ExportConfig_->ExportDirectory,
            {ExportDestinationAttributeName_, ExportProgressAttributeName_});

        auto destinationConfig = exportDirectoryAttributes->Get<TQueueStaticExportDestinationConfig>(ExportDestinationAttributeName_);
        if (destinationConfig.OriginatingQueueId != QueueObject_.ObjectId) {
            THROW_ERROR_EXCEPTION(
                "Destination config is not configured to accept exports from queue %v, configured id %v does not match queue id %v",
                Queue_,
                destinationConfig.OriginatingQueueId,
                QueueObject_.ObjectId);
        }

        auto currentExportProgress = exportDirectoryAttributes->Find<TQueueExportProgressPtr>(ExportProgressAttributeName_);

        // COMPAT(apachee): There are exports without "queue_object_id" field set. We do not want to ignore export progress in this case.
        if (currentExportProgress && !currentExportProgress->QueueObjectId) {
            currentExportProgress->QueueObjectId = QueueObject_.ObjectId;
        }

        // NB(apachee): If export progress corresponds to different queue, then assume it's the first export in this directory.
        if (currentExportProgress && currentExportProgress->QueueObjectId == QueueObject_.ObjectId) {
            return currentExportProgress;
        }

        return New<TQueueExportProgress>();
    }

    THashSet<TChunkId> FetchUnsealedHunkChunkIds(const std::vector<TChunkId>& hunkChunkIds) const
    {
        for (auto hunkChunkId : hunkChunkIds) {
            if (QueueObject_.ExternalCellTag != CellTagFromId(hunkChunkId)) {
                THROW_ERROR_EXCEPTION("Encountered hunk chunk with unexpected cell tag")
                    << TErrorAttribute("actual_cell_tag", CellTagFromId(hunkChunkId))
                    << TErrorAttribute("expected_cell_tag", QueueObject_.ExternalCellTag);
            }
        }

        auto proxy = CreateObjectServiceReadProxy(
            Client_,
            TMasterReadOptions().ReadFrom,
            QueueObject_.ExternalCellTag);

        THashSet<TChunkId> unsealedHunkChunkIds;
        auto fetchChunkBatch = [&] (i64 lowerChunkIndex, i64 upperChunkIndex) {
            YT_LOG_DEBUG("Started fetching seal state for a batch of hunk chunks (LowerChunkIndex: %v, UpperChunkIndex: %v)",
                lowerChunkIndex,
                upperChunkIndex);

            auto batchReq = proxy.ExecuteBatch();

            for (int chunkIndex = lowerChunkIndex; chunkIndex < upperChunkIndex; ++chunkIndex) {
                auto hunkChunkId = hunkChunkIds[chunkIndex];
                auto req = TYPathProxy::Get(FromObjectId(hunkChunkId) + "/@sealed");
                batchReq->AddRequest(req);
            }

            auto batchRspOrError = WaitFor(batchReq->Invoke());
            auto cumulativeError = GetCumulativeError(batchRspOrError);
            if (!cumulativeError.IsOK()) {
                THROW_ERROR_EXCEPTION("Error fetching hunk chunk seal state from master cell")
                    << TErrorAttribute("master_cell_tag", QueueObject_.ExternalCellTag)
                    << cumulativeError;
            }

            auto responses = batchRspOrError.Value()->GetResponses<TYPathProxy::TRspGet>();
            if (std::ssize(responses) != upperChunkIndex - lowerChunkIndex) {
                THROW_ERROR_EXCEPTION("Master cell returned hunk chunk seal state response of unexpected size")
                    << TErrorAttribute("master_cell_tag", QueueObject_.ExternalCellTag)
                    << TErrorAttribute("actual_response_size", responses.size())
                    << TErrorAttribute("expected_response_size", upperChunkIndex - lowerChunkIndex);
            }

            for (int responseIndex = 0; responseIndex < std::ssize(responses); ++responseIndex) {
                auto maybeResponseValue = responses[responseIndex].ValueOrThrow();
                if (!maybeResponseValue) {
                    THROW_ERROR_EXCEPTION("Upon fetching chunk seal states unexpectedely encountered null subresponse")
                        << TErrorAttribute("response_index", responseIndex)
                        << TErrorAttribute("total_response_size", responses.size())
                        << TErrorAttribute("chunk_id", hunkChunkIds[lowerChunkIndex + responseIndex]);
                }

                auto responseValue = maybeResponseValue->value();
                auto sealed = ConvertTo<bool>(TYsonString(responseValue));
                if (!sealed) {
                    auto hunkChunkId = hunkChunkIds[lowerChunkIndex + responseIndex];
                    unsealedHunkChunkIds.insert(hunkChunkId);
                }
            }
        };

        for (i64 lowerChunkIndexToFetch = 0;
            lowerChunkIndexToFetch < std::ssize(hunkChunkIds);
            lowerChunkIndexToFetch += DynamicConfig_.MaxHunkChunkCountPerFetch)
        {
            fetchChunkBatch(
                lowerChunkIndexToFetch,
                std::min(
                    lowerChunkIndexToFetch + DynamicConfig_.MaxHunkChunkCountPerFetch,
                    std::ssize(hunkChunkIds)));
        }

        YT_LOG_DEBUG("Finished fetching hunk chunk seal state (HunkChunkCount: %v, UnsealedHunkChunkCount: %v)",
            hunkChunkIds.size(),
            unsealedHunkChunkIds.size());

        return unsealedHunkChunkIds;
    }

    // For each time segment we find all its corresponding hunk chunks and filter out
    // all the time segments starting from the one that contains unsealed hunk chunk (if present),
    // because journal hunk chunks must be sealed before being exported.
    void FilterChunkSpecsByHunkChunkSealState()
    {
        std::vector<TChunkId> allHunkChunkIds;
        THashMap<ui64, std::vector<TChunkId>> hunkChunkIdsByUnixTs;

        for (const auto& [exportUnixTs, chunkSpecs] : ChunkSpecsToExportByUnixTs_) {
            auto& currentHunkChunkIds = hunkChunkIdsByUnixTs[exportUnixTs];
            for (const auto* chunkSpec : chunkSpecs) {
                if (auto hunkChunkRefsExt = FindProtoExtension<THunkChunkRefsExt>(chunkSpec->chunk_meta().extensions())) {
                    for (const auto& ref : hunkChunkRefsExt->refs()) {
                        currentHunkChunkIds.push_back(FromProto<TChunkId>(ref.chunk_id()));
                    }
                }
            }

            SortUnique(currentHunkChunkIds);
            allHunkChunkIds.insert(allHunkChunkIds.end(), currentHunkChunkIds.begin(), currentHunkChunkIds.end());
        }

        SortUnique(allHunkChunkIds);

        if (allHunkChunkIds.empty()) {
            return;
        }

        auto unsealedHunkChunkIds = FetchUnsealedHunkChunkIds(allHunkChunkIds);

        for (auto chunkSpecsIt = ChunkSpecsToExportByUnixTs_.begin();
            chunkSpecsIt != ChunkSpecsToExportByUnixTs_.end();
            ++chunkSpecsIt)
        {
            auto exportUnixTs = chunkSpecsIt->first;
            auto& hunkChunkIds = GetOrCrash(hunkChunkIdsByUnixTs, exportUnixTs);

            for (auto hunkChunkId : hunkChunkIds) {
                if (unsealedHunkChunkIds.contains(hunkChunkId)) {
                    auto skippedGroupCount = std::distance(chunkSpecsIt, ChunkSpecsToExportByUnixTs_.end());

                    YT_LOG_DEBUG("Stopped selecting chunks for export due to unsealed hunk chunks "
                        "(ExportUnixTs: %v, UnsealedHunkChunkId: %v, SkippedGroupCount: %v, TotalGroupCount: %v)",
                        exportUnixTs,
                        hunkChunkId,
                        skippedGroupCount,
                        ChunkSpecsToExportByUnixTs_.size());

                    // TODO(akozhikhov): Consider erasing only the suffix of the chunk spec list that has a reference to
                    // unsealed journal chunk. This can potentially speed up exporing of the data, however the degree of
                    // such speed up is not obvious and shall be researched relying on actual use cases.
                    ChunkSpecsToExportByUnixTs_.erase(chunkSpecsIt, ChunkSpecsToExportByUnixTs_.end());
                    return;
                }
            }

            if (!hunkChunkIds.empty()) {
                EmplaceOrCrash(HunkChunkIdsToExportByUnixTs_, exportUnixTs, std::move(hunkChunkIds));
            }
        }
    }

    void SelectChunkSpecsToExport(const TQueueExportProgressPtr& currentExportProgress)
    {
        std::map<i64, std::vector<const TChunkSpec*>> tabletToChunkSpecs;
        for (const auto& chunkSpec : ChunkSpecs_) {
            tabletToChunkSpecs[chunkSpec.tablet_index()].push_back(&chunkSpec);
        }

        // NB(apachee): It is possible that rows corresponding to the last exported table were flushed late, in which case we export those rows to the next exported table.
        auto initialAccumulatedMinExportUnixTs = GetExportUnixTsRange(
            currentExportProgress->LastExportUnixTs,
            ExportConfig_).second;

        for (const auto& [tabletIndex, chunkSpecs] : tabletToChunkSpecs) {
            auto lastExportedSpecIt = std::find_if(chunkSpecs.begin(), chunkSpecs.end(), [&, tabletIndex = tabletIndex] (auto* chunkSpec) {
                auto tabletProgressIt = currentExportProgress->Tablets.find(tabletIndex);
                return tabletProgressIt != currentExportProgress->Tablets.end() && tabletProgressIt->second->LastChunk == FromProto<TChunkId>(chunkSpec->chunk_id());
            });

            if (lastExportedSpecIt != chunkSpecs.end()) {
                auto* chunkSpec = *lastExportedSpecIt;
                auto miscExt = GetProtoExtension<TMiscExt>(chunkSpec->chunk_meta().extensions());
                auto& tabletProgress = GetOrCrash(currentExportProgress->Tablets, tabletIndex);
                bool rowCountMatches = chunkSpec->table_row_index() + miscExt.row_count() == tabletProgress->RowCount;
                if (!rowCountMatches) {
                    ProfilingCounters_->RowCountMismatches.Increment();
                    if (DynamicConfig_.EnableRowCountCheck) {
                        YT_LOG_ALERT_AND_THROW(
                            "Mismatch between last chunk from tablet progress and row count from progress (TabletProgressLastChunk: %v, TabletProgressRowCount: %v, FoundChunkRowIndex: %v, FoundChunkRowCount: %v)",
                            tabletProgress->LastChunk,
                            tabletProgress->RowCount,
                            chunkSpec->table_row_index(),
                            miscExt.row_count());
                    }
                }
            }

            // NB(apachee): Monotonically increasing export unix ts to provide intra-tablet chunk order.
            // It is required in case of weak commit ordering, as in this case latter chunks might have smaller max timestamps.
            ui64 accumulatedMinExportUnixTs = initialAccumulatedMinExportUnixTs;

            auto specToExportIt = (lastExportedSpecIt == chunkSpecs.end() ? chunkSpecs.begin() : (lastExportedSpecIt + 1));
            for (; specToExportIt != chunkSpecs.end(); ++specToExportIt) {
                auto* chunkSpec = *specToExportIt;
                // TODO(achulkov2): Get rid of this allocation?
                TInputChunkPtr chunk = New<TInputChunk>(*chunkSpec);
                // NB: This is guaranteed by setting omit_dynamic_stores(true) while fetching.
                YT_VERIFY(!chunk->IsDynamicStore());

                auto chunkFormat = FromProto<EChunkFormat>(chunkSpec->chunk_meta().format());
                ValidateTableChunkFormatVersioned(chunkFormat, /*versioned*/ false);

                auto miscExt = GetProtoExtension<TMiscExt>(chunkSpec->chunk_meta().extensions());
                auto maxTimestamp = FromProto<TTimestamp>(miscExt.max_timestamp());
                accumulatedMinExportUnixTs = std::max(accumulatedMinExportUnixTs, GetMinExportUnixTs(maxTimestamp));
                // We only export chunks which are compatible with the export unix ts upper bound.
                if (accumulatedMinExportUnixTs > ExportUnixTsUpperBound_) {
                    // NB: Latter chunks might have smaller max timestamps in case of weak commit ordering, but we do
                    // not export any of them to maintain intra-tablet chunk order within the exported tables.
                    break;
                }

                ChunkSpecsToExportByUnixTs_[accumulatedMinExportUnixTs].push_back(chunkSpec);
            }
        }

        if (QueueSchema_->HasHunkColumns()) {
            FilterChunkSpecsByHunkChunkSealState();
        }
    }

    void FetchChunkSpecs()
    {
        YT_LOG_DEBUG("Started fetching chunk specs (Count: %v)", QueueObject_.ChunkCount);

        auto prepareFetchRequest = [&] (const TChunkOwnerYPathProxy::TReqFetchPtr& request, int /*index*/) {
            request->add_extension_tags(TProtoExtensionTag<TMiscExt>::Value);
            request->add_extension_tags(TProtoExtensionTag<THunkChunkRefsExt>::Value);
            request->set_omit_dynamic_stores(true);
            SetTransactionId(request, *QueueObject_.TransactionId);
        };

        auto chunkSpecFetcher = New<TMasterChunkSpecFetcher>(
            Client_,
            TMasterReadOptions{},
            Connection_->GetNodeDirectory(),
            Connection_->GetInvoker(),
            Connection_->GetConfig()->MaxChunksPerFetch,
            Connection_->GetConfig()->MaxChunksPerLocateRequest,
            prepareFetchRequest,
            Logger);

        chunkSpecFetcher->Add(
            QueueObject_.ObjectId,
            QueueObject_.ExternalCellTag,
            // XXX(achulkov2, gritukan): YT-11825
            /*chunkCount*/ -1);

        WaitFor(chunkSpecFetcher->Fetch())
            .ThrowOnError();

        ChunkSpecs_ = chunkSpecFetcher->GetChunkSpecsOrderedNaturally();
        YT_LOG_DEBUG("Finished fetching chunk specs (Count: %v)", ChunkSpecs_.size());
    }

    TString GetOutputTableName(ui64 unixTs)
    {
        auto periodInSeconds = GetLastExportPeriod(unixTs, ExportConfig_);

        if (!ExportConfig_->UseUpperBoundForTableNames) {
            unixTs -= periodInSeconds;
        }

        auto instant = TInstant::Seconds(unixTs);

        auto outputTableName = ExportConfig_->OutputTableNamePattern;

        std::vector<std::pair<TString, TString>> variables = {
            {"%UNIX_TS", ToString(unixTs)},
            {"%PERIOD", ToString(periodInSeconds)},
            {"%ISO", instant.ToStringUpToSeconds()},
        };

        // Replace all occurrences of variables with their values.
        for (const auto& [variable, value] : variables) {
            for (size_t position = 0; (position = outputTableName.find(variable, position)) != TString::npos; ) {
                outputTableName.replace(position, variable.length(), value);
            }
        }

        return instant.FormatGmTime(outputTableName.c_str());
    }

    void CreateOutputTable(TTaskPart& taskPart)
    {
        auto destinationPath = Format(
            "%s/%v",
            ExportConfig_->ExportDirectory,
            GetOutputTableName(taskPart.ExportUnixTs));
        taskPart.DestinationObject = TUserObject(destinationPath, taskPart.TransactionOptions.TransactionId);

        TCreateNodeOptions createOptions;
        createOptions.TransactionId = taskPart.TransactionOptions.TransactionId;
        createOptions.Attributes = CreateEphemeralAttributes();
        if (ExportConfig_->ExportTtl) {
            // NB(apachee): We use task part export ts to calculate expiration time for easier #ExportTtl logic. This may potentially
            // lead to exported table being deleted right away leading to some overhead for queue agent and master, but this should
            // rarely be the case, so we ignore it at this moment.
            // NB(apachee): For TInstant <-> Unix Time conversion clarification see the comment at the top.
            // TODO(apachee): Implement exported table skipping mechanics to further reduce queue agent and master load.
            createOptions.Attributes->Set("expiration_time", TInstant::Seconds(taskPart.ExportUnixTs) + ExportConfig_->ExportTtl);
        }
        if (QueueSchema_->HasHunkColumns()) {
            // NB: Teleportation of (journal) hunk chunks is not allowed.
            createOptions.Attributes->Set("external_cell_tag", QueueObject_.ExternalCellTag);
            createOptions.Attributes->Set("has_hunk_chunk_list", true);
        }
        try {
            WaitFor(Client_->CreateNode(taskPart.DestinationObject.GetPath(), EObjectType::Table, createOptions))
                .ThrowOnError();
        } catch (const TErrorException& ex) {
            if (ex.Error().FindMatching(NYTree::EErrorCode::AlreadyExists)) {
                // NB(apachee): Enrich exported table already exists error with more details and possible solutions.
                THROW_ERROR_EXCEPTION(
                    "Generated output table name uniqueness invariant violated: output table name pattern should be unique for each export unix ts, "
                    "you may need to adjust (usually increase) export period or export cron schedule to match your output table name pattern")
                    << TErrorAttribute("output_table_name_pattern", ExportConfig_->OutputTableNamePattern)
                    << TErrorAttribute("export_period", ExportConfig_->ExportPeriod)
                    << TErrorAttribute("export_cron_expression", ExportConfig_->ExportCronSchedule)
                    << TErrorAttribute("export_unix_ts", taskPart.ExportUnixTs)
                    << ex;
            } else {
                throw;
            }
        }

        YT_LOG_DEBUG(
            "Created output node for export (DestinationPath: %v, OutputTableNamePattern: %v, UseUpperBoundForTableNames: %v, ExportTtl: %v, ExportUnixTs: %v)",
            taskPart.DestinationObject.GetPath(),
            ExportConfig_->OutputTableNamePattern,
            ExportConfig_->UseUpperBoundForTableNames,
            ExportConfig_->ExportTtl,
            taskPart.ExportUnixTs);

        GetAndFillBasicAttributes(Logger, Client_, taskPart.DestinationObject, /*populateSecurityTags*/ false);
    }

    TCellTagList GetAffectedCellTags(
        const TTaskPart& taskPart,
        const std::optional<TCellTag> cellTagToExclude)
    {
        THashSet<TCellTag> cellTags;

        auto populateCellTags = [&] (TChunkId chunkId) {
            auto cellTag = CellTagFromId(chunkId);
            cellTags.insert(cellTag);
        };

        for (const auto& chunkSpec : taskPart.ChunkSpecsToExport) {
            auto chunkId = FromProto<TChunkId>(chunkSpec->chunk_id());
            populateCellTags(chunkId);
        }
        // NB: This is done just to ensure later on that all the chunks (including hunk ones) actually reside
        // on the destitaion cell as we are not allowing teleporation in case of presence of (journal) hunk chunks.
        if (taskPart.HunkChunkIdsToExport) {
            for (const auto& hunkChunkId : *taskPart.HunkChunkIdsToExport) {
                populateCellTags(hunkChunkId);
            }
        }

        cellTags.insert(taskPart.DestinationObject.ExternalCellTag);

        if (cellTagToExclude) {
            cellTags.erase(*cellTagToExclude);
        }

        return {cellTags.begin(), cellTags.end()};
    }

    void BeginUpload(TTaskPart& taskPart)
    {
        auto destinationObjectCellTag = CellTagFromId(taskPart.DestinationObject.ObjectId);

        auto cellTags = GetAffectedCellTags(
            taskPart,
            /*cellTagToExclude*/ destinationObjectCellTag);

        if (QueueSchema_->HasHunkColumns() &&
            !cellTags.empty() &&
            (cellTags.size() != 1 || cellTags[0] != taskPart.DestinationObject.ExternalCellTag))
        {
            THROW_ERROR_EXCEPTION("Cannot perform cross-cell export of a queue that contains hunks")
                << TErrorAttribute("queue_object_cell_tag", QueueObject_.ExternalCellTag)
                << TErrorAttribute("destination_object_cell_tag", destinationObjectCellTag)
                << TErrorAttribute("destination_object_external_cell_tag", taskPart.DestinationObject.ExternalCellTag)
                << TErrorAttribute("affected_cell_tags", ToString(cellTags));
        }

        auto proxy = CreateObjectServiceWriteProxy(Client_, destinationObjectCellTag);

        auto req = TChunkOwnerYPathProxy::BeginUpload(taskPart.DestinationObject.GetObjectIdPath());
        req->set_update_mode(ToProto(EUpdateMode::Overwrite));
        req->set_lock_mode(ToProto(ELockMode::Exclusive));
        if (CanUseSchemaId(taskPart)) {
            ToProto(req->mutable_table_schema_id(), QueueSchemaId_);
        } else {
            ToProto(req->mutable_table_schema(), QueueSchema_);
        }
        req->set_schema_mode(ToProto(ETableSchemaMode::Strong));

        req->set_upload_transaction_title(Format(
            "Exporting queue %v to static table %v",
            Queue_,
            taskPart.DestinationObject.GetPath()));

        ToProto(req->mutable_upload_transaction_secondary_cell_tags(), cellTags);
        req->set_upload_transaction_timeout(
            ToProto(Connection_->GetConfig()->UploadTransactionTimeout));
        GenerateMutationId(req);

        SetTransactionId(req, taskPart.TransactionOptions.TransactionId);

        auto rspOrError = WaitFor(proxy.Execute(req));
        THROW_ERROR_EXCEPTION_IF_FAILED(
            rspOrError, "Error starting upload to %v", Queue_);

        const auto& rsp = rspOrError.Value();

        auto uploadTransactionId = FromProto<TTransactionId>(rsp->upload_transaction_id());

        TTransactionAttachOptions attachOptions = {};
        attachOptions.AutoAbort = true;
        attachOptions.Ping = true;
        attachOptions.PingAncestors = true;
        attachOptions.PingPeriod = Connection_->GetConfig()->UploadTransactionPingPeriod;
        taskPart.UploadTransaction = Client_->GetTransactionManager()->Attach(
            uploadTransactionId,
            attachOptions);

        YT_LOG_DEBUG(
            "Started upload transaction for queue export (Destination: %v, UploadTransactionId: %v, OutputTableSchemaId: %v)",
            taskPart.DestinationObject.GetPath(),
            taskPart.UploadTransaction->GetId(),
            QueueSchemaId_);
    }

    void TeleportChunkMeta(const TTaskPart& taskPart)
    {
        YT_VERIFY(taskPart.UploadTransaction);

        auto teleporter = New<TChunkTeleporter>(
            Client_->GetNativeConnection()->GetConfig(),
            Client_,
            Client_->GetNativeConnection()->GetInvoker(),
            taskPart.UploadTransaction->GetId(),
            Logger);

        for (const auto* chunkSpec : taskPart.ChunkSpecsToExport) {
            teleporter->RegisterChunk(
                FromProto<TChunkId>(chunkSpec->chunk_id()),
                taskPart.DestinationObject.ExternalCellTag);
        }
        WaitFor(teleporter->Run())
            .ThrowOnError();
    }

    TEnumIndexedArray<EChunkListContentType, TChunkListId> GetChunkListIds(const TTaskPart& taskPart)
    {
        YT_VERIFY(taskPart.UploadTransaction);

        auto proxy = CreateObjectServiceWriteProxy(Client_, taskPart.DestinationObject.ExternalCellTag);
        auto req = TChunkOwnerYPathProxy::GetUploadParams(taskPart.DestinationObject.GetObjectIdPath());
        SetTransactionId(req, taskPart.UploadTransaction->GetId());
        if (taskPart.ShouldExportHunkChunks()) {
            req->set_fetch_hunk_chunk_list_id(true);
        }

        auto rspOrError = WaitFor(proxy.Execute(req));
        THROW_ERROR_EXCEPTION_IF_FAILED(
            rspOrError, "Error requesting upload parameters for %v", taskPart.DestinationObject.GetPath());

        const auto& rsp = rspOrError.Value();
        TEnumIndexedArray<EChunkListContentType, TChunkListId> result;
        result[EChunkListContentType::Main] = FromProto<TChunkListId>(rsp->chunk_list_id());
        if (taskPart.ShouldExportHunkChunks()) {
            if (!rsp->has_hunk_chunk_list_id()) {
                THROW_ERROR_EXCEPTION("Hunk chunk list id was not received");
            }

            result[EChunkListContentType::Hunk] = FromProto<TChunkListId>(rsp->hunk_chunk_list_id());
        }

        YT_LOG_DEBUG("Fetched chunk list ids (FetchResult: %v)",
            result);

        return result;
    }

    void AttachChunks(TTaskPart& taskPart)
    {
        YT_VERIFY(taskPart.UploadTransaction);

        YT_LOG_DEBUG(
            "Started chunk upload (Destination: %v, UploadTransactionId: %v, ChunkCount: %v)",
            taskPart.DestinationObject.GetPath(),
            taskPart.UploadTransaction->GetId(),
            taskPart.ChunkSpecsToExport.size());

        TChunkServiceProxy proxy(Client_->GetMasterChannelOrThrow(
            EMasterChannelKind::Leader,
            taskPart.DestinationObject.ExternalCellTag));

        auto batchReq = proxy.ExecuteBatch();
        GenerateMutationId(batchReq);
        SetTransactionId(batchReq, taskPart.UploadTransaction->GetId());
        SetSuppressUpstreamSync(&batchReq->Header(), true);

        auto chunkListIds = GetChunkListIds(taskPart);

        auto mainReq = batchReq->add_attach_chunk_trees_subrequests();
        ToProto(mainReq->mutable_parent_id(), chunkListIds[EChunkListContentType::Main]);
        for (const auto* chunkSpec : taskPart.ChunkSpecsToExport) {
            *mainReq->add_child_ids() = chunkSpec->chunk_id();
        }
        mainReq->set_request_statistics(true);

        if (taskPart.ShouldExportHunkChunks()) {
            auto hunkReq = batchReq->add_attach_chunk_trees_subrequests();

            ToProto(hunkReq->mutable_parent_id(), chunkListIds[EChunkListContentType::Hunk]);
            for (auto hunkChunkId : *taskPart.HunkChunkIdsToExport) {
                ToProto(hunkReq->add_child_ids(), hunkChunkId);
            }
            hunkReq->set_request_statistics(true);
        }

        auto batchRspOrError = WaitFor(batchReq->Invoke());
        THROW_ERROR_EXCEPTION_IF_FAILED(
            GetCumulativeError(batchRspOrError),
            "Error attaching chunks to %v",
            taskPart.DestinationObject.GetPath());

        const auto& batchRsp = batchRspOrError.Value();

        const auto& mainRsp = batchRsp->attach_chunk_trees_subresponses(0);
        taskPart.DataStatistics = mainRsp.statistics();
        if (taskPart.ShouldExportHunkChunks()) {
            YT_VERIFY(batchRsp->attach_chunk_trees_subresponses_size() == 2);
            const auto& hunkRsp = batchRsp->attach_chunk_trees_subresponses(1);
            taskPart.DataStatistics += hunkRsp.statistics();
        }

        YT_LOG_DEBUG(
            "Finished chunk upload (Destination: %v, UploadTransactionId: %v, ChunkCount: %v)",
            taskPart.DestinationObject.GetPath(),
            taskPart.UploadTransaction->GetId(),
            taskPart.ChunkSpecsToExport.size());
    }

    void EndUpload(const TTaskPart& taskPart)
    {
        YT_VERIFY(taskPart.UploadTransaction);

        auto proxy = CreateObjectServiceWriteProxy(Client_, CellTagFromId(taskPart.DestinationObject.ObjectId));

        auto req = TChunkOwnerYPathProxy::EndUpload(taskPart.DestinationObject.GetObjectIdPath());
        *req->mutable_statistics() = taskPart.DataStatistics;

        std::vector<TSecurityTag> inferredSecurityTags;
        inferredSecurityTags.insert(
            inferredSecurityTags.end(),
            QueueObject_.SecurityTags.begin(),
            QueueObject_.SecurityTags.end());
        SortUnique(inferredSecurityTags);

        auto securityTags = taskPart.DestinationObject.Path.GetSecurityTags().value_or(inferredSecurityTags);

        ToProto(req->mutable_security_tags()->mutable_items(), securityTags);
        SetTransactionId(req, taskPart.UploadTransaction->GetId());
        GenerateMutationId(req);

        auto rspOrError = WaitFor(proxy.Execute(req));
        THROW_ERROR_EXCEPTION_IF_FAILED(
            rspOrError, "Error ending upload to %v", taskPart.DestinationObject.GetPath());

        taskPart.UploadTransaction->Detach();
    }

    TProgressDiff UpdateCypressExportProgress(
        const TQueueExportProgressPtr& currentExportProgress,
        const TQueueExportProgressPtr& newExportProgress)
    {
        YT_VERIFY(newExportProgress->QueueObjectId == QueueObject_.ObjectId);

        TSetNodeOptions options;
        options.TransactionId = Options_.TransactionId;
        WaitFor(Client_->SetNode(
            Format("%v/@%v", ExportConfig_->ExportDirectory, ExportProgressAttributeName_),
            ConvertToYsonString(newExportProgress),
            options))
            .ThrowOnError();


        TProgressDiff diff{currentExportProgress, newExportProgress};
        YT_LOG_DEBUG("Updated export progress (ExportedRows: %v, ExportedChunks: %v)", diff.RowCount, diff.ChunkCount);
        return diff;
    }

    bool CanUseSchemaId(const TTaskPart& taskPart) const
    {
        return CellTagFromId(QueueObject_.ObjectId) == CellTagFromId(taskPart.DestinationObject.ObjectId);
    }
};

using TQueueExportTaskPtr = TIntrusivePtr<TQueueExportTask>;
DEFINE_REFCOUNTED_TYPE(TQueueExportTask)

////////////////////////////////////////////////////////////////////////////////

TQueueExportProfilingCounters::TQueueExportProfilingCounters(
    const TProfiler& queueProfiler,
    const TProfiler& queuePassProfiler)
    : ExportedRows(queueProfiler.Counter("/exported_rows"))
    , ExportedChunks(queueProfiler.Counter("/exported_chunks"))
    , ExportedTables(queueProfiler.Counter("/exported_tables"))
    , SkippedTables(queueProfiler.Counter("/skipped_tables"))
    , ExportTaskErrors(queueProfiler.Counter("/export_task_errors"))
    , TimeLag(queueProfiler.TimeGauge("/time_lag"))
    , TableLag(queueProfiler.Gauge("/table_lag"))
    , RowCountMismatches(queuePassProfiler.Counter("/row_count_mismatches"))
{ }

////////////////////////////////////////////////////////////////////////////////

class TQueueExporter
    : public virtual IQueueExporter
{
public:
    TQueueExporter(
        TString exportName,
        TTablePath queue,
        TQueueStaticExportConfigPtr exportConfig,
        TQueueExporterDynamicConfig dynamicConfig,
        IInvokerPtr invoker,
        IQueueExportManagerPtr queueExportManager,
        IAlertCollectorPtr alertCollector,
        const TProfiler& queueProfiler,
        const TProfiler& queuePassProfiler,
        const TLogger& logger)
        : ExportConfig_(std::move(exportConfig))
        , DynamicConfig_(std::move(dynamicConfig))
        , RetryBackoff_(DynamicConfig_.RetryBackoff)
        , ExportName_(std::move(exportName))
        , Queue_(std::move(queue))
        , Invoker_(std::move(invoker))
        , QueueExportManager_(std::move(queueExportManager))
        , AlertCollector_(std::move(alertCollector))
        , ProfilingCounters_(New<TQueueExportProfilingCounters>(queueProfiler, queuePassProfiler))
        , PassProfiler_(queuePassProfiler)
        , Executor_(New<TPeriodicExecutor>(
            Invoker_,
            BIND_NO_PROPAGATE(
                &TQueueExporter::Pass,
                MakeWeak(this)),
            DynamicConfig_.GetPeriodicExecutorOptions()))
        , Logger(QueueExporterLogger().WithTag("%v, ExportName: %v",
            logger.GetTag(),
            ExportName_))
    { }

    void Initialize() const
    {
        Executor_->Start();

        YT_LOG_INFO("Queue exporter started");
    }

    TQueueExportProgressPtr GetExportProgress() const override
    {
        auto guard = Guard(Lock_);
        return ExportProgress_
            ? ExportProgress_
            : New<TQueueExportProgress>();
    }

    void OnExportConfigChanged(const TQueueStaticExportConfigPtr& newExportConfig) override
    {
        auto guard = Guard(Lock_);

        if (ExportConfig_->ExportDirectory != newExportConfig->ExportDirectory) {
            ExportProgress_.Reset();

            // NB(apachee): Restart retries from the start, since new export directory
            // might be properly configured (or become so soon).
            RetryBackoff_.Restart();

            LastSuccessfulExportUnixTs_.store(0);
        }

        ExportConfig_ = newExportConfig;
    }

    void OnDynamicConfigChanged(const TQueueExporterDynamicConfig& newDynamicConfig) override
    {
        auto guard = Guard(Lock_);

        if (DynamicConfig_.GetPeriodicExecutorOptions() != newDynamicConfig.GetPeriodicExecutorOptions()) {
            Executor_->SetOptions(DynamicConfig_.GetPeriodicExecutorOptions());
        }
        if (RetryBackoff_.GetOptions() != newDynamicConfig.RetryBackoff) {
            RetryBackoff_.UpdateOptions(newDynamicConfig.RetryBackoff);
            RetryBackoff_.Restart();
        }

        DynamicConfig_ = newDynamicConfig;
    }

    void Stop() override
    {
        AlertCollector_->Stop();
        YT_UNUSED_FUTURE(Executor_->Stop());
    }

    void BuildOrchidYson(NYTree::TFluentAny fluent) const override
    {
        auto guard = Guard(Lock_);

        fluent
            .BeginAttributes()
                .Item("queue_exporter_implementation_type").Value(GetImplementationType())
            .EndAttributes()
            .BeginMap()
                .Item("export_config").Value(ExportConfig_)
                .Item("progress").Value(ExportProgress_)
                .Item("last_successful_export_unix_ts").Value(LastSuccessfulExportUnixTs_.load())
                .Item("export_task_invocation_index").Value(ExportTaskInvocationIndex_)
                .Item("export_task_invocation_instant").Value(ExportTaskInvocationInstant_)
                .Item("retry_index").Value(RetryBackoff_.GetInvocationIndex())
                .Item("retry_backoff_duration").Value(RetryBackoff_.GetBackoff())
            .EndMap();
    }

    EQueueExporterImplementation GetImplementationType() const override
    {
        return EQueueExporterImplementation::New;
    }

private:
    TSpinLock Lock_;
    TQueueStaticExportConfigPtr ExportConfig_;
    TQueueExporterDynamicConfig DynamicConfig_;
    //! Last fetched export progress. Null means that it hasn't been fetched yet.
    TQueueExportProgressPtr ExportProgress_;
    //! Number of times export task was invoked regardless of its result.
    i64 ExportTaskInvocationIndex_ = 0;
    //! Instant of last export task invocation.
    TInstant ExportTaskInvocationInstant_;
    //! Export unix timestamp corresponding to the last successful export.
    TBackoffStrategy RetryBackoff_;

    std::atomic<ui64> LastSuccessfulExportUnixTs_ = 0;

    const TString ExportName_;
    const TTablePath Queue_;
    const IInvokerPtr Invoker_;
    const IQueueExportManagerPtr QueueExportManager_;
    const IAlertCollectorPtr AlertCollector_;
    const TQueueExportProfilingCountersPtr ProfilingCounters_;
    const TPassProfiler PassProfiler_;
    const TPeriodicExecutorPtr Executor_;

    const TLogger Logger;

    i64 PassIndex_ = -1;

    //! Pass that is executed regularly to check whether an export can be started.
    //!
    //! Default period is a second, so by default between consecutive export tasks there is at least 1 second delay.
    //! Furthermore, all exports within one instance share the same throttler to limit number of exports started per second.
    //!
    //! In case export task failed with any error, we use backoff to artifically increase pass period.
    //! Period is increased exponentially until it reaches 5 minutes (by default), and is reset
    //! in case of a successful export task.
    void Pass()
    {
        auto traceContextGuard = TTraceContextGuard(TTraceContext::NewRoot("QueueExporterPass"));

        auto startTime = TInstant::Now();

        auto exportConfig = GetExportConfig();
        auto exportUnixTs = GetExportUnixTsRange(startTime, exportConfig).first;

        if (exportUnixTs <= LastSuccessfulExportUnixTs_.load()) {
            // Too early to run new export task.
            return;
        }
        ++PassIndex_;
        PassProfiler_.OnStart(PassIndex_, startTime);

        auto finalizePass = Finally([&] {
            PassProfiler_.OnFinish(TInstant::Now() - startTime);
        });

        TError passError;

        try {
            GuardedExport(exportConfig, exportUnixTs);
        } catch (const std::exception& ex) {
            AlertCollector_->StageAlert(CreateAlert(
                NAlerts::EErrorCode::QueueAgentQueueControllerStaticExportFailed,
                "Failed to perform static export for queue",
                /*tags*/ {{"export_name", ExportName_}},
                ex));
            passError = ex;
        }

        AlertCollector_->PublishAlerts();

        ProfileExport(exportConfig, !passError.IsOK());

        TDuration backoffDuration;
        int retryIndex = 0;
        {
            auto guard = Guard(Lock_);
            if (passError.IsOK()) {
                RetryBackoff_.Restart();
                return;
            }
            RetryBackoff_.Next();

            backoffDuration = RetryBackoff_.GetBackoff();
            retryIndex = RetryBackoff_.GetInvocationIndex();
        }

        YT_LOG_INFO("Doing retry backoff (BackoffDuration: %v, RetryIndex: %v)",
            backoffDuration,
            retryIndex);

        // TODO(apachee): Think of a way to ignore misconfigured exports completely
        // instead of artificially increasing pass period using retry backoff.
        TDelayedExecutor::WaitForDuration(backoffDuration);
    }

    void GuardedExport(const TQueueStaticExportConfigPtr& exportConfig, ui64 exportUnixTs)
    {
        // NB(apachee): It is essential that we throttle before doing any requests to the master,
        // otherwise all exports would start sending requests to master without any throttling from our side.
        // TODO(apachee): Develop more sophisticated scheme for throttling exports.
        auto throttler = QueueExportManager_->GetExportThrottler();
        WaitFor(throttler->Throttle(1))
            .ThrowOnError();

        auto dynamicConfig = GetDynamicConfig();

        bool isInitialInvocation = false;
        {
            auto guard = Guard(Lock_);

            ++ExportTaskInvocationIndex_;
            ExportTaskInvocationInstant_ = TInstant::Now();

            isInitialInvocation = !static_cast<bool>(ExportProgress_);
        }

        TQueueExportTaskPtr exportTask = New<TQueueExportTask>(
            QueueExportManager_->GetQueueExportClientDirectory()->GetClientOrThrow(Queue_.GetCluster().value()),
            Invoker_,
            Queue_.GetPath(),
            exportConfig,
            std::move(dynamicConfig),
            isInitialInvocation,
            ProfilingCounters_,
            Logger);

        auto exportTaskError = WaitFor(exportTask->Run());

        auto newExportProgress = exportTask->GetExportProgress();
        bool newExportProgressNonNull = static_cast<bool>(newExportProgress);

        {
            auto guard = Guard(Lock_);
            if (exportConfig->ExportDirectory == ExportConfig_->ExportDirectory && newExportProgress) {
                ExportProgress_ = std::move(newExportProgress);
                // NB(apachee): Since we calculate export unix ts in export task separately, the one in
                // export task might be greater, and that is why we need to update the value here.
                // Even in case of 1 min / 5 min exports this matters, since throttling happens after the first export unix ts
                // calculation and before the second one.
                // NB(apachee): We store this value even in case of errors, since it might have been our first invocation.
                LastSuccessfulExportUnixTs_.store(std::max(exportUnixTs, ExportProgress_->LastExportUnixTs));
            }
            if (!exportTaskError.IsOK() || !exportTask->GetExportError().IsOK()) {
                THROW_ERROR_EXCEPTION("Export task has errors")
                    << TErrorAttribute("task_error", exportTaskError)
                    << TErrorAttribute("export_error", exportTask->GetExportError());
            }
            if (!newExportProgressNonNull) {
                THROW_ERROR_EXCEPTION("Export task result is missing new export progress without any errors");
            }
        }
        YT_VERIFY(exportTaskError.IsOK() && exportTask->GetExportError().IsOK());
    }

    void ProfileExport(const TQueueStaticExportConfigPtr& exportConfig, bool hasError)
    {
        auto now = TInstant::Now();
        auto exportUnixTsUpperBound = GetExportUnixTsUpperBound(now, exportConfig);

        ui64 timeLagSeconds = 0;
        auto exportProgress = GetExportProgress();
        YT_VERIFY(exportProgress);
        // TODO(apachee): Consider more elaborate ways to handle if this condition is not true
        if (exportProgress->LastExportUnixTs <= exportUnixTsUpperBound) {
            timeLagSeconds = exportUnixTsUpperBound - exportProgress->LastExportUnixTs;
        }

        // NB(apachee): Table lag is rounded up, since export period could've changed after the last successful export task.
        // In general case, for CRON schedules the table lag is an approximation.
        auto exportPeriodSeconds = GetLastExportPeriod(exportUnixTsUpperBound, exportConfig);
        ui64 tableLag = (timeLagSeconds + exportPeriodSeconds - 1) / exportPeriodSeconds;

        if (hasError) {
            ProfilingCounters_->ExportTaskErrors.Increment();
        }
        ProfilingCounters_->TimeLag.Update(TDuration::Seconds(timeLagSeconds));
        ProfilingCounters_->TableLag.Update(tableLag);
    }

    TQueueStaticExportConfigPtr GetExportConfig() const
    {
        auto guard = Guard(Lock_);
        return ExportConfig_;
    }

    TQueueExporterDynamicConfig GetDynamicConfig() const
    {
        auto guard = Guard(Lock_);
        return DynamicConfig_;
    }
};

DEFINE_REFCOUNTED_TYPE(TQueueExporter)

////////////////////////////////////////////////////////////////////////////////

IQueueExporterPtr CreateQueueExporter(
    TString exportName,
    TTablePath queue,
    TQueueStaticExportConfigPtr exportConfig,
    TQueueExporterDynamicConfig dynamicConfig,
    IInvokerPtr invoker,
    IQueueExportManagerPtr queueExportManager,
    IAlertCollectorPtr alertCollector,
    IQueueExporterProfileManagerPtr profileManager,
    const TLogger& logger)
{
    auto exporter =  New<TQueueExporter>(
        std::move(exportName),
        std::move(queue),
        std::move(exportConfig),
        std::move(dynamicConfig),
        std::move(invoker),
        std::move(queueExportManager),
        std::move(alertCollector),
        profileManager->GetProfiler(EProfilerScope::Object),
        profileManager->GetProfiler(EProfilerScope::ObjectPass),
        logger);
    exporter->Initialize();

    return exporter;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueAgent
