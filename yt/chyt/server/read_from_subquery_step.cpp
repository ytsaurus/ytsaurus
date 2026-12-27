#include "read_from_subquery_step.h"

#include "config.h"
#include "granule_min_max_filter.h"
#include "prewhere_secondary_query_source.h"
#include "query_context.h"
#include "read_plan.h"
#include "secondary_query_source.h"
#include "subquery_spec.h"

#include <yt/yt/client/table_client/config.h>
#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>

#include <yt/yt/ytlib/table_client/virtual_value_directory.h>

#include <Analyzer/QueryNode.h>

#include <Core/Settings.h>

#include <Interpreters/ExpressionActions.h>

#include <Processors/Sources/NullSource.h>

#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsBool optimize_move_to_prewhere;
extern const SettingsBool parallelize_output_from_storages;
extern const SettingsBool distributed_aggregation_memory_efficient;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NChunkClient;
using namespace NTableClient;
using namespace NTabletClient;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

DB::ContextPtr GetPlanningContext(
    const DB::ContextPtr& readContext,
    const DB::SelectQueryInfo& queryInfo,
    bool canUseAutomaticPrewhere)
{
    if (!canUseAutomaticPrewhere ||
        queryInfo.prewhere_info ||
        !readContext->getSettingsRef()[DB::Setting::optimize_move_to_prewhere])
    {
        return readContext;
    }

    const auto* query = queryInfo.query_tree ? queryInfo.query_tree->as<DB::QueryNode>() : nullptr;
    if (query && query->hasWhere()) {
        return readContext;
    }

    // The optimizer reads this context before the step creates its pipe.
    auto planningContext = DB::Context::createCopy(readContext);
    auto settings = planningContext->getSettingsCopy();
    settings[DB::Setting::optimize_move_to_prewhere] = false;
    planningContext->setSettings(settings);

    return planningContext;
}

DB::Block GetEmptyReadHeader(DB::Block header, const DB::PrewhereInfoPtr& prewhereInfo)
{
    if (!prewhereInfo) {
        return header;
    }

    if (prewhereInfo->row_level_filter) {
        header = DB::FilterTransform::transformHeader(
            header,
            &*prewhereInfo->row_level_filter,
            prewhereInfo->row_level_column_name,
            /*remove_filter_column*/ true);
    }

    return DB::FilterTransform::transformHeader(
        header,
        &prewhereInfo->prewhere_actions,
        prewhereInfo->prewhere_column_name,
        prewhereInfo->remove_prewhere_column);
}

DB::Pipe CreateEmptyReadPipe(DB::Block header, const DB::PrewhereInfoPtr& prewhereInfo)
{
    auto pipe = DB::Pipe(std::make_shared<DB::NullSource>(std::move(header)));
    if (!prewhereInfo) {
        return pipe;
    }

    if (prewhereInfo->row_level_filter) {
        auto actions = std::make_shared<DB::ExpressionActions>(prewhereInfo->row_level_filter->clone());
        pipe.addSimpleTransform([&] (const DB::Block& inputHeader) {
            return std::make_shared<DB::FilterTransform>(
                inputHeader,
                actions,
                prewhereInfo->row_level_column_name,
                /*remove_filter_column*/ true);
        });
    }

    auto actions = std::make_shared<DB::ExpressionActions>(prewhereInfo->prewhere_actions.clone());
    pipe.addSimpleTransform([&] (const DB::Block& inputHeader) {
        return std::make_shared<DB::FilterTransform>(
            inputHeader,
            actions,
            prewhereInfo->prewhere_column_name,
            prewhereInfo->remove_prewhere_column);
    });

    return pipe;
}

std::vector<TColumnSchema> GetColumnSchemas(
    const TSubquerySpec& subquerySpec,
    const DB::Names& columnNames)
{
    std::vector<TColumnSchema> schemas;
    schemas.reserve(columnNames.size());

    TTableSchemaPtr virtualValueSchema;
    if (!subquerySpec.DataSourceDirectory->DataSources().empty()) {
        auto virtualValueDirectory = subquerySpec.DataSourceDirectory->DataSources().front()->GetVirtualValueDirectory();

        for (const auto& dataSource : subquerySpec.DataSourceDirectory->DataSources()) {
            if (virtualValueDirectory) {
                YT_VERIFY(dataSource->GetVirtualValueDirectory());
                YT_VERIFY(*dataSource->GetVirtualValueDirectory()->Schema == *virtualValueDirectory->Schema);
            } else {
                YT_VERIFY(!dataSource->GetVirtualValueDirectory());
            }
        }

        if (virtualValueDirectory) {
            virtualValueSchema = virtualValueDirectory->Schema;
        }
    }

    for (const auto& columnName : columnNames) {
        if (const auto* column = subquerySpec.ReadSchema->FindColumn(columnName)) {
            schemas.push_back(*column);
        } else if (const auto* column = virtualValueSchema ? virtualValueSchema->FindColumn(columnName) : nullptr) {
            schemas.push_back(*column);
        } else {
            THROW_ERROR_EXCEPTION("No such column %Qv", columnName);
        }
    }

    return schemas;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TReadFromSubqueryStep::TReadFromSubqueryStep(
    TStorageContext* storageContext,
    std::shared_ptr<TSubquerySpec> subquerySpec,
    const DB::Names& columns,
    DB::Names realColumnNames,
    const DB::StorageSnapshotPtr& snapshot,
    const DB::SelectQueryInfo& queryInfo,
    DB::ContextPtr readContext,
    DB::QueryProcessingStage::Enum processedStage,
    size_t maxStreamCount,
    bool canUseAutomaticPrewhere)
    : DB::SourceStepWithFilter(
        snapshot->getSampleBlockForColumns(columns),
        columns,
        queryInfo,
        snapshot,
        GetPlanningContext(readContext, queryInfo, canUseAutomaticPrewhere))
    , StorageContext_(storageContext)
    , SubquerySpec_(std::move(subquerySpec))
    , RealColumnNames_(std::move(realColumnNames))
    , ReadContext_(std::move(readContext))
    , ProcessedStage_(processedStage)
    , MaxStreamCount_(maxStreamCount)
    , AllowAutomaticPrewhere_(canUseAutomaticPrewhere &&
        !queryInfo.prewhere_info &&
        context->getSettingsRef()[DB::Setting::optimize_move_to_prewhere])
{
    bool hasInput = SubquerySpec_->InputStreamCount > 0 ||
        (SubquerySpec_->SubqueryOptions.UseMinMaxOptimization && SubquerySpec_->TableStatistics);
    if (!hasInput) {
        setStepDescription("Read from NullSource");
    }

    // Let ClickHouse move predicates before building the read plan for eligible queries.
    if (!AllowAutomaticPrewhere_) {
        ReadPlan_ = BuildReadPlan();

        if (hasInput) {
            output_header = DeriveHeaderBlockFromReadPlan(ReadPlan_, StorageContext_->Settings->Conversion);
        } else {
            output_header = GetEmptyReadHeader(getOutputHeader(), prewhere_info);
        }
    }
}

std::string TReadFromSubqueryStep::getName() const
{
    return "ReadFromYTExecutor";
}

const DB::SortDescription& TReadFromSubqueryStep::getSortDescription() const
{
    return SubquerySpec_->SubqueryOptions.SortDescription;
}

void TReadFromSubqueryStep::applyFilters(DB::ActionDAGNodes addedFilterNodes)
{
    if (AllowAutomaticPrewhere_) {
        DB::SourceStepWithFilter::applyFilters(std::move(addedFilterNodes));
    }
}

void TReadFromSubqueryStep::initializePipeline(
    DB::QueryPipelineBuilder& pipeline,
    const DB::BuildQueryPipelineSettings& /*settings*/)
{
    auto pipe = CreatePipe();
    if (pipe.empty()) {
        pipe = CreateEmptyReadPipe(
            getStorageSnapshot()->getSampleBlockForColumns(required_source_columns),
            prewhere_info);
    } else if (getSortDescription().empty()) {
        ParallelizePipeIfNeeded(&pipe);
    }

    const auto& pipeHeader = pipe.getHeader();
    const auto& outputHeader = getOutputHeader();
    if (!DB::blocksHaveEqualStructure(pipeHeader, outputHeader)) {
        auto convertingActions = std::make_shared<DB::ExpressionActions>(DB::ActionsDAG::makeConvertingActions(
            pipeHeader.getColumnsWithTypeAndName(),
            outputHeader.getColumnsWithTypeAndName(),
            DB::ActionsDAG::MatchColumnsMode::Name));
        pipe.addSimpleTransform([&] (const DB::Block& header) {
            return std::make_shared<DB::ExpressionTransform>(header, convertingActions);
        });
    }

    for (const auto& processor : pipe.getProcessors()) {
        processor->setStorageLimits(query_info.storage_limits);
        processors.push_back(processor);
    }

    pipeline.init(std::move(pipe));
}

TReadPlanWithFilterPtr TReadFromSubqueryStep::BuildReadPlan() const
{
    auto columnSchemas = GetColumnSchemas(*SubquerySpec_, required_source_columns);
    if (prewhere_info) {
        return BuildReadPlanWithPrewhere(
            std::move(columnSchemas),
            prewhere_info,
            ReadContext_->getSettingsRef());
    }

    return BuildSimpleReadPlan(std::move(columnSchemas));
}

DB::Pipe TReadFromSubqueryStep::CreatePipe()
{
    auto* storageContext = StorageContext_;
    auto& subquerySpec = *SubquerySpec_;

    auto* queryContext = storageContext->QueryContext;
    NTracing::TChildTraceContextGuard traceContextGuard(
        queryContext->TraceContext,
        "ClickHouseYt.PreparePipes");

    using namespace NStatisticPath;
    auto timerGuard = queryContext->CreateStatisticsTimerGuard("/storage_subquery/read"_SP);

    queryContext->MoveToPhase(EQueryPhase::Execution);

    auto Logger = storageContext->Logger
        .WithTag("SubqueryIndex", subquerySpec.SubqueryIndex)
        .WithTag("SubqueryTableIndex", subquerySpec.TableIndex);

    auto allocationSize = storageContext->Settings->Testing->SubqueryAllocationSize;
    if (allocationSize > 0) {
        // Make an intentional memory leak.
        auto* leakedMemory = new char[allocationSize];
        for (i64 index = 0; index < allocationSize; ++index) {
            leakedMemory[index] = index < 2 ? 1 : leakedMemory[index - 2] + leakedMemory[index - 1];
        }
        YT_TLOG_DEBUG("Testing Fibonacci number calculated")
            .With("Index", allocationSize - 1)
            .With("Value", leakedMemory[allocationSize - 1]);
    }

    const auto& traceContext = GetQueryContext(ReadContext_)->TraceContext;

    auto perThreadDataSliceDescriptors = subquerySpec.InputSpecs;

    i64 totalRowCount = 0;
    i64 totalDataWeight = 0;
    i64 totalDataSliceCount = 0;
    for (const auto& threadDataSliceDescriptors : perThreadDataSliceDescriptors) {
        for (const auto& dataSliceDescriptor : threadDataSliceDescriptors) {
            totalRowCount += dataSliceDescriptor.ChunkSpecs[0].row_count_override();
            totalDataWeight += dataSliceDescriptor.ChunkSpecs[0].data_weight_override();
            ++totalDataSliceCount;
        }
    }
    YT_TLOG_DEBUG("Deserialized subquery spec")
        .With("RowCount", totalRowCount)
        .With("DataWeight", totalDataWeight)
        .With("DataSliceCount", totalDataSliceCount);

    auto tableIndexSuffix = Format(".%v", subquerySpec.TableIndex);
    traceContext->AddTag("chyt.row_count" + tableIndexSuffix, totalRowCount);
    traceContext->AddTag("chyt.data_weight" + tableIndexSuffix, totalDataWeight);
    traceContext->AddTag("chyt.data_slice_count" + tableIndexSuffix, totalDataSliceCount);
    if (subquerySpec.TableIndex == 0) {
        traceContext->AddTag("chyt.subquery_index", subquerySpec.SubqueryIndex);
    }

    YT_TLOG_DEBUG("Creating table readers")
        .With("MaxStreamCount", MaxStreamCount_)
        .With("StripeCount", subquerySpec.InputSpecs.size())
        .With("Columns", required_source_columns);

    DB::Pipes pipes;

    IGranuleFilterPtr granuleMinMaxFilter;
    if (storageContext->Settings->Execution->EnableMinMaxFiltering) {
        granuleMinMaxFilter = CreateGranuleMinMaxFilter(
            query_info,
            storageContext->Settings->Conversion,
            subquerySpec.ReadSchema,
            ReadContext_,
            RealColumnNames_);
    }

    auto statisticsCallback = BIND([weakQueryContext = MakeWeak(queryContext)] (const TStatistics& statistics) {
        if (auto queryContext = weakQueryContext.Lock()) {
            queryContext->MergeStatistics(statistics);
        }
    });

    auto readPlan = ReadPlan_ ? ReadPlan_ : BuildReadPlan();
    subquerySpec.SubqueryOptions.UseDistinctReadOptimization &= SuitableForDistinctReadOptimization(readPlan, subquerySpec.QuerySettings->Conversion);
    queryContext->SetRuntimeVariable("use_distinct_read_optimization", subquerySpec.SubqueryOptions.UseDistinctReadOptimization);

    if (subquerySpec.InputSpecsTruncated) {
        // As part of the native clickhouse protocol, tcp handler hooks a callback to the context,
        // which sends a Protocol::Server::ReadTaskRequest packet to the coordinator
        queryContext->SetReadTaskCallback(ReadContext_->getReadTaskCallback());
        queryContext->RegisterOperandReadTasks(subquerySpec.TableIndex, std::move(perThreadDataSliceDescriptors));
        perThreadDataSliceDescriptors.clear();
    }

    if (subquerySpec.SubqueryOptions.UseMinMaxOptimization && subquerySpec.TableStatistics.has_value()) {
        YT_VERIFY(readPlan->Steps.size() == 1);
        TUnversionedRowsBuilder rowsBuilder;
        auto addValues = [&] (const std::vector<TUnversionedOwningValue>& values) {
            TUnversionedRowBuilder rowBuilder;
            for (const auto& [nameTableIndex, column] : Enumerate(readPlan->Steps[0].Columns)) {
                TUnversionedValue value = values[nameTableIndex];
                value.Id = nameTableIndex;
                rowBuilder.AddValue(value);
            }
            rowsBuilder.AddRow(rowBuilder.GetRow());
        };
        addValues(subquerySpec.TableStatistics->ColumnMinValues);
        addValues(subquerySpec.TableStatistics->ColumnMaxValues);
        auto sourcePtr = CreateSingleBatchSource(
            storageContext,
            traceContext,
            readPlan,
            statisticsCallback,
            CreateBatchFromUnversionedRows(rowsBuilder.Build()),
            "Min/max table statistics");
        pipes.emplace_back(sourcePtr);
    }

    // Block sampling is seeded only when the coordinator already knows about PREWHERE.
    const bool prefilterDataSlices = storageContext->Settings->Prewhere->PrefilterDataSlices &&
        !subquerySpec.InputSpecsTruncated &&
        (!AllowAutomaticPrewhere_ || !subquerySpec.TableReaderConfig->SamplingRate) &&
        readPlan->SuitableForTwoStagePrewhere();

    static const TSecondaryQueryReadDescriptors emptyThreadDataSliceDescriptors;
    for (int threadIndex = 0; threadIndex < subquerySpec.InputStreamCount; ++threadIndex) {
        const auto& threadDataSliceDescriptors = (threadIndex < std::ssize(perThreadDataSliceDescriptors))
            ? perThreadDataSliceDescriptors[threadIndex]
            : emptyThreadDataSliceDescriptors;

        DB::SourcePtr sourcePtr;
        if (prefilterDataSlices) {
            sourcePtr = CreatePrewhereSecondaryQuerySource(
                storageContext,
                subquerySpec,
                readPlan,
                traceContext,
                threadDataSliceDescriptors,
                granuleMinMaxFilter,
                statisticsCallback);
        } else {
            sourcePtr = CreateSecondaryQuerySource(
                storageContext,
                subquerySpec,
                readPlan,
                traceContext,
                threadDataSliceDescriptors,
                granuleMinMaxFilter,
                statisticsCallback);
        }
        pipes.emplace_back(sourcePtr);

        for (const auto& dataSliceDescriptor : threadDataSliceDescriptors) {
            if (subquerySpec.DataSourceDirectory->DataSources().front()->GetType() == EDataSourceType::UnversionedTable) {
                for (const auto& chunkSpec : dataSliceDescriptor.ChunkSpecs) {
                    if (FromProto<TTabletId>(chunkSpec.tablet_id()) != NullTabletId) {
                        // In case of ordered dynamic tables, dynamic stores do not have misc ext.
                        // NB: This seems to be the easiest way to check without dragging additional info into TDataSource/TSubquerySpec.
                        continue;
                    }
                    // It is crucial for better memory estimation.
                    YT_VERIFY(FindProtoExtension<NChunkClient::NProto::TMiscExt>(
                        chunkSpec.chunk_meta().extensions()));
                }
            }
        }

        YT_TLOG_DEBUG("Thread table reader stream created")
            .With("ThreadIndex", threadIndex)
            .With("EnablePullInputSpecsMode", subquerySpec.InputSpecsTruncated);

        TStringBuilder debugString;
        for (const auto& dataSliceDescriptor : threadDataSliceDescriptors) {
            debugString.AppendString(ToString(dataSliceDescriptor));
            debugString.AppendString("\n");
        }

        YT_TLOG_DEBUG("Thread debug string")
            .With("ThreadIndex", threadIndex)
            .With("DebugString", debugString.Flush());
    }

    if (storageContext->Settings->Testing->ThrowExceptionInSubquery) {
        THROW_ERROR_EXCEPTION("Testing exception in subquery")
            .With("storage_index", storageContext->Index);
    }

    return DB::Pipe::unitePipes(std::move(pipes));
}

// Core vanilla CH logic from IStorage::read(queryPlan, ...).
void TReadFromSubqueryStep::ParallelizePipeIfNeeded(DB::Pipe* pipe) const
{
    const size_t outputPorts = pipe->numOutputPorts();
    const bool parallelizeOutput = ReadContext_->getSettingsRef()[DB::Setting::parallelize_output_from_storages];

    // For distributed_aggregation_memory_efficient with Two-Level-Hash aggregation, the `GroupingAggregatedTransform`
    // need to receive buckets from Remote in order of bucket number, while resize here will break the buckets order
    // return from `RemoteSource`. See https://github.com/ClickHouse/ClickHouse/issues/76934.
    const bool shouldNotResize = ReadContext_->getSettingsRef()[DB::Setting::distributed_aggregation_memory_efficient] &&
        ProcessedStage_ == DB::QueryProcessingStage::Enum::WithMergeableState;

    if (!shouldNotResize && parallelizeOutput && outputPorts > 0 && outputPorts < MaxStreamCount_) {
        pipe->resize(MaxStreamCount_);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
