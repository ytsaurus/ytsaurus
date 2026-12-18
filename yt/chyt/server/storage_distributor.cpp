#include "storage_distributor.h"

#include "config.h"
#include "conversion.h"
#include "format.h"
#include "helpers.h"
#include "host.h"
#include "index.h"
#include "query_analyzer.h"
#include "query_context.h"
#include "query_registry.h"
#include "read_from_yt_step.h"
#include "remote_source.h"
#include "schema_inference.h"
#include "secondary_query_header.h"
#include "sink_to_storage.h"
#include "storage_base.h"
#include "subquery.h"
#include "table.h"

#include <yt/yt/library/re2/re2.h>
#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/transaction.h>

#include <yt/yt/ytlib/chunk_client/data_slice.h>

#include <yt/yt/ytlib/chunk_pools/chunk_stripe.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/ytlib/table_client/table_columnar_statistics_cache.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/client/ypath/rich.h>

#include <Analyzer/Passes/QueryAnalysisPass.h>

#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>

#include <Functions/FunctionFactory.h>

#include <Planner/Planner.h>
#include <Planner/Utils.h>

#include <Processors/Transforms/ExpressionTransform.h>

#include <Core/QueryProcessingStage.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/ProcessList.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>

#include <Processors/Sinks/NullSink.h>

#include <Processors/Sources/RemoteSource.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>

#include <Processors/ConcatProcessor.h>

#include <Storages/MergeTree/MergeTreeData.h>

#include <Storages/StorageFactory.h>
#include <Storages/StorageMerge.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <library/cpp/iterator/functools.h>

#include <library/cpp/yt/misc/numeric_helpers.h>

#include <algorithm>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsUInt64 distributed_push_down_limit;
extern const SettingsUInt64 distributed_group_by_no_merge;
extern const SettingsUInt64 max_concurrent_queries_for_user;
extern const SettingsUInt64 max_insert_threads;
extern const SettingsUInt64 max_memory_usage_for_user;
extern const SettingsUInt64 max_result_bytes;
extern const SettingsUInt64 max_result_rows;
extern const SettingsUInt64 max_query_size;
extern const SettingsUInt64 max_network_bandwidth;
extern const SettingsUInt64 max_network_bytes;

extern const SettingsBool use_query_cache;
extern const SettingsBool optimize_move_to_prewhere;

extern const SettingsSeconds max_execution_time;
extern const SettingsMilliseconds queue_max_wait_ms;

extern const SettingsMaxThreads max_threads;

extern const SettingsDistributedProductMode distributed_product_mode;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NYPath;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;
using namespace NChunkPools;
using namespace NChunkClient;
using namespace NTracing;
using namespace NLogging;
using namespace NConcurrency;
using namespace NTransactionClient;
using namespace NApi;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

// TODO(dakovalkov): Restore local stream (local source?).
// DB::BlockInputStreamPtr CreateLocalStream(
//     const DB::ASTPtr& queryAst,
//     DB::ContextPtr context,
//     DB::QueryProcessingStage::Enum processingStage)
// {
//     DB::InterpreterSelectQuery interpreter(queryAst, context, DB::SelectQueryOptions(processingStage));
//     DB::BlockInputStreamPtr stream = interpreter.execute().in;

//     // Materialization is needed, since from remote servers the constants come materialized.
//     // If you do not do this, different types (Const and non-Const) columns will be produced in different threads,
//     // And this is not allowed, since all code is based on the assumption that in the block stream all types are the same.
//     return std::make_shared<DB::MaterializingBlockInputStream>(stream);
// }

void ValidateReadPermissions(
    const std::vector<std::string>& columnNames,
    const std::vector<TTablePtr>& tables,
    TQueryContext* queryContext,
    const TStorageContext* storageContext)
{
    std::vector<TRichYPath> tablePathsWithColumns;
    tablePathsWithColumns.reserve(tables.size());
    for (const auto& table : tables) {
        // TODO(dakovalkov): in theory, we should validate permissions only if attributes
        // were received through the cache.
        auto cluster = table->Path.GetCluster();
        auto tablePath = cluster
            ? TRichYPath(queryContext->GetNodeIdOrPath(table->GetPath(), *cluster))
            : TRichYPath(queryContext->GetNodeIdOrPath(table->GetPath()));
        tablePath.SetColumns(columnNames);
        tablePathsWithColumns.emplace_back(std::move(tablePath));
    }
    std::vector<THost::TRowLevelAcl> rowLevelAclPerTable(tables.size());
    THashMap<std::optional<std::string>, std::vector<int>> clusterToTableIndices;
    for (const auto& [index, table] : SEnumerate(tables)) {
        clusterToTableIndices[table->Path.GetCluster()].push_back(index);
    }
    for (const auto& [cluster, indices] : clusterToTableIndices) {
        std::vector<TRichYPath> paths;
        paths.reserve(indices.size());
        for (int index : indices) {
            paths.push_back(tablePathsWithColumns[index]);
        }

        if (!cluster) {
            auto results = queryContext->Host->ValidateTableReadPermissionsAndGetRowLevelAcl(paths, queryContext->User);
            for (const auto& [resultIndex, tableIndex] : SEnumerate(indices)) {
                rowLevelAclPerTable[tableIndex] = std::move(results[resultIndex]);
            }
            continue;
        }

        std::vector<NSecurityClient::TPermissionKey> keys;
        keys.reserve(paths.size());
        for (const auto& path : paths) {
            keys.push_back(NSecurityClient::TPermissionKey{
                .Path = path.GetPath(),
                .User = queryContext->User,
                .Permission = EPermission::Read,
                .Columns = path.GetColumns(),
                .CallerIsRlsAware = true,
            });
        }
        auto results = WaitFor(queryContext->Client(cluster)->GetNativeConnection()->GetPermissionCache()->GetMany(keys))
            .ValueOrThrow();
        std::vector<TError> errors;
        for (const auto& [resultIndex, tableIndex] : SEnumerate(indices)) {
            if (!results[resultIndex].IsOK()) {
                errors.push_back(TError(results[resultIndex])
                    .With("cluster", *cluster)
                    .With("path", tables[tableIndex]->Path));
            } else {
                rowLevelAclPerTable[tableIndex] = results[resultIndex].Value().RowLevelAcl;
            }
        }
        if (!errors.empty()) {
            THROW_ERROR_EXCEPTION("Error validating permissions for user %Qv on cluster %Qv", queryContext->User, *cluster)
                .With(std::move(errors));
        }
    }
    for (const auto& [index, table] : SEnumerate(tables)) {
        auto rowLevelAcl = std::move(rowLevelAclPerTable[index]);
        if (rowLevelAcl) {
            if (!storageContext->Settings->OmitInaccessibleRows) {
                THROW_ERROR_EXCEPTION("Table has row-level ACL but \"omit_inaccessible_rows\" is set to false")
                    .With("path", table->Path)
                    .With("user", queryContext->User);
            }
            if (table->Path.HasRowIndexInRanges()) {
                THROW_ERROR_EXCEPTION("Cannot use ranges with \"row_index\" to read a table with row-level ACL")
                    .With("path", table->Path);
            }

            table->RowLevelAcl = std::move(rowLevelAcl);
            // Force reset row count, so ClickHouse itself won't use this as a hint for count().
            // This will make it do a full scan, but that is exactly what we need in case of RLS.
            table->RowCount = std::nullopt;
        }
    }
}

TClusterNodes GetNodesToDistribute(TQueryContext* queryContext, size_t distributionSeed, bool isDistributedJoin)
{
    // Should we distribute query or process it on local node only?
    bool distribute = true;
    // How many nodes we should use to distribute query.
    // By default, we distribute to all available cluster nodes, but behavior can be overridden via settings.
    i64 nodesToChoose = queryContext->GetClusterNodesSnapshot().size();

    if (nodesToChoose == 0) {
        THROW_ERROR_EXCEPTION("There are no instances available through discovery");
    }

    auto settings = queryContext->SessionSettings->Execution;

    if (isDistributedJoin) {
        if (settings->JoinNodeLimit > 0) {
            nodesToChoose = std::min(nodesToChoose, settings->JoinNodeLimit);
        }
    } else {
        if (settings->SelectNodeLimit > 0) {
            nodesToChoose = std::min(nodesToChoose, settings->SelectNodeLimit);
        }
        switch (settings->SelectPolicy) {
            case ESelectPolicy::Local:
                distribute = false;
                break;
            case ESelectPolicy::DistributeInitial:
                distribute = (queryContext->QueryKind == EQueryKind::InitialQuery);
                break;
            case ESelectPolicy::Distribute:
                distribute = true;
                break;
        }
    }

    // Process on local node only, do not need to choose anything.
    if (!distribute) {
        return {queryContext->Host->GetLocalNode(),};
    }

    // Create clique with |LocalCliqueSize| local nodes for testing/debugging purposes.
    if (queryContext->SessionSettings->Testing->LocalCliqueSize > 0) {
        return TClusterNodes(queryContext->SessionSettings->Testing->LocalCliqueSize, queryContext->Host->GetLocalNode());
    }

    auto candidates = queryContext->GetClusterNodesSnapshot();

    auto candidateComporator = [distributionSeed] (const IClusterNodePtr& lhs, const IClusterNodePtr& rhs) {
        auto lhash = CombineHashes(distributionSeed, THash<int>()(lhs->GetCookie()));
        auto rhash = CombineHashes(distributionSeed, THash<int>()(rhs->GetCookie()));
        return lhash < rhash;
    };
    // NB: this is important to distribute query deterministically across the cluster.
    std::sort(candidates.begin(), candidates.end(), candidateComporator);

    YT_VERIFY(nodesToChoose > 0);
    YT_VERIFY(nodesToChoose <= std::ssize(candidates));

    candidates.resize(nodesToChoose);

    return candidates;
}

////////////////////////////////////////////////////////////////////////////////

void SetLowCardinalityFromStatistics(
    std::vector<bool>* lowCardinalityMask,
    ui64 lowCardinalityThreshold,
    const std::vector<NTableClient::TColumnarHyperLogLogDigest>& columnHyperLogLogDigests)
{
    YT_VERIFY(columnHyperLogLogDigests.size() == lowCardinalityMask->size());
    for (int i = 0; i < std::ssize(*lowCardinalityMask); ++i) {
        (*lowCardinalityMask)[i] = columnHyperLogLogDigests[i].EstimateCardinality() <= lowCardinalityThreshold;
    }
}

void SetStringOnlyLowCardinality(
    std::vector<bool>* lowCardinalityMask,
    const std::vector<TColumnSchema>& columns)
{
    for (int i = 0; i < std::ssize(*lowCardinalityMask); ++i) {
        auto type = DenullifyLogicalType(columns[i].LogicalType());
        if (type->GetMetatype() == ELogicalMetatype::Simple) {
            auto element = type->AsSimpleTypeRef().GetElement();
            (*lowCardinalityMask)[i] =
                element == ESimpleLogicalValueType::String ||
                    element == ESimpleLogicalValueType::Utf8 ||
                    element == ESimpleLogicalValueType::Json;
        }
    }
}

void SetLowCardinalityFromRegExp(
    std::vector<bool>* lowCardinalityMask,
    const std::vector<TColumnSchema>& columns,
    NRe2::TRe2Ptr columnNameRegExp)
{
    for (int i = 0; i < std::ssize(*lowCardinalityMask); ++i) {
        if (columnNameRegExp && NRe2::TRe2::FullMatch(columns[i].Name(), *columnNameRegExp)) {
            (*lowCardinalityMask)[i] = true;
        }
    }
}

TTableSchemaPtr BuildLowCardinalitySchema(TStorageContext* storageContext, TTableSchemaPtr schema, const std::vector<TTablePtr>& tables)
{
    auto settings = storageContext->Settings->Conversion;

    const auto& columns = schema->Columns();

    std::vector<bool> mask(columns.size(), settings->LowCardinality->Mode == ELowCardinalityMode::All);
    if (settings->LowCardinality->Mode == ELowCardinalityMode::FromStatistics) {
        std::vector<std::string> columnNames;
        columnNames.reserve(columns.size());
        for (const auto& column : columns) {
            columnNames.push_back(column.Name());
        }

        auto statistics = FetchStatistics(
            storageContext,
            {schema},
            {tables},
            columnNames,
            storageContext->QueryContext->ReadTransactionId);
        if (statistics.has_value() && statistics->HasLargeStatistics() && !statistics->LargeStatistics.ColumnHyperLogLogDigests.empty()) {
            SetLowCardinalityFromStatistics(
                &mask,
                settings->LowCardinality->Threshold,
                statistics->LargeStatistics.ColumnHyperLogLogDigests);
        }
    } else if (settings->LowCardinality->Mode == ELowCardinalityMode::StringOnly) {
        SetStringOnlyLowCardinality(&mask, columns);
    }

    if (settings->LowCardinality->RegExp) {
        SetLowCardinalityFromRegExp(&mask, columns, settings->LowCardinality->RegExp);
    }

    if (std::none_of(mask.begin(), mask.end(), [] (bool value) { return value; })) {
        return schema;
    }

    std::vector<TColumnSchema> modifiedColumns = columns;
    std::vector<std::string> lowCardinalityColumnNames;
    for (const auto& [columnIndex, isLowCardinality] : Enumerate(mask)) {
        if (isLowCardinality) {
            auto lcLogicalType = TaggedLogicalType(LowCardinalityTag, modifiedColumns[columnIndex].LogicalType());
            modifiedColumns[columnIndex].SetLogicalType(std::move(lcLogicalType));
            lowCardinalityColumnNames.push_back(modifiedColumns[columnIndex].Name());
        }
    }

    storageContext->QueryContext->SetRuntimeVariable(
        "low_cardinality_columns",
        std::move(lowCardinalityColumnNames));

    return New<TTableSchema>(
        std::move(modifiedColumns),
        schema->IsStrict(),
        schema->IsUniqueKeys(),
        schema->GetSchemaModification(),
        schema->DeletedColumns());
}

//! Wraps columns containing tz types into a `TzAsTupleTag` tagged type, so they are represented in CH as tuples.
//! NB: The tagged schema is also sent to secondary queries as a read schema, so they use the same representation.
TTableSchemaPtr BuildTzAsTupleSchema(TTableSchemaPtr schema)
{
    std::vector<TColumnSchema> modifiedColumns = schema->Columns();
    bool modified = false;
    for (auto& column : modifiedColumns) {
        if (HasTzType(column.LogicalType())) {
            column.SetLogicalType(TaggedLogicalType(TzAsTupleTag, column.LogicalType()));
            modified = true;
        }
    }

    if (!modified) {
        return schema;
    }

    return New<TTableSchema>(
        std::move(modifiedColumns),
        schema->IsStrict(),
        schema->IsUniqueKeys(),
        schema->GetSchemaModification(),
        schema->DeletedColumns());
}

////////////////////////////////////////////////////////////////////////////////

//! This class is extracted for better encapsulation of distributed query call context.
//! Recall that TStorageDistributor may be reused for several subqueries.
class TDistributedQueryPreparer
{
public:
    TDistributedQueryPreparer(
        const std::vector<std::string>& realColumnNames,
        const std::vector<std::string>& virtualColumnNames,
        DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr context,
        TQueryContext* queryContext,
        TStorageContext* storageContext,
        DB::QueryProcessingStage::Enum processingStage,
        size_t distributionSeed)
        : RealColumnNames_(realColumnNames)
        , VirtualColumnNames_(virtualColumnNames)
        , QueryInfo_(queryInfo)
        , Context_(context)
        , QueryContext_(queryContext)
        , StorageContext_(storageContext)
        , ProcessingStage_(processingStage)
        , DistributionSeed_(distributionSeed)
        , Logger(StorageContext_->Logger)
    { }

    void PrepareSecondaryQueries()
    {
        YT_TLOG_DEBUG("Preparing distribution")
            .With("QueryAST", *QueryInfo_.query)
            .With("This", static_cast<void*>(this));

        QueryContext_->MoveToPhase(EQueryPhase::Preparation);

        NTracing::TChildTraceContextGuard guard("ClickHouseYt.Prepare");

        const auto& executionSettings = StorageContext_->Settings->Execution;

        if (executionSettings->QueryDepthLimit > 0 && QueryContext_->QueryDepth >= executionSettings->QueryDepthLimit) {
            THROW_ERROR_EXCEPTION("Query depth limit exceeded; consider optimizing query or changing the limit")
                .With("query_depth_limit", executionSettings->QueryDepthLimit);
        }

        if (StorageContext_->Settings->Testing->ThrowExceptionInDistributor) {
            THROW_ERROR_EXCEPTION("Testing exception in distributor")
                .With("storage_index", StorageContext_->Index);
        }

        if (ProcessingStage_ == DB::QueryProcessingStage::FetchColumns) {
            // See getQueryProcessingStage for more details about FetchColumns stage.
            std::vector<std::string> requiredColumns;
            auto& tableExpressionData = QueryInfo_.planner_context->getTableExpressionDataOrThrow(QueryInfo_.table_expression);
            auto modifiedQuery = DB::replaceTableExpressionAndRemoveJoin(
                QueryInfo_.query_tree,
                QueryInfo_.table_expression,
                QueryInfo_.table_expression,
                Context_,
                tableExpressionData.getSelectedColumnsNames());

            // The initial query node may be a subquery with an alias.
            // For example: (SELECT * FROM t1 JOIN t2 USING (a)) AS t
            // In this case, modifiedQuery would be '(SELECT * FROM t1) AS t', which is not semantically correct.
            if (auto queryNode = modifiedQuery->as<DB::QueryNode>()) {
                queryNode->setIsSubquery(false);
                queryNode->removeAlias();
            }

            QueryInfo_.query_tree = modifiedQuery;
            QueryInfo_.query = DB::queryNodeToSelectQuery(QueryInfo_.query_tree);
            modifiedQuery->setOriginalAST(QueryInfo_.query);
        }

        PrepareInput();

        ChooseNodesToDistribute();

        PrepareThreadSubqueries();

        PrepareSecondaryQueryAsts();

        YT_TLOG_INFO("Query distribution prepared");
    }

    TDistributedQueryExecutor CreateExecutor()
    {
        auto processingStage = (ProcessingStage_ != DB::QueryProcessingStage::FetchColumns)
            ? ProcessingStage_
            : DB::QueryProcessingStage::Complete;
        auto blockHeader = DB::InterpreterSelectQueryAnalyzer::getSampleBlock(
            QueryAnalysisResult_->QueryTree,
            Context_,
            DB::SelectQueryOptions(processingStage).analyze());

        TDistributedQueryInfo distributeInfo {
            .ProcessingStage = ProcessingStage_,
            .OutputHeader = std::move(blockHeader),
            .CoordinatorSortDescription = std::move(CoordinatorSortDescription_),
            .SecondaryQueries = std::move(SecondaryQueries_),
            .CliqueNodes = std::move(CliqueNodes_),
            .TaskIterator = std::move(TaskIterator_)};
        return TDistributedQueryExecutor(
            Context_,
            QueryContext_,
            distributeInfo,
            QueryInfo_,
            Logger,
            std::ssize(ThreadSubqueries_),
            QueryAnalysisResult_,
            std::move(QueryInput_.IndexStats));
    }

    bool ReadInOrder() const
    {
        YT_VERIFY(QueryAnalyzer_);
        return QueryAnalyzer_->GetReadInOrderMode() != EReadInOrderMode::None;
    }

private:
    const std::vector<std::string> RealColumnNames_;
    const std::vector<std::string> VirtualColumnNames_;
    DB::SelectQueryInfo QueryInfo_;
    const DB::ContextPtr Context_;
    TQueryContext* const QueryContext_;
    TStorageContext* const StorageContext_;
    const DB::QueryProcessingStage::Enum ProcessingStage_;
    const size_t DistributionSeed_;
    const TLogger Logger;

    TSubquerySpec SpecTemplate_;
    std::vector<TSubquery> ThreadSubqueries_;
    std::optional<TQueryAnalyzer> QueryAnalyzer_;
    std::optional<TQueryAnalysisResult> QueryAnalysisResult_;
    DB::SortDescription CoordinatorSortDescription_;
    // TODO(max42): YT-11778.
    // TMiscExt is used for better memory estimation in readers, but it is dropped when using TInputChunk,
    // so for now we store it explicitly in a map inside this struct and use when serializing subquery input.
    // NB: The contents of this class are modified by the preparer.
    TQueryInput QueryInput_;
    std::optional<double> SamplingRate_;

    TClusterNodes CliqueNodes_;
    i64 InputStreamsPerQuery_;
    std::vector<TSecondaryQuery> SecondaryQueries_;
    DB::Pipes Pipes_;

    TSecondaryQueryReadTaskIteratorPtr TaskIterator_;

    bool SuitableForPullInputSpecsMode() const
    {
        YT_VERIFY(QueryAnalyzer_);
        // Join sort-key bounds require the complete input specification.
        return StorageContext_->Settings->Execution->EnableInputSpecsPulling &&
            !QueryAnalyzer_->HasRightOrFullJoin() &&
            !QueryAnalyzer_->ShouldFilterJoinedSubqueryBySortKey();
    }

    void PrepareInput()
    {
        QueryAnalyzer_.emplace(Context_, StorageContext_, QueryInfo_, Logger, false, !VirtualColumnNames_.empty());
        QueryAnalyzer_->Prepare();
        QueryAnalysisResult_.emplace(QueryAnalyzer_->Analyze());

        bool needTableStatistics = QueryAnalysisResult_->EnableMinMaxOptimization;
        if (needTableStatistics) {
            // Statistics omit YT nulls, but a tuple with null elements participates in min and max.
            const auto& schema = QueryAnalysisResult_->TableSchemas.front();
            needTableStatistics = std::none_of(RealColumnNames_.begin(), RealColumnNames_.end(), [&] (const auto& name) {
                const auto* column = schema->FindColumn(name);
                return column && IsOptionalTzTypeReadAsTuple(column->LogicalType());
            });
        }

        QueryInput_ = FetchInput(
            StorageContext_,
            QueryAnalysisResult_->TableSchemas,
            QueryAnalysisResult_->Tables,
            QueryAnalysisResult_->KeyConditions,
            QueryAnalysisResult_->KeyReadRanges,
            needTableStatistics,
            RealColumnNames_,
            VirtualColumnNames_,
            TClickHouseIndexBuilder(&QueryInfo_, Context_),
            QueryContext_->ReadTransactionId);

        SpecTemplate_ = TSubquerySpec();
        SpecTemplate_.InitialQuery = QueryInfo_.query->formatForLogging();

        YT_VERIFY(!SpecTemplate_.DataSourceDirectory);
        SpecTemplate_.DataSourceDirectory = QueryInput_.DataSourceDirectory;
        SpecTemplate_.TableStatistics = std::move(QueryInput_.TableStatistics);

        SpecTemplate_.QuerySettings = StorageContext_->Settings;
        SpecTemplate_.QuerySettings->Execution->EnableInputSpecsPulling = SuitableForPullInputSpecsMode();
        SpecTemplate_.SubqueryOptions.UseDistinctReadOptimization = QueryAnalyzer_->NeedOnlyDistinct();
        SpecTemplate_.SubqueryOptions.UseMinMaxOptimization =
            needTableStatistics && SpecTemplate_.TableStatistics.has_value();
        SpecTemplate_.SubqueryOptions.SortDescription = QueryAnalysisResult_->SubquerySortDescription;
        CoordinatorSortDescription_ = QueryAnalysisResult_->CoordinatorSortDescription;

        auto& tableStatistics = SpecTemplate_.TableStatistics;
        if (tableStatistics.has_value()) {
            bool allowString = StorageContext_->Settings->Execution->AllowStringMinMaxOptimization;
            auto checkValues = [allowString = allowString] (const std::vector<TUnversionedOwningValue>& values) {
                for (const auto& owningValue : values) {
                    TUnversionedValue value = owningValue;
                    if (value.Type == EValueType::String && (!allowString || value.Length == TColumnarStatistics::MaxStringValueLength) ||
                        value.Type == EValueType::Max ||
                        value.Type == EValueType::Min ||
                        value.Type == EValueType::Null)
                        {
                        // We can't get correct answer from minmax statistics.
                        return false;
                    }
                }
                return true;
            };
            if (!tableStatistics->HasValueStatistics() || !checkValues(tableStatistics->ColumnMinValues) || !checkValues(tableStatistics->ColumnMaxValues)) {
                SpecTemplate_.SubqueryOptions.UseMinMaxOptimization = false;
                tableStatistics = std::nullopt;
            }
        }

        const auto& selectQuery = QueryInfo_.query->as<DB::ASTSelectQuery&>();
        if (auto selectSampleSize = selectQuery.sampleSize()) {
            auto ratio = selectSampleSize->as<DB::ASTSampleRatio&>().ratio;
            auto rate = static_cast<double>(ratio.numerator) / ratio.denominator;
            if (rate > 1.0) {
                rate /= QueryInput_.StripeList->GetAggregateStatistics().RowCount;
            }
            rate = std::clamp(rate, 0.0, 1.0);
            SamplingRate_ = rate;
        }

        bool canUseBlockSampling = StorageContext_->Settings->UseBlockSampling;
        for (const auto& tables : QueryAnalysisResult_->Tables) {
            for (const auto& table : tables) {
                if (table->Dynamic) {
                    canUseBlockSampling = false;
                }
            }
        }
        if (QueryAnalysisResult_->PoolKind != EPoolKind::Unordered) {
            canUseBlockSampling = false;
        }

        auto tableReaderConfig = New<TTableReaderConfig>();
        if (canUseBlockSampling && SamplingRate_) {
            YT_TLOG_DEBUG("Using block sampling")
                .With("SamplingRate", SamplingRate_);
            for (const auto& stripe : QueryInput_.StripeList->Stripes()) {
                for (const auto& dataSlice : stripe->DataSlices()) {
                    for (const auto& chunkSlice : dataSlice->ChunkSlices) {
                        chunkSlice->ApplySamplingSelectivityFactor(*SamplingRate_);
                    }
                }
            }
            tableReaderConfig->SamplingRate = SamplingRate_;
            tableReaderConfig->SamplingMode = ESamplingMode::Block;
            if (QueryInfo_.prewhere_info) {
                // When PREWHERE is present, same chunk is processed several times
                // (first on PREWHERE phase, then on main phase),
                // so we fix seed for sampling for the sake of determinism.
                tableReaderConfig->SamplingSeed = RandomNumber<ui64>();
            }
            SamplingRate_ = std::nullopt;
        }
        SpecTemplate_.TableReaderConfig = tableReaderConfig;

        QueryContext_->MergeRuntimeVariables(QueryAnalysisResult_->AnalysisVariables);

        QueryContext_->SetRuntimeVariable(
            "query_processing_stage", DB::QueryProcessingStage::toString(ProcessingStage_));

        QueryContext_->SetRuntimeVariable(
            "use_input_specs_pulling", SpecTemplate_.QuerySettings->Execution->EnableInputSpecsPulling);
        QueryContext_->SetRuntimeVariable(
            "use_min_max_optimization", SpecTemplate_.SubqueryOptions.UseMinMaxOptimization);
        QueryContext_->SetRuntimeVariable(
            "try_optimize_distinct_read", SpecTemplate_.QuerySettings->Execution->EnableOptimizeDistinctRead);
        QueryContext_->SetRuntimeVariable(
            "use_read_range_inferring", !QueryAnalysisResult_->KeyReadRanges.empty());
    }

    void ChooseNodesToDistribute()
    {
        const auto& settings = StorageContext_->Settings->Execution;
        const auto& select = QueryInfo_.query->as<DB::ASTSelectQuery&>();
        bool isDistributedJoin = hasJoin(select);

        auto nodes = GetNodesToDistribute(QueryContext_, DistributionSeed_, isDistributedJoin);

        // This limit can only be applied after fetching chunk specs.
        // That's why we do it here and not in GetNodesToDistribute.
        // When reading in order we produce intentionally small thread subqueries which
        // will not be combined, so there is no point in reducing the number of nodes.
        if (!ReadInOrder() && settings->MinDataWeightPerSecondaryQuery > 0) {
            i64 nodeLimit = DivCeil(QueryInput_.StripeList->GetAggregateStatistics().DataWeight, settings->MinDataWeightPerSecondaryQuery);
            nodeLimit = std::clamp<i64>(nodeLimit, 1, nodes.size());
            nodes.resize(nodeLimit);
        }

        CliqueNodes_ = std::move(nodes);

        YT_TLOG_DEBUG("Distribution nodes chosen")
            .With("NodeCount", CliqueNodes_.size());

        for (const auto& cliqueNode : CliqueNodes_) {
            YT_TLOG_DEBUG("Clique node")
                .With("Host", cliqueNode->GetName().Host)
                .With("Port", cliqueNode->GetName().Port)
                .With("IsLocal", cliqueNode->IsLocal());
        }
    }

    void PrepareThreadSubqueries()
    {
        auto secondaryQueryCount = CliqueNodes_.size();
        NTracing::GetCurrentTraceContext()->AddTag("chyt.secondary_query_count", secondaryQueryCount);
        NTracing::GetCurrentTraceContext()->AddTag(
            "chyt.real_column_names",
            Format("%v", MakeFormattableView(RealColumnNames_, TDefaultFormatter())));
        NTracing::GetCurrentTraceContext()->AddTag(
            "chyt.virtual_column_names",
            Format("%v", MakeFormattableView(VirtualColumnNames_, TDefaultFormatter())));

        YT_TLOG_TRACE("Preparing StorageDistributor for query")
            .With("Query", *QueryInfo_.query);

        InputStreamsPerQuery_ = QueryContext_->SessionSettings->Execution->InputStreamsPerSecondaryQuery;
        if (InputStreamsPerQuery_ <= 0) {
            InputStreamsPerQuery_ = Context_->getSettingsRef()[DB::Setting::max_threads];
        }
        NTracing::GetCurrentTraceContext()->AddTag(
            "chyt.input_streams_per_secondary_query",
            InputStreamsPerQuery_);

        auto taskCount = std::max<int>(1, secondaryQueryCount * InputStreamsPerQuery_);
        if (SuitableForPullInputSpecsMode()) {
            taskCount = std::round(taskCount * QueryContext_->SessionSettings->Execution->TaskCountIncreaseFactor);
            YT_TLOG_DEBUG("Jobs count for secondary queries was increased due to pull distribution mode")
                .With("NewJobCount", taskCount)
                .With("TaskCountIncreaseFactor", QueryContext_->SessionSettings->Execution->TaskCountIncreaseFactor);
        }
        if (SpecTemplate_.SubqueryOptions.UseMinMaxOptimization) {
            taskCount = 1;
        }

        ThreadSubqueries_ = BuildThreadSubqueries(
            QueryInput_,
            *QueryAnalysisResult_,
            taskCount,
            SamplingRate_,
            StorageContext_,
            QueryContext_->Host->GetConfig()->Subquery);

        // NB: this is important for queries to distribute deterministically across the cluster.
        if (QueryAnalysisResult_->PoolKind != EPoolKind::Sorted) {
            std::sort(ThreadSubqueries_.begin(), ThreadSubqueries_.end(), [] (const TSubquery& lhs, const TSubquery& rhs) {
                return lhs.Cookie < rhs.Cookie;
            });
        } // else — already sorted by query bounds

        size_t totalInputDataWeight = 0;
        size_t totalChunkCount = 0;

        for (const auto& subquery : ThreadSubqueries_) {
            const auto& stripeListStatistics = subquery.StripeList->GetAggregateStatistics();
            totalInputDataWeight += stripeListStatistics.DataWeight;
            totalChunkCount += stripeListStatistics.ChunkCount;
        }

        i64 maxDataWeightPerSubquery = QueryContext_->Host->GetConfig()->Subquery->MaxDataWeightPerSubquery;
        if (maxDataWeightPerSubquery > 0) {
            for (const auto& subquery : ThreadSubqueries_) {
                const auto& stripeListStatistics = subquery.StripeList->GetAggregateStatistics();
                if (stripeListStatistics.DataWeight > maxDataWeightPerSubquery) {
                    THROW_ERROR_EXCEPTION(
                        NClickHouseServer::EErrorCode::SubqueryDataWeightLimitExceeded,
                        "Subquery exceeds data weight limit: %v > %v",
                        stripeListStatistics.DataWeight,
                        maxDataWeightPerSubquery)
                        .With("total_input_data_weight", totalInputDataWeight);
                }
            }
        }

        NTracing::GetCurrentTraceContext()->AddTag("chyt.total_input_data_weight", totalInputDataWeight);
        NTracing::GetCurrentTraceContext()->AddTag("chyt.total_chunk_count", totalChunkCount);
    }

    TSecondaryQuery CreateSecondaryQueryForPush(
        std::shared_ptr<TSecondaryQueryBuilder> secondaryQueryBuilder,
        int secondaryQueryCount,
        int queryIndex)
    {
        int firstSubqueryIndex = queryIndex * ThreadSubqueries_.size() / secondaryQueryCount;
        int lastSubqueryIndex = (queryIndex + 1) * ThreadSubqueries_.size() / secondaryQueryCount;

        auto threadSubqueries = TRange(ThreadSubqueries_.data() + firstSubqueryIndex, ThreadSubqueries_.data() + lastSubqueryIndex);
        YT_VERIFY(!threadSubqueries.Empty() || ThreadSubqueries_.empty());
        // Each thread subquery will form its own secondary query when reading in order.
        YT_VERIFY(!ReadInOrder() || std::ssize(threadSubqueries) <= 1);

        return secondaryQueryBuilder->CreateSecondaryQuery(
            threadSubqueries,
            QueryInput_,
            queryIndex,
            threadSubqueries.size(),
            true /*isCompleteSubquery*/,
            queryIndex + 1 == secondaryQueryCount /*isLastSubquery*/);
    }

    TSecondaryQuery CreateSecondaryQueryForPull(
        std::shared_ptr<TSecondaryQueryBuilder> secondaryQueryBuilder,
        int /*secondaryQueryCount*/,
        int queryIndex)
    {
        int firstSubqueryIndex = queryIndex * InputStreamsPerQuery_;
        int lastSubqueryIndex = std::min(firstSubqueryIndex + InputStreamsPerQuery_, std::ssize(ThreadSubqueries_));

        auto threadSubqueries = TRange(ThreadSubqueries_.data() + firstSubqueryIndex, ThreadSubqueries_.data() + lastSubqueryIndex);
        YT_VERIFY(!threadSubqueries.Empty() || ThreadSubqueries_.empty());
        // Each thread subquery will form its own secondary query when reading in order.
        YT_VERIFY(!ReadInOrder() || std::ssize(threadSubqueries) <= 1);

        return secondaryQueryBuilder->CreateSecondaryQuery(
            threadSubqueries,
            QueryInput_,
            queryIndex,
            InputStreamsPerQuery_);
    }

    void PrepareSecondaryQueryAsts()
    {
        int secondaryQueryCount = ThreadSubqueries_.size();

        // When reading in order we produce intentionally small thread subqueries
        // which should not be combined at this point.
        if (!ReadInOrder()) {
            secondaryQueryCount = std::min<int>(secondaryQueryCount, CliqueNodes_.size());
        }

        if (secondaryQueryCount == 0) {
            // NB: if we make no secondary queries, there will be a tricky issue around schemas.
            // Namely, we return an empty vector of streams, so the resulting schema will
            // be taken from columns of this storage (which are set via setColumns).
            // Such schema will be incorrect as it will lack aggregates in mergeable state
            // which should normally return from our distributed storage.
            // In order to overcome this, we forcefully make at least one stream, even though it
            // will return empty result for sure.
            secondaryQueryCount = 1;
        }

        auto secondaryQueryBuilder = QueryAnalyzer_->GetSecondaryQueryBuilder(SpecTemplate_);

        i64 threadSubqueryCount = std::ssize(ThreadSubqueries_);
        bool inputSpecsCanBePulled = threadSubqueryCount > InputStreamsPerQuery_ * secondaryQueryCount;
        bool useInputSpecsPulling = SuitableForPullInputSpecsMode() && inputSpecsCanBePulled;

        if (useInputSpecsPulling) {
            QueryContext_->SetRuntimeVariable(
                "use_input_specs_pulling", useInputSpecsPulling);
        }

        auto queryConstructor = (useInputSpecsPulling)
            ? BIND(&TDistributedQueryPreparer::CreateSecondaryQueryForPull, Unretained(this), secondaryQueryBuilder, secondaryQueryCount)
            : BIND(&TDistributedQueryPreparer::CreateSecondaryQueryForPush, Unretained(this), secondaryQueryBuilder, secondaryQueryCount);

        for (int index = 0; index < secondaryQueryCount; ++index) {
            YT_TLOG_DEBUG("Preparing secondary query")
                .With("QueryIndex", index)
                .With("SecondaryQueryCount", secondaryQueryCount);
            auto secondaryQuery = queryConstructor(index);
            SecondaryQueries_.emplace_back(std::move(secondaryQuery));
        }

        if (useInputSpecsPulling) {
            auto remainingSubqueries = TRange(ThreadSubqueries_.data() + secondaryQueryCount * InputStreamsPerQuery_, ThreadSubqueries_.data() + threadSubqueryCount);
            TaskIterator_ = New<TSecondaryQueryReadTaskIterator>(
                remainingSubqueries,
                QueryInput_);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TStorageDistributor
    : public TYtStorageBase
    , public IStorageDistributor
{
public:
    friend class TQueryAnalyzer;

    TStorageDistributor(
        DB::ContextPtr context,
        std::vector<TTablePtr> tables,
        TTableSchemaPtr schema,
        DB::StorageID storageId)
        : TYtStorageBase(std::move(storageId))
        , WeakContext_(context)
        , QueryContext_(GetQueryContext(context))
        , Tables_(std::move(tables))
        , Schema_(std::move(schema))
        , Logger(QueryContext_->Logger)
    {
        DistributionSeed_ = QueryContext_->SessionSettings->Execution->DistributionSeed;
        for (const auto& table : Tables_) {
            DistributionSeed_ = CombineHashes(DistributionSeed_, THash<TString>()(table->Path.GetPath()));
        }
        YT_TLOG_DEBUG("Distribution seed generated")
            .With("DistributionSeed", DistributionSeed_);
    }

    void startup() override
    {
        TCurrentTraceContextGuard guard(QueryContext_->TraceContext);

        YT_TLOG_TRACE("StorageDistributor instantiated")
            .With("Address", static_cast<void*>(this));
        if (Schema_->GetColumnCount() == 0) {
            THROW_ERROR_EXCEPTION("CHYT does not support tables without schema")
                .With("path", getStorageID().table_name);
        }
        DB::StorageInMemoryMetadata storageMetadata;
        auto context = WeakContext_.lock();
        if (!context) {
            THROW_ERROR_EXCEPTION("Context has expired (TStorageDistributor::startup)");
        }

        if (context->hasInsertionTable() || QueryContext_->CreatedTablePath.has_value()) {
            for (const auto& table : Tables_) {
                ValidateTablePathForModification(table->Path);
            }
        }

        auto storageContext = QueryContext_->GetOrRegisterStorageContext(this, context);

        std::vector<std::string> columnNames;
        columnNames.reserve(Schema_->GetColumnCount());
        for (const auto& column : Schema_->Columns()) {
            columnNames.push_back(column.Name());
        }

        auto settings = storageContext->Settings->Conversion;
        if (context->hasInsertionTable() || QueryContext_->CreatedTablePath.has_value()) {
            settings->LowCardinality = New<TLowCardinalitySettings>();
        }

        if (settings->LowCardinality->Mode != ELowCardinalityMode::None || settings->LowCardinality->RegExp) {
            if (settings->TzTypesAsTuples) {
                THROW_ERROR_EXCEPTION("\"tz_types_as_tuples\" and \"low_cardinality\" cannot be used simultaneously");
            }

            Schema_ = BuildLowCardinalitySchema(storageContext, Schema_, Tables_);
        }

        if (settings->TzTypesAsTuples) {
            Schema_ = BuildTzAsTupleSchema(Schema_);
        }

        storageMetadata.setColumns(DB::ColumnsDescription(ToNamesAndTypesList(*Schema_, settings)));
        setInMemoryMetadata(storageMetadata);
    }

    std::string getName() const override
    {
        return "StorageDistributor";
    }

    bool supportsPrewhere() const override
    {
        return true;
    }

    bool isRemote() const override
    {
        return true;
    }

    bool supportsParallelInsert() const override
    {
        return true;
    }

    bool supportsTrivialCountOptimization(const DB::StorageSnapshotPtr& /*storage_snapshot*/, DB::ContextPtr /*query_context*/) const override
    {
        return true;
    }

    bool supportsFiltersAnalysis() const override
    {
        return true;
    }

    bool supportsDistributedProduct() const override
    {
        return true;
    }

    std::optional<DB::UInt64> totalRows(const DB::Settings& /*settings*/) const override
    {
        i64 totalRowCount = 0;
        for (const auto& table : Tables_) {
            if (!table->RowCount || table->Path.HasNontrivialRanges()) {
                return std::nullopt;
            }
            totalRowCount += *table->RowCount;
        }
        return totalRowCount;
    }

    /*
     * There are different stages in query processing.
     * All table engines should at least read columns, but in some cases they can process query up to higher stages.
     *
     * Read columns -> Join table -> Apply Prewhere/Where conditions -> Aggregate -> Apply Having/OrderBy/Limit
     *
     * Query stages in CH:
     *
     * FetchColumns - table engine only needs to read columns.
     * It can use where/prewhere conditions to filter data, but it's not necessary.
     * Join/Distinct/GroupBy/Limit/OrderBy will be processed by CH itself on the initiator.
     *
     * WithMergeableState - table engine should process Join and do aggregation locally (distinct/group by/limit by).
     * It returns "mergeable state", which allows to aggregate data from several streams.
     * ClickHouse will complete aggregation and apply Having/Limit/OrderBy clauses on the initiator.
     *
     * WithMergeableStateAfterAggregation - Some legacy stage, do not use it.
     *
     * WithMergeableStateAfterAggregationAndLimit - Everything is done on remote servers.
     * But coordinator may need to apply Limit clause again and merge several sorted stream.
     *
     * Complete - everything is processed on instances locally. Coordinator works as a proxy.
     */
    //! Calculate the maximum possible queryStage, the engine can process to.
    DB::QueryProcessingStage::Enum getQueryProcessingStage(
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum toStage,
        const DB::StorageSnapshotPtr& /*storageSnapshot*/,
        DB::SelectQueryInfo& queryInfo) const override
    {
        auto* queryContext = GetQueryContext(context);
        auto timerGuard = queryContext->CreateStatisticsTimerGuard("/storage_distributor/get_query_processing_stage"_SP);

        auto* storageContext = queryContext->GetOrRegisterStorageContext(this, context);
        const auto& executionSettings = storageContext->Settings->Execution;
        const auto& chSettings = context->getSettingsRef();
        const auto& select = queryInfo.query->as<DB::ASTSelectQuery&>();

        // I cannot imagine why CH can ask us to process query to some intermediate stage.
        // It makes sense for its native Distributed engine, because underlying table can
        // also be distributed, but it's not our case.
        if (toStage != DB::QueryProcessingStage::Complete) {
            THROW_ERROR_EXCEPTION(
                "Unexpected query processing stage: %v; "
                "it's a bug; please, file an issue in CHYT queue",
                toString(toStage));
        }

        TQueryAnalyzer analyzer(context, storageContext, queryInfo, Logger, /*onlyAnalyze*/ true);

        bool isDistributedJoin = DB::hasJoin(select);

        if (isDistributedJoin) {
            bool distributeJoin = true;

            switch (executionSettings->JoinPolicy) {
                case EJoinPolicy::Local:
                    distributeJoin = false;
                    break;
                case EJoinPolicy::DistributeInitial:
                    distributeJoin = (queryContext->QueryKind == EQueryKind::InitialQuery);
                    break;
                case EJoinPolicy::Distribute:
                    distributeJoin = true;
                    break;
            }

            if (!distributeJoin && analyzer.HasInOperator()) {
                THROW_ERROR_EXCEPTION(
                    "IN operator with local join policy is unsupported (CHYT-1000); "
                    "to fix the problem you can rewrite join's first argument as a subquery");
            }

            if (queryContext->SessionSettings->Execution->DistributeOnlyGlobalAndSortedJoin) {
                if (!analyzer.HasJoinWithTwoTables() && !analyzer.HasGlobalJoin() && !analyzer.HasInOperator()) {
                    distributeJoin = false;
                }
            }

            if (!distributeJoin) {
                return DB::QueryProcessingStage::FetchColumns;
            }
        }

        analyzer.Prepare();

        // Distributed right or full join can only be performed using the functionality of the filtering joined subquery,
        // which is based on joining by key columns.
        if (analyzer.HasRightOrFullJoin() && !analyzer.IsJoinedByKeyColumns()) {
            return DB::QueryProcessingStage::FetchColumns;
        }

        // Handle some CH-native options.
        // We do not really need them, but it's not difficult to mimic the original behaviour.
        if (chSettings[DB::Setting::distributed_group_by_no_merge]) {
            // DISTRIBUTED_GROUP_BY_NO_MERGE_AFTER_AGGREGATION = 2
            if (chSettings[DB::Setting::distributed_group_by_no_merge] == 2) {
                if (chSettings[DB::Setting::distributed_push_down_limit]) {
                    return DB::QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit;
                } else {
                    return DB::QueryProcessingStage::WithMergeableStateAfterAggregation;
                }
            } else {
                return DB::QueryProcessingStage::Complete;
            }
        }

        auto nodes = GetNodesToDistribute(queryContext, DistributionSeed_, isDistributedJoin);
        // If there is only one node, then its result is final, since
        // we do not need to merge aggregation states from different streams.
        // When reading in order we can produce more subqueries than nodes,
        // so this optimization is not applicable.
        if (analyzer.GetReadInOrderMode() == EReadInOrderMode::None && nodes.size() == 1) {
            return DB::QueryProcessingStage::Complete;
        }

        // Try to process query up to advanced stages.
        if (executionSettings->OptimizeQueryProcessingStage) {
            return analyzer.GetOptimizedQueryProcessingStage();
        }

        // Default stage. It's always possible to process up to this stage.
        return DB::QueryProcessingStage::WithMergeableState;
    }

    DB::Pipe read(
        const DB::Names& columnNames,
        const DB::StorageSnapshotPtr& storageSnapshot,
        DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum processingStage,
        size_t /*maxBlockSize*/,
        size_t /*numStreams*/) override
    {
        TCurrentTraceContextGuard traceContextGuard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/read"_SP);

        auto metadataSnapshot = storageSnapshot->metadata;

        auto executor = PrepareExecutor(
            columnNames,
            metadataSnapshot,
            queryInfo,
            context,
            processingStage);
        executor.Fire();

        return executor.ExtractUnitedPipe();
    }

    // Same as IStorage::read(QueryPlan &, ...), but does not resize the output pipe.
    // Resize does not guarantee any order, so it breaks memory efficient sorted aggregation.
    void read(
        DB::QueryPlan & queryPlan,
        const DB::Names & columnNames,
        const DB::StorageSnapshotPtr & storageSnapshot,
        DB::SelectQueryInfo & queryInfo,
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum processingStage,
        size_t /*maxBlockSize*/,
        size_t /*numStreams*/) override
    {
        TCurrentTraceContextGuard traceContextGuard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/read"_SP);

        auto metadataSnapshot = storageSnapshot->metadata;

        auto executor = PrepareExecutor(
            columnNames,
            metadataSnapshot,
            queryInfo,
            context,
            processingStage);

        auto readStep = std::make_unique<TReadFromYTStep>(queryInfo, std::move(executor), GetTables());
        queryPlan.addStep(std::move(readStep));
    }

    bool supportsSampling() const override
    {
        return true;
    }

    DB::SinkToStoragePtr write(
        const DB::ASTPtr& /*ptr*/,
        const DB::StorageMetadataPtr& /*metadata_snapshot*/,
        DB::ContextPtr context,
        bool /*asyncInsert*/) override
    {
        QueryContext_->SetRuntimeVariable("output_table", getStorageID().getFullTableName());
        TCurrentTraceContextGuard guard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/write"_SP);

        if (Tables_.size() != 1) {
            THROW_ERROR_EXCEPTION("Cannot write to many tables simultaneously")
                .With("paths", getStorageID().table_name);
        }
        const auto& table = Tables_.front();
        auto& path = table->Path;
        ValidateTablePathForModification(path);

        bool overwrite = !path.GetAppend(/*defaultValue*/ true);

        auto* queryContext = GetQueryContext(context);

        if (context->getSettingsRef()[DB::Setting::max_insert_threads] > 1) {
            if (table->Dynamic) {
                THROW_ERROR_EXCEPTION("Parallel write is not supported for dynamic tables, set max_insert_threads = 1");
            }
            if (Schema_->IsSorted()) {
                THROW_ERROR_EXCEPTION("Parallel write is not supported for sorted tables, set max_insert_threads = 1");
            }
            if (overwrite) {
                // Can't erase table like in distributedWrite because of INSERT INTO t FROM (SELECT * FROM t) case.
                THROW_ERROR_EXCEPTION("Parallel overwriting is not supported, set max_insert_threads = 1");
            }
        }

        if (table->Dynamic && overwrite) {
            THROW_ERROR_EXCEPTION("Overriding dynamic tables is not supported");
        }

        auto* storageContext = queryContext->GetOrRegisterStorageContext(this, context);
        const auto& dynamicTableSettings = storageContext->Settings->DynamicTable;
        ITransactionPtr dynamicTableWriteTransaction;
        if (queryContext->QueryKind == EQueryKind::InitialQuery) {
            if (table->Dynamic && dynamicTableSettings->UseSingleTransaction) {
                THROW_ERROR_EXCEPTION_IF(
                    dynamicTableSettings->TransactionAtomicity != EAtomicity::Full,
                    "A single write transaction requires full atomicity");
                dynamicTableWriteTransaction = queryContext->GetOrStartDynamicTableWriteTransaction();
            } else {
                queryContext->InitializeQueryWriteTransaction();
            }
        }

        auto dataTypes = ToDataTypes(*Schema_, QueryContext_->SessionSettings->Conversion, /*isReadConversions*/ false);
        YT_TLOG_DEBUG("Inferred ClickHouse data types from YT schema")
            .With("Schema", Schema_)
            .With("DataTypes", dataTypes);

        // LowCardinality is disabled for write queries to prevent unnecessary transformations.
        std::for_each(Schema_->Columns().begin(), Schema_->Columns().end(), [](const TColumnSchema& columnSchema) {
            YT_VERIFY(
                columnSchema.LogicalType()->GetMetatype() != NTableClient::ELogicalMetatype::Tagged ||
                    columnSchema.LogicalType()->AsTaggedTypeRef().GetTag() != LowCardinalityTag);
        });

        // All sinks are created in InterpreterInsertQuery::buildInsertSelectPipeline before using pipe.
        ++queryContext->WriteSinkCount;

        bool throwExceptionOnFinish = storageContext->Settings->Testing->ThrowExceptionInWriterFinish;

        // Callback to commit write transaction and invalidate cached object attributes after the query is completed.
        auto finalCallback = [queryContext, path = path.GetPath(), throwExceptionOnFinish] () {
            if (throwExceptionOnFinish) {
                THROW_ERROR_EXCEPTION("Testing exception in writer finish");
            }
            if (queryContext->WriteSinkCount.fetch_sub(1) == 1) {
                queryContext->CommitWriteTransaction();

                if (queryContext->ParentTransactionId) {
                    return;
                }

                auto invalidateMode = queryContext->SessionSettings->Caching->TableAttributesInvalidateMode;
                if (queryContext->QueryKind == EQueryKind::SecondaryQuery) {
                    // Write in secondary query means distributed insert select.
                    // In this case we should only invalidate local cache to avoid quadratic number of rpc requests.
                    invalidateMode = std::min(invalidateMode, EInvalidateCacheMode::Local);
                }
                auto refreshRevision = NHydra::NullRevision;
                if (queryContext->QueryKind == EQueryKind::InitialQuery && queryContext->CreatedTablePath.has_value()) {
                    YT_VERIFY(*queryContext->CreatedTablePath == path);
                    refreshRevision = GetRefreshRevision(queryContext->Client(), path);
                }

                InvalidateCache(queryContext, {{path, refreshRevision}}, invalidateMode);
            }
        };

        DB::SinkToStoragePtr outputSink;

        auto statisticsCallback = BIND([weakQueryContext = MakeWeak(QueryContext_)] (const TStatistics& statistics) {
            if (auto queryContext = weakQueryContext.Lock()) {
                queryContext->MergeStatistics(statistics);
            }
        });

        if (table->Dynamic) {
            outputSink = CreateSinkToDynamicTable(
                path,
                Schema_,
                dataTypes,
                dynamicTableSettings,
                QueryContext_->SessionSettings->Conversion,
                QueryContext_->Client(),
                std::move(dynamicTableWriteTransaction),
                std::move(finalCallback),
                QueryContext_->Logger,
                std::move(statisticsCallback));
        } else {
            // Set append if it is not set.
            path.SetAppend(path.GetAppend(true /*defaultValue*/));
            outputSink = CreateSinkToStaticTable(
                path,
                Schema_,
                dataTypes,
                QueryContext_->SessionSettings->TableWriter,
                QueryContext_->SessionSettings->Conversion,
                QueryContext_->Client(),
                queryContext->WriteTransactionId,
                std::move(finalCallback),
                QueryContext_->Logger,
                std::move(statisticsCallback));
        }

        return outputSink;
    }

    std::optional<DB::QueryPipeline> distributedWrite(const DB::ASTInsertQuery& query, DB::ContextPtr context) override
    {
        QueryContext_->SetRuntimeVariable("output_table", getStorageID().getFullTableName());
        TCurrentTraceContextGuard guard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/distributed_write"_SP);

        // First, validate if SELECT part is suitable for distributed INSERT SELECT.

        auto* queryContext = GetQueryContext(context);
        auto* storageContext = queryContext->GetOrRegisterStorageContext(this, context);
        const auto& executionSettings = storageContext->Settings->Execution;

        if (queryContext->QueryKind == EQueryKind::SecondaryQuery) {
            // The query was already distributed.
            // Forbid insert distribution again to avoid lots of requests to the master.
            return std::nullopt;
        }

        if (Tables_.size() != 1) {
            // We are a concatenation; it is impossible to INSERT at all,
            // but let regular write procedure produce proper error.
            return std::nullopt;
        }

        const auto& table = Tables_.back();
        if (table->Path.GetCluster() || (table->Dynamic && storageContext->Settings->DynamicTable->UseSingleTransaction)) {
            return std::nullopt;
        }

        auto* selectWithUnion = query.select->as<DB::ASTSelectWithUnionQuery>();
        if (selectWithUnion->list_of_selects->children.size() != 1) {
            // There is non-trivial union in SELECT part, fall back to non-distributed INSERT SELECT.
            return std::nullopt;
        }

        auto* select = selectWithUnion->list_of_selects->children[0]->as<DB::ASTSelectQuery>();
        YT_VERIFY(select);

        DB::JoinedTables joinedTables(DB::Context::createCopy(context), *select);
        if (joinedTables.isLeftTableFunction()) {
            return std::nullopt;
        }
        auto sourceStorage = std::dynamic_pointer_cast<TStorageDistributor>(joinedTables.getLeftTableStorage());
        if (!sourceStorage) {
            // Source storage is not a distributor; no distributed INSERT for today, sorry.
            return std::nullopt;
        }

        bool overwrite = !table->Path.GetAppend(/*defaultValue*/ true);

        if (table->Dynamic && overwrite) {
            // Overwriting dyntables is not supported, let regular write procedure produce proper error.
            return std::nullopt;
        }

        auto distributedStage = executionSettings->DistributedInsertStage;

        YT_TLOG_DEBUG("Distributed insert stage determined")
            .With("DistributedInsertStage", distributedStage);

        if (distributedStage == EDistributedInsertStage::None) {
            return std::nullopt;
        }

        // Then, prepare distributed query; we need to interpret SELECT part in order to obtain some additional information
        // for preparer (like required columns or select query info).

        DB::InterpreterSelectQueryAnalyzer selectInterpreter(select->clone(), context, DB::SelectQueryOptions().analyze());
        auto selectQueryInfo = DB::buildSelectQueryInfo(
            selectInterpreter.getQueryTree(),
            selectInterpreter.getPlanner().getPlannerContext());

        auto* queryNode = selectQueryInfo.query_tree->as<DB::QueryNode>();
        YT_VERIFY(queryNode);

        auto& selectPlanner = selectInterpreter.getPlanner();
        selectPlanner.buildQueryPlanIfNeeded();
        auto& tableExpressionData = selectPlanner.getPlannerContext()->getTableExpressionDataOrThrow(
            DB::extractLeftTableExpression(queryNode->getJoinTree()));

        auto requiredColumns = tableExpressionData.getColumnNames();

        auto queryProcessingStage = getQueryProcessingStage(
            context,
            DB::QueryProcessingStage::Complete,
            /*inMemoryMetadata*/ nullptr,
            selectQueryInfo);

        int distributedInsertStageRank = GetDistributedInsertStageRank(distributedStage);
        int queryProcessingStageRank = GetQueryProcessingStageRank(queryProcessingStage);

        YT_TLOG_DEBUG("Comparing stage ranks")
            .With("DistributedInsertStageRank", distributedInsertStageRank)
            .With("QueryProcessingStageRank", queryProcessingStageRank);
        if (queryProcessingStageRank < distributedInsertStageRank) {
            return std::nullopt;
        }

        queryContext->InitializeQueryWriteTransaction();

        auto executor = sourceStorage->PrepareExecutor(
            requiredColumns,
            /*metadataSnapshot*/ nullptr,
            selectQueryInfo,
            DB::Context::createCopy(context),
            DB::QueryProcessingStage::Complete);

        if (overwrite) {
            // Trying to override destination table in straightforward way would result in lock conflict.
            // In order to fix that we clear table by ourselves and drop that append = %false flag.
            table->Path.SetAppend(true);
            EraseTable(context);
        }

        // Prepend each SELECT query with proper INSERT INTO ...

        executor.ModifySecondaryQueries([&] (DB::ASTPtr& secondaryQueryAst) {
            auto queryClone = query.clone();
            auto* insertAst = queryClone->as<DB::ASTInsertQuery>();
            insertAst->table_id.table_name = ToString(table->Path);

            // ClickHouse ignores SELECT defaults when INSERT has its own SETTINGS.
            auto& secondarySelect = secondaryQueryAst->as<DB::ASTSelectQuery&>();
            auto selectSettings = secondarySelect.settings();
            secondarySelect.setExpression(DB::ASTSelectQuery::Expression::SETTINGS, nullptr);

            if (insertAst->settings_ast) {
                auto& settings = insertAst->settings_ast->as<DB::ASTSetQuery&>();
                const auto& defaults = selectSettings->as<DB::ASTSetQuery&>().default_settings;
                std::erase_if(settings.changes, [&] (const DB::SettingChange& change) {
                    return std::ranges::find(defaults, change.name) != defaults.end();
                });
                for (const auto& name : defaults) {
                    if (std::ranges::find(settings.default_settings, name) == settings.default_settings.end()) {
                        settings.default_settings.push_back(name);
                    }
                }
            } else {
                insertAst->settings_ast = std::move(selectSettings);
                insertAst->children.push_back(insertAst->settings_ast);
            }

            insertAst->select = secondaryQueryAst;
            secondaryQueryAst = queryClone;
        });

        executor.Fire();

        // Callback to commit write transaction and invalidate cached object attributes after the query is completed.
        auto finalCallback = [context, path = table->GetPath()] {
            auto* queryContext = GetQueryContext(context);
            queryContext->CommitWriteTransaction();
            auto refreshRevision = NHydra::NullRevision;

            if (queryContext->ParentTransactionId) {
                return;
            }

            if (queryContext->CreatedTablePath.has_value()) {
                YT_VERIFY(*queryContext->CreatedTablePath == path);
                refreshRevision = GetRefreshRevision(queryContext->Client(), path);
            }
            InvalidateCache(queryContext, {{path, refreshRevision}});
        };

        // Finally, build pipeline of all those pipes.
        auto pipeline = executor.ExtractPipeline(std::move(finalCallback));

        // TODO(dakovalkov): What is the difference between QueryPipeline and QueryPipelineBuilder?
        return DB::QueryPipelineBuilder::getPipeline(std::move(*pipeline));
    }

    void truncate(
        const DB::ASTPtr& /*query*/,
        const DB::StorageMetadataPtr& /*metadataSnapshot*/,
        DB::ContextPtr context,
        DB::TableExclusiveLockHolder&) override
    {
        TCurrentTraceContextGuard guard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/truncate"_SP);

        THROW_ERROR_EXCEPTION_IF(Tables_.size() != 1,
            "Wrong number of tables for TRUNCATE: %v instead of 1",
            Tables_.size());

        const auto& table = Tables_.front();
        ValidateTablePathForModification(table->Path);
        THROW_ERROR_EXCEPTION_IF(table->Dynamic,
            "TRUNCATE is not supported for dynamic tables");

        auto* queryContext = GetQueryContext(context);

        queryContext->InitializeQueryWriteTransaction();

        EraseTable(context);

        queryContext->CommitWriteTransaction();

        if (!queryContext->ParentTransactionId) {
            auto refreshRevision = GetRefreshRevision(queryContext->Client(), table->GetPath());
            InvalidateCache(queryContext, {{table->GetPath(), refreshRevision}});
        }
    }

    std::unordered_map<std::string, DB::ColumnSize> getColumnSizes() const override
    {
        TCurrentTraceContextGuard guard(QueryContext_->TraceContext);
        auto timerGuard = QueryContext_->CreateStatisticsTimerGuard("/storage_distributor/get_column_sizes"_SP);

        auto context = WeakContext_.lock();
        if (!context) {
            THROW_ERROR_EXCEPTION("Context has expired (getColumnSizes)");
        }

        if (!context->getSettingsRef()[DB::Setting::optimize_move_to_prewhere]) {
            YT_TLOG_DEBUG("optimize_move_to_prewhere is disabled, returning empty columnar statistics");
            return {};
        }

        if (QueryContext_->SessionSettings->Prewhere->UseHeuristicColumnSizes) {
            return EstimateColumnSizes(*Schema_);
        }

        for (const auto& table : Tables_) {
            if (table->Dynamic) {
                YT_TLOG_DEBUG("Storage contains dynamic tables, returning empty columnar statistics")
                    .With("Table", table->Path);
                return {};
            }
        }

        auto tableColumnarStatisticsCache = QueryContext_->Host->GetTableColumnarStatisticsCache();
        std::vector<TTableColumnarStatisticsCache::TRequest> requests;
        for (const auto& table : Tables_) {
            requests.push_back(TTableColumnarStatisticsCache::TRequest{
                .ObjectId = table->ObjectId,
                .ExternalCellTag = table->ExternalCellTag,
                .ChunkCount = table->ChunkCount,
                .Schema = table->Schema,
                .MinRevision = table->Revision,
            });
        }
        auto asyncResult = tableColumnarStatisticsCache->GetFreshStatistics(std::move(requests));
        auto result = WaitFor(asyncResult);

        if (!result.IsOK()) {
            YT_TLOG_WARNING("Error getting table columnar statistics")
                .With(result);
            return {};
        }

        for (const auto& [table, statisticsOrError] : Zip(Tables_, result.Value())) {
            if (!statisticsOrError.IsOK()) {
                YT_TLOG_WARNING("Error getting table columnar statistics for particular table")
                    .With("Table", table->Path)
                    .With(statisticsOrError);
                return {};
            }
        }

        std::unordered_map<std::string, DB::ColumnSize> columnSizes;
        THashMap<std::string, ui64> columnDataWeights;
        for (const auto& statisticsOrError : result.Value()) {
            YT_VERIFY(statisticsOrError.IsOK());
            const auto& statistics = statisticsOrError.Value();
            for (const auto& [columnName, dataWeight] : statistics.ColumnDataWeights) {
                // We only set data_compressed as it is used in WHERE to PREWHERE CH optimizer.
                columnSizes[columnName].data_compressed += dataWeight;
                columnDataWeights[columnName] += dataWeight;
            }
        }

        std::vector<std::pair<std::string, ui64>> columnDataWeightsForLogging(columnDataWeights.begin(), columnDataWeights.end());
        std::sort(
            columnDataWeightsForLogging.begin(),
            columnDataWeightsForLogging.end(),
            [] (const auto& lhs, const auto& rhs) {
                return lhs.second > rhs.second;
            });

        constexpr int DefaultShrunkFormattableViewCount = 10;

        auto columnDataWeightsView = MakeShrunkFormattableView(
            columnDataWeightsForLogging,
            TDefaultFormatter(),
            DefaultShrunkFormattableViewCount);

        YT_TLOG_DEBUG("Column data weights calculated")
            .With("Tables", MakeShrunkFormattableView(Tables_, TDefaultFormatter(), DefaultShrunkFormattableViewCount))
            .With("ColumnDataWeights", columnDataWeightsView);

        return columnSizes;
    }

    // IStorageDistributor overrides.

    std::string GetStorageName() const override
    {
        return getStorageID().getTableName();
    }

    std::vector<TTablePtr> GetTables() const override
    {
        return Tables_;
    }

    TTableSchemaPtr GetSchema() const override
    {
        return Schema_;
    }

private:
    DB::ContextWeakPtr WeakContext_;
    TQueryContext* QueryContext_;
    std::vector<TTablePtr> Tables_;
    TTableSchemaPtr Schema_;
    size_t DistributionSeed_;
    TLogger Logger;

    TDistributedQueryExecutor PrepareExecutor(
        const DB::Names& columnNames,
        DB::StorageMetadataPtr metadataSnapshot,
        DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum processingStage)
    {
        if (!metadataSnapshot) {
            metadataSnapshot = getInMemoryMetadataPtr();
        }

        auto* queryContext = GetQueryContext(context);
        auto* storageContext = queryContext->GetOrRegisterStorageContext(this, context);

        auto [realColumnNames, virtualColumnNames] = DecoupleColumns(columnNames, metadataSnapshot);

        ValidateReadPermissions(realColumnNames, Tables_, queryContext, storageContext);

        auto& distributedProductMode = context->getSettingsRef()[DB::Setting::distributed_product_mode];
        if (distributedProductMode.changed && distributedProductMode == DB::DistributedProductMode::DENY) {
            THROW_ERROR_EXCEPTION("CHYT does not support distributed_product_mode = DENY");
        }

        TDistributedQueryPreparer preparer(
            realColumnNames,
            virtualColumnNames,
            queryInfo,
            context,
            queryContext,
            storageContext,
            processingStage,
            DistributionSeed_);
        preparer.PrepareSecondaryQueries();

        return preparer.CreateExecutor();
    }

    //! Erase underlying table (assuming that we have single underlying static table)
    void EraseTable(DB::ContextPtr context)
    {
        auto* queryContext = GetQueryContext(context);

        ValidateTablePathForModification(Tables_[0]->Path);
        const auto& client = queryContext->Client();
        const auto& path = Tables_[0]->Path.GetPath();

        YT_TLOG_DEBUG("Erasing table")
            .With("Path", path);
        TConcatenateNodesOptions options;
        options.TransactionId = queryContext->WriteTransactionId;
        WaitFor(client->ConcatenateNodes({}, TRichYPath(path), options))
            .ThrowOnError();
        YT_TLOG_DEBUG("Table erased")
            .With("Path", path);
    }
};

////////////////////////////////////////////////////////////////////////////////

DB::StoragePtr CreateDistributorFromCH(DB::StorageFactory::Arguments args)
{
    auto* queryContext = GetQueryContext(args.getLocalContext());
    const auto& client = queryContext->Client();
    const auto& Logger = queryContext->Logger;

    TCurrentTraceContextGuard guard(queryContext->TraceContext);

    TKeyColumns keyColumns;

    if (args.storage_def->order_by) {
        auto orderByAst = args.storage_def->order_by->ptr();
        orderByAst = DB::MergeTreeData::extractKeyExpressionList(orderByAst);
        for (const auto& child : orderByAst->children) {
            auto* identifier = dynamic_cast<DB::ASTIdentifier*>(child.get());
            if (!identifier) {
                THROW_ERROR_EXCEPTION("CHYT does not support compound expressions as parts of key")
                    .With("expression", child->getColumnName());
            }
            keyColumns.emplace_back(identifier->getColumnName());
        }

        DB::Names columnNames = args.columns.getNamesOfPhysical();
        if (args.query.select != nullptr && std::mismatch(keyColumns.begin(), keyColumns.end(), columnNames.begin(), columnNames.end()).first != keyColumns.end()) {
            THROW_ERROR_EXCEPTION("The sorting key columns must be a prefix of the schema")
                .With("key_columns", keyColumns)
                .With("table_columns", columnNames);
        }
    }

    TRichYPath path = TRichYPath::Parse(TString(args.relative_data_path));
    ValidateTablePathForModification(path);

    YT_TLOG_INFO("Creating table from CH engine")
        .With("Path", path)
        .With("Columns", args.columns.toString())
        .With("KeyColumns", keyColumns);

    auto attributes = ConvertToAttributes(queryContext->Host->GetConfig()->CreateTableDefaultAttributes);
    if (!args.engine_args.empty()) {
        if (static_cast<int>(args.engine_args.size()) > 1) {
            THROW_ERROR_EXCEPTION("YtTable accepts at most one argument");
        }
        const auto* ast = args.engine_args[0]->as<DB::ASTLiteral>();
        if (ast && ast->value.getType() == DB::Field::Types::String) {
            auto extraAttributes = ConvertToAttributes(TYsonString(TString(ast->value.safeGet<std::string>())));
            attributes->MergeFrom(*extraAttributes);
        } else {
            THROW_ERROR_EXCEPTION("Extra attributes must be a string literal");
        }
    }

    // Underscore indicates that the columns should be ignored, and that schema should be taken from the attributes.
    if (args.columns.getNamesOfPhysical() != std::vector<std::string>{"_"}) {
        auto schema = ToTableSchema(args.columns, keyColumns, queryContext->SessionSettings->Conversion);
        YT_TLOG_DEBUG("Inferred table schema from columns")
            .With("Schema", schema);
        attributes->Set("schema", schema);
    } else if (attributes->Contains("schema")) {
        YT_TLOG_DEBUG("Table schema is taken from attributes")
            .With("Schema", attributes->FindYson("schema"));
    } else {
        THROW_ERROR_EXCEPTION(
            "Table schema should be specified either by column list (possibly with ORDER BY) or by "
            "YT schema in attributes (as the only storage argument in YSON under key `schema`, in this case "
            "column list should consist of the only column named `_`)");
    };

    if (queryContext->YqlOperationId) {
        YT_TLOG_DEBUG("Adding YQL operation id to attributes")
            .With("OperationId", *queryContext->YqlOperationId);
        attributes->Set("_yql_op_id", queryContext->YqlOperationId);
    }

    YT_TLOG_DEBUG("Creating table")
        .With("Attributes", ConvertToYsonString(attributes->ToMap(), EYsonFormat::Text));

    auto schema = attributes->Get<TTableSchemaPtr>("schema");

    if (args.query.select || !args.query.as_table.empty() || args.query.as_table_function) {
        queryContext->InitializeQueryWriteTransaction();
        queryContext->CreatedTablePath = path.GetPath();
    }

    NApi::TCreateNodeOptions options;
    options.Attributes = std::move(attributes);
    options.Recursive = true;
    options.TransactionId = queryContext->WriteTransactionId;
    auto id = WaitFor(client->CreateNode(path.GetPath(), NObjectClient::EObjectType::Table, options))
        .ValueOrThrow();

    if (!queryContext->WriteTransactionId) {
        auto refreshRevision = GetRefreshRevision(queryContext->Client(), path.GetPath());
        InvalidateCache(queryContext, {{path.GetPath(), refreshRevision}});
    }

    YT_TLOG_DEBUG("Table created")
        .With("ObjectId", id);

    // There may be obsolete entry about missing table in ObjectAttributeSnapshot.
    // Delete such entry in order to avoid mistakenly treating newly created table as missing in subsequent queries.
    queryContext->DeleteObjectAttributesFromSnapshot({path.GetPath()});

    auto tables = FetchTablesSoft(
        queryContext,
        {std::move(path)},
        /*skipUnsuitableNodes*/ false,
        queryContext->SessionSettings->DynamicTable->EnableDynamicStoreRead,
        queryContext->Logger);

    return std::make_shared<TStorageDistributor>(
        args.getLocalContext(),
        std::move(tables),
        schema,
        args.table_id);
}

////////////////////////////////////////////////////////////////////////////////

DB::StoragePtr CreateStorageDistributorImpl(
    DB::ContextPtr context,
    std::vector<TTablePtr> tables,
    DB::StorageID storageId)
{
    auto* queryContext = GetQueryContext(context);

    const auto& Logger = queryContext->Logger;

    auto commonSchema = InferCommonTableSchema(
        tables,
        queryContext->SessionSettings->ConcatTables);

    YT_TLOG_DEBUG("Common table schema inferred")
        .With("TableCount", tables.size())
        .With("Schema", commonSchema);

    auto storage = std::make_shared<TStorageDistributor>(
        context,
        std::move(tables),
        std::move(commonSchema),
        std::move(storageId));

    storage->startup();

    return storage;
}

DB::StoragePtr CreateStorageDistributor(
    DB::ContextPtr context,
    std::vector<TTablePtr> tables,
    DB::StorageID storageId)
{
    if (tables.empty()) {
        THROW_ERROR_EXCEPTION("No tables to read from");
    }
    return CreateStorageDistributorImpl(context, std::move(tables), std::move(storageId));
}

DB::StoragePtr CreateStorageDistributor(
    DB::ContextPtr context,
    std::vector<TTablePtr> tables)
{
    if (tables.empty()) {
        THROW_ERROR_EXCEPTION("No tables to read from");
    }

    DB::StorageID storageId{"YT", BuildStorageName(tables)};
    return CreateStorageDistributorImpl(context, std::move(tables), std::move(storageId));
}

////////////////////////////////////////////////////////////////////////////////

void RegisterStorageDistributor()
{
    auto& factory = DB::StorageFactory::instance();
    factory.registerStorage("YtTable", CreateDistributorFromCH, DB::StorageFactory::StorageFeatures{
        .supports_sort_order = true,
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
