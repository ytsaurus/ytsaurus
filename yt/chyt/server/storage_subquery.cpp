#include "storage_subquery.h"

#include "config.h"
#include "conversion.h"
#include "query_context.h"
#include "read_from_subquery_step.h"
#include "storage_base.h"

#include <Processors/QueryPlan/QueryPlan.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

class TStorageSubquery
    : public TYtStorageBase
{
public:
    TStorageSubquery(TQueryContext* queryContext, TSubquerySpec subquerySpec)
        : TYtStorageBase({"subquery_db", "subquery"})
        , QueryContext_(queryContext)
        , SubquerySpec_(std::make_shared<TSubquerySpec>(std::move(subquerySpec)))
    {
        if (QueryContext_->InitialQuery) {
            YT_VERIFY(*QueryContext_->InitialQuery == SubquerySpec_->InitialQuery);
        } else {
            QueryContext_->InitialQuery = SubquerySpec_->InitialQuery;
        }

        DB::StorageInMemoryMetadata storage_metadata;
        storage_metadata.setColumns(DB::ColumnsDescription(ToNamesAndTypesList(*SubquerySpec_->ReadSchema, SubquerySpec_->QuerySettings->Conversion)));
        setInMemoryMetadata(storage_metadata);

        QueryContext_->MoveToPhase(EQueryPhase::Preparation);
    }

    std::string getName() const override
    {
        return "YT";
    }

    bool supportsPrewhere() const override
    {
        return true;
    }

    bool isRemote() const override
    {
        // NB: from CH point of view this is already a non-remote query.
        // If we return here, GLOBAL IN stops working: CHYT-117.
        return false;
    }

    bool supportsFiltersAnalysis() const override
    {
        return true;
    }

    std::unordered_map<std::string, DB::ColumnSize> getColumnSizes() const override
    {
        if (!CanUseAutomaticPrewhere()) {
            return {};
        }

        return EstimateColumnSizes(*SubquerySpec_->ReadSchema);
    }

    void read(
        DB::QueryPlan& queryPlan,
        const DB::Names& columnNames,
        const DB::StorageSnapshotPtr& storageSnapshot,
        DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum processedStage,
        size_t /*maxBlockSize*/,
        size_t maxStreamCount) override
    {
        queryPlan.addStep(std::make_unique<TReadFromSubqueryStep>(
            QueryContext_->GetOrRegisterStorageContext(this, context),
            SubquerySpec_,
            columnNames,
            DecoupleColumns(columnNames, storageSnapshot->metadata).RealColumnNames,
            storageSnapshot,
            queryInfo,
            context,
            processedStage,
            maxStreamCount,
            CanUseAutomaticPrewhere()));
    }

    DB::QueryProcessingStage::Enum getQueryProcessingStage(
        DB::ContextPtr /*context*/,
        DB::QueryProcessingStage::Enum /*toStage*/,
        const DB::StorageSnapshotPtr&,
        DB::SelectQueryInfo& /*queryInfo*/) const override
    {
        return DB::QueryProcessingStage::Enum::FetchColumns;
    }

private:
    TQueryContext* const QueryContext_;
    const std::shared_ptr<TSubquerySpec> SubquerySpec_;

    bool CanUseAutomaticPrewhere() const
    {
        const auto& options = SubquerySpec_->SubqueryOptions;
        // TODO(buyval01): Enable automatic PREWHERE for sorted reads.
        return SubquerySpec_->QuerySettings->Prewhere->UseHeuristicColumnSizes &&
            options.AllTablesStatic &&
            options.SortDescription.empty() &&
            !options.UseMinMaxOptimization &&
            !options.UseDistinctReadOptimization;
    }
};

////////////////////////////////////////////////////////////////////////////////

DB::StoragePtr CreateStorageSubquery(TQueryContext* queryContext, TSubquerySpec subquerySpec)
{
    return std::make_shared<TStorageSubquery>(queryContext, std::move(subquerySpec));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
