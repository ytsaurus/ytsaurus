#pragma once

#include "private.h"

#include <Core/QueryProcessingStage.h>

#include <Processors/QueryPlan/SourceStepWithFilter.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

class TReadFromSubqueryStep final
    : public DB::SourceStepWithFilter
{
public:
    TReadFromSubqueryStep(
        TStorageContext* storageContext,
        std::shared_ptr<TSubquerySpec> subquerySpec,
        const DB::Names& columns,
        DB::Names realColumnNames,
        const DB::StorageSnapshotPtr& snapshot,
        const DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr readContext,
        DB::QueryProcessingStage::Enum processedStage,
        size_t maxStreamCount,
        bool canUseAutomaticPrewhere);

    std::string getName() const override;

    const DB::SortDescription& getSortDescription() const override;

    void applyFilters(DB::ActionDAGNodes addedFilterNodes) override;

    void initializePipeline(
        DB::QueryPipelineBuilder& pipeline,
        const DB::BuildQueryPipelineSettings& settings) override;

private:
    TStorageContext* const StorageContext_;
    const std::shared_ptr<TSubquerySpec> SubquerySpec_;
    const DB::Names RealColumnNames_;
    const DB::ContextPtr ReadContext_;
    const DB::QueryProcessingStage::Enum ProcessedStage_;
    const size_t MaxStreamCount_;
    const bool AllowAutomaticPrewhere_;

    TReadPlanWithFilterPtr ReadPlan_;

    TReadPlanWithFilterPtr BuildReadPlan() const;
    DB::Pipe CreatePipe();
    void ParallelizePipeIfNeeded(DB::Pipe& pipe) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
