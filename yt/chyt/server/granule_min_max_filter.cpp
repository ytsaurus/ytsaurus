#include "granule_min_max_filter.h"

#include "conversion.h"
#include "helpers.h"
#include "query_context.h"

#include <yt/yt/client/table_client/columnar_statistics.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/ytlib/table_client/granule_filter.h>

#include <Interpreters/ExpressionActions.h>

#include <Storages/MergeTree/KeyCondition.h>

namespace NYT::NClickHouseServer {

using namespace NTableClient;
using namespace NYPath;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

namespace {

std::vector<bool> ComputeUseMinMaxBounds(const TTableSchema& schema)
{
    std::vector<bool> result;
    result.reserve(schema.GetColumnCount());
    for (const auto& columnSchema : schema.Columns()) {
        auto valueType = columnSchema.LogicalType();
        while (true) {
            const auto metatype = valueType->GetMetatype();
            if (metatype == ELogicalMetatype::Optional) {
                valueType = valueType->AsOptionalTypeRef().GetElement();
            } else if (metatype == ELogicalMetatype::Tagged) {
                valueType = valueType->AsTaggedTypeRef().GetElement();
            } else {
                break;
            }
        }
        // YSON serialization does not preserve value ordering.
        result.push_back(!IsV3Composite(columnSchema.LogicalType()) &&
            *valueType != *SimpleLogicalType(ESimpleLogicalValueType::Any) &&
            valueType->GetMetatype() != ELogicalMetatype::AggregateState);
    }

    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TGranuleMinMaxFilter
    : public IGranuleFilter
{
public:
    TGranuleMinMaxFilter(
        DB::KeyCondition keyCondition,
        TTableSchemaPtr queryRealColumnsSchema,
        TConversionSettingsPtr settings,
        TCallback<void(const TStatisticPath&, i64)> statisticsSampleCallback,
        std::shared_ptr<DB::ActionsDAG> filterActions)
        : KeyCondition_(std::move(keyCondition))
        , QueryRealColumnsSchema_(std::move(queryRealColumnsSchema))
        , ColumnDataTypes_(ToDataTypes(*QueryRealColumnsSchema_, settings))
        , UseMinMaxBounds_(ComputeUseMinMaxBounds(*QueryRealColumnsSchema_))
        , StatisticsSampleCallback_(std::move(statisticsSampleCallback))
        , FilterActions_(std::move(filterActions))
    { }

    bool CanSkip(
        const TColumnarStatistics& statistics,
        const TNameTablePtr& granuleNameTable) const override
    {
        if (!statistics.HasValueStatistics()) {
            StatisticsSampleCallback_("/granule_min_max_filter/can_skip"_SP, false);
            return false;
        }

        std::vector<DB::Range> columnRanges;
        columnRanges.reserve(QueryRealColumnsSchema_->GetColumnCount());

        for (int columnIndex = 0; columnIndex < QueryRealColumnsSchema_->GetColumnCount(); ++columnIndex) {
            const auto& columnSchema = QueryRealColumnsSchema_->Columns()[columnIndex];
            const auto& columnType = columnSchema.LogicalType();
            bool optionalTzTuple = IsOptionalTzTypeReadAsTuple(columnType);
            auto columnId = granuleNameTable->FindId(columnSchema.Name());

            if (!columnId || *columnId >= statistics.GetColumnCount() || statistics.ColumnNonNullValueCounts[*columnId] == 0) {
                // All column values are null.
                columnRanges.emplace_back(optionalTzTuple
                    ? ColumnDataTypes_[columnIndex]->getDefault()
                    : DB::Field(DB::NEGATIVE_INFINITY));
            } else {
                bool hasNull = statistics.ColumnNonNullValueCounts[*columnId] != statistics.ChunkRowCount;

                auto range = hasNull
                    ? DB::Range::createWholeUniverse()
                    : DB::Range::createWholeUniverseWithoutNull();
                if (hasNull && optionalTzTuple) {
                    range.left = ColumnDataTypes_[columnIndex]->getDefault();
                }

                if (UseMinMaxBounds_[columnIndex]) {
                    if (statistics.ColumnMinValues[*columnId].Type() != EValueType::Min && !hasNull) {
                        range.left = ToField(statistics.ColumnMinValues[*columnId], columnType);
                        range.left_included = true;
                    }
                    if (statistics.ColumnMaxValues[*columnId].Type() != EValueType::Max) {
                        range.right = ToField(statistics.ColumnMaxValues[*columnId], columnType);
                        range.right_included = true;
                    }
                }

                columnRanges.push_back(std::move(range));
            }
        }

        StatisticsSampleCallback_("/granule_min_max_filter/can_skip"_SP, false);

        bool canSkip = !KeyCondition_.checkInHyperrectangle(columnRanges, ColumnDataTypes_).can_be_true;
        StatisticsSampleCallback_("/granule_min_max_filter/can_skip"_SP, canSkip);
        return canSkip;
    }

private:
    const DB::KeyCondition KeyCondition_;
    const TTableSchemaPtr QueryRealColumnsSchema_;
    const DB::DataTypes ColumnDataTypes_;
    const std::vector<bool> UseMinMaxBounds_;
    const TCallback<void(const TStatisticPath&, i64)> StatisticsSampleCallback_;
    std::shared_ptr<DB::ActionsDAG> FilterActions_;
};

////////////////////////////////////////////////////////////////////////////////

IGranuleFilterPtr CreateGranuleMinMaxFilter(
    const DB::SelectQueryInfo& queryInfo,
    TConversionSettingsPtr conversionSettings,
    const TTableSchemaPtr& schema,
    const DB::ContextPtr& context,
    const std::vector<std::string>& realColumnNames)
{
    auto filteredSchema = schema->Filter(realColumnNames);
    std::vector<std::string> columnNames;
    columnNames.reserve(filteredSchema->GetColumnCount());
    for (const auto& columnSchema : filteredSchema->Columns()) {
        columnNames.push_back(columnSchema.Name());
    }

    auto primaryKeyExpression = std::make_shared<DB::ExpressionActions>(DB::ActionsDAG(
        ToNamesAndTypesList(*filteredSchema, conversionSettings)));

    DB::ActionsDAG::NodeRawConstPtrs filterNodes;
    if (queryInfo.filter_actions_dag && !queryInfo.filter_actions_dag->getOutputs().empty()) {
        filterNodes.push_back(queryInfo.filter_actions_dag->getOutputs().front());
    }

    if (const auto& prewhereInfo = queryInfo.prewhere_info) {
        filterNodes.push_back(&prewhereInfo->prewhere_actions.findInOutputs(prewhereInfo->prewhere_column_name));
    }

    auto filterDag = DB::ActionsDAG::buildFilterActionsDAG(filterNodes);
    auto mergedFilters = filterDag ? std::make_shared<DB::ActionsDAG>(std::move(*filterDag)) : nullptr;
    DB::ActionsDAGWithInversionPushDown invertedDAG(mergedFilters ? mergedFilters->getOutputs().front() : nullptr, context);
    DB::KeyCondition keyCondition(invertedDAG, context, std::move(columnNames), primaryKeyExpression);

    auto statisticsSampleCallback = BIND([weakContext = MakeWeak(GetQueryContext(context))] (const TStatisticPath& path, i64 sample) {
        if (auto queryContext = weakContext.Lock()) {
            queryContext->AddStatisticsSample(path, sample);
        }
    });

    return New<TGranuleMinMaxFilter>(
        std::move(keyCondition),
        std::move(filteredSchema),
        std::move(conversionSettings),
        std::move(statisticsSampleCallback),
        std::move(mergedFilters));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
