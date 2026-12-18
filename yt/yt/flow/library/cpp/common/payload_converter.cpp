#include "payload_converter.h"

#include "column_evaluator_cache.h"
#include "message.h"
#include "message_meta_columns.h"
#include "schema.h"

#include <yt/yt/flow/library/cpp/misc/compact_unversioned_owning_row.h>

#include <yt/yt/client/table_client/row_base.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <library/cpp/containers/insert_only_concurrent_cache/cache.h>
#include <library/cpp/yt/memory/new.h>

#include <library/cpp/yt/misc/tls.h>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NQueryClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Describes what to put into a single target column.
struct TColumnAction
{
    // If >= 0, copy value from source column at this index.
    // If -1, fill with null (expression column placeholder or missing column).
    int SourceIndex;
};

YT_DEFINE_THREAD_LOCAL(TRowBufferPtr, GetPayloadConverterRowBuffer, New<TRowBuffer>());
constexpr int NullSourceIndex = -1;

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TPayloadConverter
    : public IPayloadConverter
{
public:
    TPayloadConverter(
        const TTableSchemaPtr& sourceSchema,
        const TTableSchemaPtr& targetSchema,
        TMessageMetaColumnIndices messageMetaColumnIndices,
        TColumnEvaluatorPtr evaluator)
        : TargetColumnCount_(targetSchema->GetColumnCount())
        , HasComputedColumns_(targetSchema->HasComputedColumns())
        , MessageMetaColumnIndices_(std::move(messageMetaColumnIndices))
        , Evaluator_(std::move(evaluator))
    {
        YT_VERIFY(!HasComputedColumns_ || Evaluator_);

        Actions_.reserve(TargetColumnCount_);

        for (int i = 0; i < TargetColumnCount_; ++i) {
            const auto& column = targetSchema->Columns()[i];
            if (column.Expression()) {
                Actions_.push_back({.SourceIndex = NullSourceIndex});
                YT_VERIFY(!IsStringLikeType(column.GetWireType()));
            } else {
                auto* sourceColumn = sourceSchema->FindColumn(column.Name());
                if (sourceColumn) {
                    THROW_ERROR_EXCEPTION_UNLESS(sourceColumn->GetWireType() == column.GetWireType(),
                        "Column %Qv has inconsistent types in source and target schemas: %Qlv in source, %Qlv in target",
                        column.Name(),
                        sourceColumn->GetWireType(),
                        column.GetWireType());

                    int sourceId = sourceSchema->GetColumnIndex(*sourceColumn);
                    Actions_.push_back({.SourceIndex = sourceId});

                    if (IsStringLikeType(sourceColumn->GetWireType())) {
                        StringLikeSourceIndexes_.push_back(sourceId);
                    }
                } else {
                    Actions_.push_back({.SourceIndex = NullSourceIndex});
                }
            }
        }

        // Identity if there are no computed columns and each target column copies the source
        // column at the same index (same shape and order). In that case Convert can return
        // the source row as-is, avoiding allocation and value copy per message.
        IsIdentity_ = !HasComputedColumns_ && std::ssize(Actions_) == sourceSchema->GetColumnCount();
        if (IsIdentity_) {
            for (int i = 0; i < TargetColumnCount_; ++i) {
                if (Actions_[i].SourceIndex != i) {
                    IsIdentity_ = false;
                    break;
                }
            }
        }
    }

    TCompactUnversionedOwningRow Convert(
        const TCompactUnversionedOwningRow& row) const override
    {
        return ConvertImpl(row, nullptr);
    }

    TKey ComputeGroupingKey(const TMessage& message) const
    {
        return TKey(ConvertImpl(message.Payload.Underlying(), &message));
    }

private:
    const int TargetColumnCount_;
    const bool HasComputedColumns_;
    const TMessageMetaColumnIndices MessageMetaColumnIndices_;
    const TColumnEvaluatorPtr Evaluator_;
    std::vector<TColumnAction> Actions_;
    std::vector<int> StringLikeSourceIndexes_;
    bool IsIdentity_ = false;

    TCompactUnversionedOwningRow ConvertImpl(
        const TCompactUnversionedOwningRow& sourceValues,
        const TMessageMeta* messageMeta) const
    {
        if (IsIdentity_) {
            return sourceValues;
        }

        size_t stringDataSize = 0;
        for (int i : StringLikeSourceIndexes_) {
            stringDataSize += sourceValues[i].Length;
        }

        // Helper: fill target row values from source according to Actions_.
        auto fillRow = [&] (TMutableUnversionedRow row) {
            for (int i = 0; i < TargetColumnCount_; ++i) {
                int sourceIndex = Actions_[i].SourceIndex;
                if (sourceIndex >= 0) {
                    row[i] = sourceValues[sourceIndex];
                    row[i].Id = i;
                } else {
                    row[i] = MakeUnversionedNullValue(i);
                }
            }
        };

        if (!HasComputedColumns_) {
            return TCompactUnversionedOwningRow(TargetColumnCount_, stringDataSize, fillRow);
        }

        // EvaluateKeys doesn't switch fibers, so we can reuse a thread-local buffer.
        // For metadata expressions, it also holds the temporary evaluation row.
        // Clear it on exit so the next call can reuse it.
        TForbidContextSwitchGuard contextSwitchGuard;
        auto& rowBuffer = GetPayloadConverterRowBuffer();
        auto finally = Finally([&] {
            rowBuffer->Clear();
        });

        if (!MessageMetaColumnIndices_.empty()) {
            YT_VERIFY(messageMeta);

            auto evaluationRow = rowBuffer->AllocateUnversioned(
                TargetColumnCount_ + std::ssize(MessageMetaColumnIndices_));
            fillRow(evaluationRow);
            FillMessageMetaColumnValues(
                *messageMeta,
                MessageMetaColumnIndices_,
                evaluationRow.Begin(),
                TargetColumnCount_);

            Evaluator_->EvaluateKeys(
                evaluationRow,
                rowBuffer,
                /*preserveColumnsIds*/ false);

            return TCompactUnversionedOwningRow(
                evaluationRow.FirstNElements(TargetColumnCount_));
        }

        // All expression columns are inplace (no string data): allocate the owning row
        // once and evaluate keys directly into its storage via the functor constructor.
        return TCompactUnversionedOwningRow(
            TargetColumnCount_,
            stringDataSize,
            [&] (TMutableUnversionedRow row) {
                fillRow(row);
                Evaluator_->EvaluateKeys(row, rowBuffer, /*preserveColumnsIds*/ false);
            });
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPayloadConverterCache
    : public IPayloadConverterCache
{
public:
    explicit TPayloadConverterCache(IColumnEvaluatorCachePtr evaluatorCache)
        : EvaluatorCache_(std::move(evaluatorCache))
    { }

    const TIntrusivePtr<TPayloadConverter>& GetImpl(
        const TTableSchemaPtr& sourceSchema,
        const TTableSchemaPtr& targetSchema,
        bool enableMessageMeta)
    {
        auto& cache = enableMessageMeta ? GroupByCache_ : Cache_;
        auto key = std::pair(sourceSchema.Get(), targetSchema.Get());
        const auto& entry = cache->FindOrInsert(key, [&] {
            TMessageMetaColumnIndices messageMetaColumnIndices;
            TColumnEvaluatorPtr evaluator;
            if (targetSchema->HasComputedColumns()) {
                THROW_ERROR_EXCEPTION_UNLESS(EvaluatorCache_,
                    "Cannot convert to schema %v with computed columns: no column evaluator is available",
                    *targetSchema);

                if (enableMessageMeta) {
                    auto [schema, indices] = BuildGroupByEvaluationSchema(targetSchema);
                    evaluator = EvaluatorCache_->Find(schema);
                    messageMetaColumnIndices = std::move(indices);
                } else {
                    evaluator = EvaluatorCache_->Find(targetSchema);
                }
            }

            return TCacheEntry{
                New<TPayloadConverter>(
                    sourceSchema,
                    targetSchema,
                    std::move(messageMetaColumnIndices),
                    std::move(evaluator)),
                sourceSchema,
                targetSchema,
            };
        });
        return entry.Converter;
    }

    IPayloadConverterPtr Get(
        const TTableSchemaPtr& sourceSchema,
        const TTableSchemaPtr& targetSchema) override
    {
        return GetImpl(sourceSchema, targetSchema, /*enableMessageMeta*/ false);
    }

    TCompactUnversionedOwningRow Convert(
        const TCompactUnversionedOwningRow& row,
        const TTableSchemaPtr& sourceSchema,
        const TTableSchemaPtr& targetSchema) override
    {
        return GetImpl(sourceSchema, targetSchema, /*enableMessageMeta*/ false)
            ->Convert(row);
    }

    TKey ComputeGroupingKey(
        const TMessage& message,
        const TTableSchemaPtr& groupBySchema) override
    {
        const auto& sourceSchema = message.PayloadSchema;
        if (sourceSchema == groupBySchema && !groupBySchema->HasComputedColumns()) {
            return TKey(message.Payload.Underlying());
        }

        return GetImpl(sourceSchema, groupBySchema, /*enableMessageMeta*/ true)
            ->ComputeGroupingKey(message);
    }

private:
    using TSchemaPair = std::pair<const TTableSchema*, const TTableSchema*>;

    // Holds the converter and keeps the schema pointers alive.
    struct TCacheEntry
    {
        TIntrusivePtr<TPayloadConverter> Converter;
        TTableSchemaPtr SourceSchema;
        TTableSchemaPtr TargetSchema;
    };

    const IColumnEvaluatorCachePtr EvaluatorCache_;

    std::unique_ptr<TInsertOnlyConcurrentCache<TSchemaPair, TCacheEntry>> Cache_ =
        std::make_unique<TInsertOnlyConcurrentCache<TSchemaPair, TCacheEntry>>();

    std::unique_ptr<TInsertOnlyConcurrentCache<TSchemaPair, TCacheEntry>> GroupByCache_ =
        std::make_unique<TInsertOnlyConcurrentCache<TSchemaPair, TCacheEntry>>();
};

DEFINE_REFCOUNTED_TYPE(TPayloadConverter)
DEFINE_REFCOUNTED_TYPE(TPayloadConverterCache)

////////////////////////////////////////////////////////////////////////////////

IPayloadConverterCachePtr CreatePayloadConverterCache(
    IColumnEvaluatorCachePtr evaluatorCache)
{
    return New<TPayloadConverterCache>(std::move(evaluatorCache));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
