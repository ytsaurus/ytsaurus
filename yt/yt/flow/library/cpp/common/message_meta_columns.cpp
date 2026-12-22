#include "message_meta_columns.h"

#include "message.h"

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/library/query/base/ast_visitors.h>
#include <yt/yt/library/query/base/query_preparer.h>

#include <algorithm>
#include <array>
#include <string_view>

namespace NYT::NFlow {

using namespace NTableClient;
using namespace NQueryClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TMessageMetaColumnDescriptor
{
    std::string_view Name;
    EValueType Type;
    TUnversionedValue (*MakeValue)(const TMessageMeta&, int);
};

constexpr auto MessageMetaColumnSchemas = std::to_array<TMessageMetaColumnDescriptor>({
    {
        .Name = "$message_id",
        .Type = EValueType::String,
        .MakeValue = [] (const TMessageMeta& meta, int columnId) {
            return MakeUnversionedStringValue(meta.MessageId.Underlying(), columnId);
        },
    },
    {
        .Name = "$stream_id",
        .Type = EValueType::String,
        .MakeValue = [] (const TMessageMeta& meta, int columnId) {
            return MakeUnversionedStringValue(meta.StreamId.Underlying(), columnId);
        },
    },
    {
        .Name = "$system_timestamp",
        .Type = EValueType::Uint64,
        .MakeValue = [] (const TMessageMeta& meta, int columnId) {
            return MakeUnversionedUint64Value(
                meta.SystemTimestamp.Underlying(),
                columnId);
        },
    },
    {
        .Name = "$event_timestamp",
        .Type = EValueType::Uint64,
        .MakeValue = [] (const TMessageMeta& meta, int columnId) {
            return MakeUnversionedUint64Value(meta.EventTimestamp.Underlying(), columnId);
        },
    },
    {
        .Name = "$alignment_timestamp",
        .Type = EValueType::Uint64,
        .MakeValue = [] (const TMessageMeta& meta, int columnId) {
            return MakeUnversionedUint64Value(
                meta.AlignmentTimestamp.Underlying(),
                columnId);
        },
    },
});

class TExpressionColumnReferenceCollector
    : public NAst::TAstVisitor<TExpressionColumnReferenceCollector>
{
public:
    explicit TExpressionColumnReferenceCollector(TColumnSet* references)
        : References_(references)
    { }

    void OnReference(NAst::TReferenceExpressionPtr expression)
    {
        References_->insert(expression->Reference.ColumnName);
        Visit(expression->Reference.CompositeTypeAccessor.DictOrListItemAccessor);
    }

    void OnAlias(NAst::TAliasExpressionPtr expression)
    {
        Visit(expression->Expression);
    }

private:
    TColumnSet* const References_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsMessageMetaColumnName(TStringBuf name)
{
    return std::ranges::any_of(MessageMetaColumnSchemas, [name] (const auto& column) {
        return name == TStringBuf(column.Name);
    });
}

void ValidateNoMessageMetaColumns(const TTableSchema& schema)
{
    constexpr TStringBuf ErrorFormat =
        "Column %Qv is reserved for message metadata "
        "and may only be referenced in expressions";

    for (const auto& column : schema.Columns()) {
        if (IsMessageMetaColumnName(column.Name())) {
            THROW_ERROR_EXCEPTION(ErrorFormat,
                column.Name());
        }
    }
}

void CollectExpressionColumnReferences(
    const TParsedSource& expression,
    TColumnSet* references)
{
    auto root = std::get<NAst::TExpressionPtr>(expression.AstHead.Ast);
    TExpressionColumnReferenceCollector(references).Visit(root);
}

TMessageMetaColumnIndices GetMessageMetaColumnIndices(const TColumnSet& references)
{
    TMessageMetaColumnIndices indices;

    for (int index = 0; index < std::ssize(MessageMetaColumnSchemas); ++index) {
        if (references.contains(std::string(MessageMetaColumnSchemas[index].Name))) {
            indices.push_back(index);
        }
    }

    return indices;
}

TMessageMetaColumnIndices GetMessageMetaColumnIndices(const TParsedSource& expression)
{
    TColumnSet references;
    CollectExpressionColumnReferences(expression, &references);
    return GetMessageMetaColumnIndices(references);
}

void AppendMessageMetaColumnSchemas(
    const TMessageMetaColumnIndices& indices,
    std::vector<TColumnSchema>* columns)
{
    for (int index : indices) {
        const auto& column = MessageMetaColumnSchemas[index];
        columns->emplace_back(std::string(column.Name), column.Type);
    }
}

void FillMessageMetaColumnValues(
    const TMessageMeta& meta,
    const TMessageMetaColumnIndices& indices,
    TUnversionedValue* values,
    int columnOffset)
{
    for (int index : indices) {
        const auto& column = MessageMetaColumnSchemas[index];
        values[columnOffset] = column.MakeValue(meta, columnOffset);
        ++columnOffset;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
