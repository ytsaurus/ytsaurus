#pragma once

#include "public.h"

#include <yt/yt/client/table_client/row_base.h>

#include <yt/yt/library/query/base/public.h>

#include <vector>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

using TMessageMetaColumnIndices = std::vector<int>;

bool IsMessageMetaColumnName(TStringBuf name);
void ValidateNoMessageMetaColumns(const NTableClient::TTableSchema& schema);

void CollectExpressionColumnReferences(
    const NQueryClient::TParsedSource& expression,
    NQueryClient::TColumnSet* references);

TMessageMetaColumnIndices GetMessageMetaColumnIndices(
    const NQueryClient::TColumnSet& references);
TMessageMetaColumnIndices GetMessageMetaColumnIndices(
    const NQueryClient::TParsedSource& expression);

void AppendMessageMetaColumnSchemas(
    const TMessageMetaColumnIndices& indices,
    std::vector<NTableClient::TColumnSchema>* columns);

//! Writes the selected metadata columns into |values| starting at |columnOffset|.
void FillMessageMetaColumnValues(
    const TMessageMeta& meta,
    const TMessageMetaColumnIndices& indices,
    NTableClient::TUnversionedValue* values,
    int columnOffset);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
