#pragma once

#include "private.h"

#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/client/table_client/comparator.h>

#include <yt/yt/client/ypath/public.h>

#include <yt/yt/core/logging/public.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

struct TTable
    : public TRefCounted
    , public NChunkClient::TUserObject
{
    NObjectClient::TObjectId SchemaId;
    NTableClient::TTableSchemaPtr Schema;
    NTableClient::TComparator Comparator;
    //! Operand index according to JOIN clause (if any):
    //! - SELECT * FROM AAA: AAA.TableIndex = 0.
    //! - SELECT * FROM AAA JOIN BBB: AAA.TableIndex = 0, BBB.TableIndex = 1.
    //! If operand consists of several tables (like in concat* case), all of them share
    //! same operand index.
    //! NB: Currently, CH handles multi-JOIN as a left-associative sequence of two-operand joins.
    //! In particular,
    //! - SELECT * FROM AAA JOIN BBB JOIN CCC is actually (SELECT * FROM AAA JOIN BBB) JOIN CCC.
    //! Thus, OperandIndex is always 0 or 1.
    int OperandIndex = 0;
    bool Dynamic = false;
    //! Allow to read data not only from a persistent storage, but also from a RAM-accumulated buffer not yet flushed.
    bool EnableDynamicStoreRead = false;
    bool IsPartitioned = false;
    //! Total row count in the table from row_count attribute. Make sense only for static tables.
    std::optional<i64> RowCount;
    //! Revision of the table's chunk merger info, bumped by master every time
    //! ChunkMerger replaces the table's chunk list. Used to proactively detect
    //! chunk spec cache staleness caused by chunk merging (which does not bump
    //! #ContentRevision).
    i64 ChunkMergerRevision = 0;

    //! Only for dynamic tables.
    NTabletClient::TTableMountInfoPtr TableMountInfo;

    TTable(NYPath::TRichYPath path, const NYTree::IAttributeDictionaryPtr& attributes);

    bool IsSortedDynamic() const;
    bool IsOrderedDynamic() const;
    TError CheckDynamicStoreRead() const;
};

void FormatValue(TStringBuilderBase* builder, const TTablePtr& table, TStringBuf spec);

void ValidateTablePathForModification(const NYPath::TRichYPath& path);

////////////////////////////////////////////////////////////////////////////////

// Fetches tables for given paths.
//
// * `skipUnsuitableNodes` helps to skip all non-table items and tables that cannot be read
//   (for example, dyntable with disabled dynamic store read while expected).
// * `ignoreFetchErrors` helps to ignore errors that may occur during fetch.
// Otherwise both cases will be considered errors and will be thrown.
std::vector<TTablePtr> FetchTables(
    TQueryContext* queryContext,
    const std::vector<NYPath::TRichYPath>& richPaths,
    bool skipUnsuitableNodes,
    bool ignoreFetchErrors,
    bool enableDynamicStoreRead,
    NLogging::TLogger logger);

std::vector<TTablePtr> FetchTablesSoft(
    TQueryContext* queryContext,
    const std::vector<NYPath::TRichYPath>& richPaths,
    bool skipUnsuitableNodes,
    bool enableDynamicStoreRead,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
