#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/key.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/compression/public.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

std::optional<NYson::TYsonString> SerializeFrontierBound(const std::optional<TKey>& key);

//! Per-partition frontier deduplication state (table frontier_deduplication) and the key ranges of
//! the partitions that own such rows (table frontier_deduplication_ranges).
struct IFrontierDeduplicationTable
    : public virtual TRefCounted
{
    struct TStateRow
    {
        TPartitionId PartitionId;
        TSystemTimestamp MaxSystemTimestamp;
        TSystemTimestamp GcWatermark;
        NCompression::ECodec StateCodec{};
        std::string State;
        //! Omitted on parent reads and unchanged updates. Empty bytes clear the references.
        std::optional<std::string> References;
    };

    //! Absent bounds are unbounded.
    struct TRangeRow
    {
        TPartitionId PartitionId;
        std::optional<TKey> LowerKey;
        std::optional<TKey> UpperKey;
    };

    virtual void Reconfigure(TDynamicTableRequestSpecPtr dynamicSpec) = 0;

    virtual TFuture<std::optional<TStateRow>> LookupState(TPartitionId partitionId) = 0;
    //! Returns the parent rows found, in no particular order, without their references.
    virtual TFuture<std::vector<TStateRow>> LookupParents(std::vector<TPartitionId> partitionIds) = 0;

    virtual TFuture<std::vector<TRangeRow>> ReadRanges(TComputationId computationId) = 0;

    virtual void WriteState(NApi::IDynamicTableTransactionPtr transaction, const TStateRow& row) = 0;

    virtual void WriteRange(
        NApi::IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const TRangeRow& row) = 0;

    //! Deletes both the state row and the range row of every partition.
    virtual void Delete(
        NApi::IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const std::vector<TPartitionId>& partitionIds) = 0;
};

DEFINE_REFCOUNTED_TYPE(IFrontierDeduplicationTable);

////////////////////////////////////////////////////////////////////////////////

IFrontierDeduplicationTablePtr CreateFrontierDeduplicationTable(
    TContextPtr context,
    TDynamicTableRequestSpecPtr dynamicSpec);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
