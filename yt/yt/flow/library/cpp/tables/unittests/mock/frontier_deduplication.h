#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/tables/frontier_deduplication.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

//! In-memory frontier deduplication tables for unit tests. Mutations are staged until #CommitStaged(),
//! which emulates the epoch transaction; transactions passed to the mutating methods are ignored.
class TInMemoryFrontierDeduplicationTable
    : public IFrontierDeduplicationTable
{
public:
    void Reconfigure(TDynamicTableRequestSpecPtr dynamicSpec) override;

    TFuture<std::optional<TStateRow>> LookupState(TPartitionId partitionId) override;
    TFuture<std::vector<TStateRow>> LookupParents(std::vector<TPartitionId> partitionIds) override;
    TFuture<std::vector<TRangeRow>> ReadRanges(TComputationId computationId) override;

    void WriteState(NApi::IDynamicTableTransactionPtr transaction, const TStateRow& row) override;
    void WriteRange(
        NApi::IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const TRangeRow& row) override;
    void Delete(
        NApi::IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const std::vector<TPartitionId>& partitionIds) override;

    void CommitStaged();
    void AbortStaged();

    std::optional<TStateRow> FindState(TPartitionId partitionId) const;
    bool HasRange(const TComputationId& computationId, TPartitionId partitionId) const;
    i64 GetStateWriteCount() const;
    i64 GetReadRangesCount() const;
    i64 GetParentLookupCount() const;
    i64 GetParentKeyCount() const;

private:
    THashMap<TPartitionId, TStateRow> States_;
    THashMap<std::pair<TComputationId, TPartitionId>, TRangeRow> Ranges_;
    std::vector<std::function<void()>> Staged_;
    i64 StateWriteCount_ = 0;
    i64 ReadRangesCount_ = 0;
    i64 ParentLookupCount_ = 0;
    i64 ParentKeyCount_ = 0;
};

DEFINE_REFCOUNTED_TYPE(TInMemoryFrontierDeduplicationTable);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
