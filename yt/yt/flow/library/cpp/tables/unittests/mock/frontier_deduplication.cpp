#include "frontier_deduplication.h"

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

void TInMemoryFrontierDeduplicationTable::Reconfigure(TDynamicTableRequestSpecPtr /*dynamicSpec*/)
{ }

TFuture<std::optional<TInMemoryFrontierDeduplicationTable::TStateRow>> TInMemoryFrontierDeduplicationTable::LookupState(
    TPartitionId partitionId)
{
    return MakeFuture(FindState(partitionId));
}

TFuture<std::vector<TInMemoryFrontierDeduplicationTable::TStateRow>> TInMemoryFrontierDeduplicationTable::LookupParents(
    std::vector<TPartitionId> partitionIds)
{
    ++ParentLookupCount_;
    ParentKeyCount_ += std::ssize(partitionIds);
    std::vector<TStateRow> rows;
    for (const auto& partitionId : partitionIds) {
        if (auto it = States_.find(partitionId); it != States_.end()) {
            rows.push_back(it->second);
            rows.back().References.reset();
        }
    }
    return MakeFuture(std::move(rows));
}

TFuture<std::vector<TInMemoryFrontierDeduplicationTable::TRangeRow>> TInMemoryFrontierDeduplicationTable::ReadRanges(
    TComputationId computationId)
{
    ++ReadRangesCount_;
    std::vector<TRangeRow> rows;
    for (const auto& [key, row] : Ranges_) {
        if (key.first == computationId) {
            rows.push_back(row);
        }
    }
    return MakeFuture(std::move(rows));
}

void TInMemoryFrontierDeduplicationTable::WriteState(
    NApi::IDynamicTableTransactionPtr /*transaction*/,
    const TStateRow& row)
{
    Staged_.push_back([this, row = row] () mutable {
        auto& current = States_[row.PartitionId];
        if (!row.References) {
            row.References = std::move(current.References);
        }
        current = std::move(row);
        ++StateWriteCount_;
    });
}

void TInMemoryFrontierDeduplicationTable::WriteRange(
    NApi::IDynamicTableTransactionPtr /*transaction*/,
    const TComputationId& computationId,
    const TRangeRow& row)
{
    Staged_.push_back([this, computationId, row] {
        Ranges_[std::pair(computationId, row.PartitionId)] = row;
    });
}

void TInMemoryFrontierDeduplicationTable::Delete(
    NApi::IDynamicTableTransactionPtr /*transaction*/,
    const TComputationId& computationId,
    const std::vector<TPartitionId>& partitionIds)
{
    Staged_.push_back([this, computationId, partitionIds] {
        for (const auto& partitionId : partitionIds) {
            States_.erase(partitionId);
            Ranges_.erase(std::pair(computationId, partitionId));
        }
    });
}

void TInMemoryFrontierDeduplicationTable::CommitStaged()
{
    for (const auto& mutation : std::exchange(Staged_, {})) {
        mutation();
    }
}

void TInMemoryFrontierDeduplicationTable::AbortStaged()
{
    Staged_.clear();
}

std::optional<TInMemoryFrontierDeduplicationTable::TStateRow> TInMemoryFrontierDeduplicationTable::FindState(
    TPartitionId partitionId) const
{
    auto it = States_.find(partitionId);
    return it == States_.end() ? std::nullopt : std::optional(it->second);
}

bool TInMemoryFrontierDeduplicationTable::HasRange(const TComputationId& computationId, TPartitionId partitionId) const
{
    return Ranges_.contains(std::pair(computationId, partitionId));
}

i64 TInMemoryFrontierDeduplicationTable::GetStateWriteCount() const
{
    return StateWriteCount_;
}

i64 TInMemoryFrontierDeduplicationTable::GetReadRangesCount() const
{
    return ReadRangesCount_;
}

i64 TInMemoryFrontierDeduplicationTable::GetParentLookupCount() const
{
    return ParentLookupCount_;
}

i64 TInMemoryFrontierDeduplicationTable::GetParentKeyCount() const
{
    return ParentKeyCount_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
