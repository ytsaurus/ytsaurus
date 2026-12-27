#include "frontier_deduplication_store.h"

#include "paged_timer_store.h"

#include <yt/yt/flow/library/cpp/computation/stores/proto/frontier_deduplication.pb.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/tables/frontier_deduplication.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/generic/algorithm.h>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NYson;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int StateFormatVersion = 2;

struct TEntry
{
    TMessageId Frontier;
    TSystemTimestamp MaxSystemTimestamp;
};

using TSourceEntries = THashMap<TSourceId, TEntry>;
using TStreamEntries = THashMap<TStreamId, TSourceEntries>;

//! Entries of a retired partition; they apply only to messages with keys in |Range|.
struct TInheritedRange
{
    TPartitionId PartitionId;
    TKeyRange Range;
    TStreamEntries Entries;
    //! Only the owner retains the timestamp for delayed deletion.
    std::optional<TSystemTimestamp> OwnedMaxSystemTimestamp;
};

//! A retired row whose lower bound lies in this partition's range, so this partition deletes it.
struct TPredecessor
{
    TPartitionId PartitionId;
    TSystemTimestamp MaxSystemTimestamp;
};

struct TState
{
    //! Valid on the whole partition range.
    TStreamEntries Own;
    std::vector<TInheritedRange> Inherited;
    std::vector<TPredecessor> PendingDeletion;
    //! Maximum over every entry ever committed to the row; never decreases.
    TSystemTimestamp MaxSystemTimestamp = ZeroSystemTimestamp;
};

i64 CountEntries(const TStreamEntries& entries)
{
    i64 count = 0;
    for (const auto& [_, sources] : entries) {
        count += std::ssize(sources);
    }
    return count;
}

const TEntry* FindEntry(const TStreamEntries& entries, const TStreamId& streamId, TSourceId sourceId)
{
    auto streamIt = entries.find(streamId);
    if (streamIt == entries.end()) {
        return nullptr;
    }

    auto sourceIt = streamIt->second.find(sourceId);
    return sourceIt == streamIt->second.end() ? nullptr : &sourceIt->second;
}

//! Drops the entries whose messages are all older than |watermark|.
void DropStaleEntries(TStreamEntries* entries, TSystemTimestamp watermark)
{
    for (auto streamIt = entries->begin(); streamIt != entries->end();) {
        auto& sources = streamIt->second;
        for (auto sourceIt = sources.begin(); sourceIt != sources.end();) {
            if (sourceIt->second.MaxSystemTimestamp < watermark) {
                sources.erase(sourceIt++);
            } else {
                ++sourceIt;
            }
        }

        if (sources.empty()) {
            entries->erase(streamIt++);
        } else {
            ++streamIt;
        }
    }
}

bool HasStaleEntries(const TStreamEntries& entries, TSystemTimestamp watermark)
{
    for (const auto& [_, sources] : entries) {
        for (const auto& [_, entry] : sources) {
            if (entry.MaxSystemTimestamp < watermark) {
                return true;
            }
        }
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////

void AppendEntriesToProto(
    google::protobuf::RepeatedPtrField<NProto::TFrontierDeduplicationEntry>* protoEntries,
    const TStreamEntries& entries)
{
    // Sorted, so that repeated stream names and source prefixes compress well.
    std::vector<std::tuple<const TStreamId*, TSourceId, const TEntry*>> sorted;
    for (const auto& [streamId, sources] : entries) {
        for (const auto& [sourceId, entry] : sources) {
            sorted.emplace_back(&streamId, sourceId, &entry);
        }
    }
    std::sort(sorted.begin(), sorted.end(), [] (const auto& lhs, const auto& rhs) {
        return std::tie(*std::get<0>(lhs), std::get<1>(lhs)) < std::tie(*std::get<0>(rhs), std::get<1>(rhs));
    });
    protoEntries->Reserve(std::ssize(sorted));
    for (const auto& [streamId, sourceId, entry] : sorted) {
        auto stream = streamId->Underlying();
        auto frontier = entry->Frontier.Underlying();
        auto* protoEntry = protoEntries->Add();
        protoEntry->set_stream_id(stream.data(), stream.size());
        ToProto(protoEntry->mutable_source_id(), sourceId.Underlying());
        protoEntry->set_frontier(frontier.data(), frontier.size());
        protoEntry->set_max_system_timestamp(entry->MaxSystemTimestamp.Underlying());
    }
}

TStreamEntries BuildEntriesFromProto(const google::protobuf::RepeatedPtrField<NProto::TFrontierDeduplicationEntry>& protoEntries)
{
    TStreamEntries entries;
    for (const auto& protoEntry : protoEntries) {
        entries[TStreamId(protoEntry.stream_id())][TSourceId(FromProto<TGuid>(protoEntry.source_id()))] = TEntry{
            .Frontier = TMessageId(protoEntry.frontier()),
            .MaxSystemTimestamp = TSystemTimestamp(protoEntry.max_system_timestamp()),
        };
    }
    return entries;
}

std::string SerializeState(const TStreamEntries& own, const TKeyRange& range, NCompression::ECodec codec)
{
    NProto::TFrontierDeduplicationState protoState;
    protoState.set_format_version(StateFormatVersion);
    AppendEntriesToProto(protoState.mutable_own(), own);
    if (auto lowerKey = NTables::SerializeFrontierBound(range.Lower)) {
        protoState.set_lower_key(lowerKey->ToString());
    }
    if (auto upperKey = NTables::SerializeFrontierBound(range.Upper)) {
        protoState.set_upper_key(upperKey->ToString());
    }
    auto serialized = SerializeProtoToRefWithCompression(protoState, codec);
    return std::string(serialized.Begin(), serialized.End());
}

NProto::TFrontierDeduplicationState DeserializeState(const NTables::IFrontierDeduplicationTable::TStateRow& row)
{
    NProto::TFrontierDeduplicationState protoState;
    DeserializeProtoWithCompression(&protoState, TRef::FromString(row.State), row.StateCodec);
    THROW_ERROR_EXCEPTION_UNLESS(
        protoState.has_format_version() && protoState.format_version() == StateFormatVersion,
        "Unsupported frontier deduplication state format version %v",
        protoState.format_version());
    return protoState;
}

std::string SerializeReferences(const TState& state)
{
    NProto::TFrontierDeduplicationReferences references;
    for (const auto& inherited : state.Inherited) {
        ToProto(inherited.OwnedMaxSystemTimestamp ? references.add_owned() : references.add_shared(), inherited.PartitionId.Underlying());
    }
    for (const auto& predecessor : state.PendingDeletion) {
        auto* protoPredecessor = references.add_pending_deletion();
        ToProto(protoPredecessor->mutable_partition_id(), predecessor.PartitionId.Underlying());
        protoPredecessor->set_max_system_timestamp(predecessor.MaxSystemTimestamp.Underlying());
    }
    return std::string(SerializeProtoToString(references));
}

NProto::TFrontierDeduplicationReferences DeserializeReferences(const NTables::IFrontierDeduplicationTable::TStateRow& row)
{
    THROW_ERROR_EXCEPTION_UNLESS(
        row.References,
        "Missing frontier references for partition %v",
        row.PartitionId);
    NProto::TFrontierDeduplicationReferences references;
    DeserializeProto(&references, TRef::FromString(*row.References));
    return references;
}

TKeyRange GetRowRange(const NTables::IFrontierDeduplicationTable::TRangeRow& row)
{
    return {
        .Lower = row.LowerKey.value_or(MinKey()),
        .Upper = row.UpperKey.value_or(MaxKey()),
    };
}

std::optional<TKeyRange> Intersect(const TKeyRange& lhs, const TKeyRange& rhs)
{
    TKeyRange result{
        .Lower = std::max(lhs.Lower, rhs.Lower),
        .Upper = std::min(lhs.Upper, rhs.Upper),
    };
    if (!(result.Lower < result.Upper)) {
        return std::nullopt;
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM_WITH_UNDERLYING_TYPE(EVerdict, ui8,
    (None)
    (New)
    (Duplicate)
);

////////////////////////////////////////////////////////////////////////////////

class TFrontierDeduplicationStore
    : public IInputStore
{
public:
    TFrontierDeduplicationStore(
        TInputStoreContextPtr context,
        TDynamicInputStoreSpecPtr dynamicSpec,
        IInputStorePtr inputMessagesStore)
        : Context_(std::move(context))
        , DynamicSpec_(std::move(dynamicSpec))
        , InputMessagesStore_(std::move(inputMessagesStore))
        , Mode_(Context_->InputDeduplication)
        , Table_(Context_->FrontierDeduplicationTable)
        , Logger(Context_->Logger)
        , EntriesGauge_(GetProfiler().Gauge("/entries"))
        , InheritedRangesGauge_(GetProfiler().Gauge("/inherited_ranges"))
        , StateBytesGauge_(GetProfiler().Gauge("/state_bytes"))
        , ReferencesBytesGauge_(GetProfiler().Gauge("/references_bytes"))
        , FallbackStreamsGauge_(GetProfiler().Gauge("/fallback_streams"))
        , FilteredCounter_(GetProfiler().Counter("/filtered"))
        , OrderViolationsCounter_(GetProfiler().Counter("/order_violations"))
        , MissingSourceCounter_(GetProfiler().Counter("/missing_source"))
        , ShadowWouldLoseCounter_(GetProfiler().Counter("/shadow_would_lose"))
        , ShadowWouldDuplicateCounter_(GetProfiler().Counter("/shadow_would_duplicate"))
        , PredecessorsGauge_(GetProfiler().Gauge("/predecessors"))
        , RowsWrittenCounter_(GetProfiler().Counter("/rows_written"))
        , RowsDeletedCounter_(GetProfiler().Counter("/rows_deleted"))
        , InitScanRowsCounter_(GetProfiler().Counter("/init_scan_rows"))
    {
        YT_VERIFY(Table_);
        YT_VERIFY(Mode_ != EInputDeduplication::InputMessages);

        for (const auto& streamId : Context_->FrontierDeduplicationInputStreamIds) {
            YT_VERIFY(Context_->InputStreamIds.contains(streamId));
        }
        FallbackStreamsGauge_.Update(
            std::ssize(Context_->InputStreamIds) - std::ssize(Context_->FrontierDeduplicationInputStreamIds));
    }

    void Reconfigure(TDynamicInputStoreSpecPtr dynamicSpec) override
    {
        InputMessagesStore_->Reconfigure(dynamicSpec);
        Table_->Reconfigure(dynamicSpec->TableRequest);
        DynamicSpec_ = std::move(dynamicSpec);
    }

    void AdvanceSystemWatermark(TSystemTimestamp systemWatermark) override
    {
        InputMessagesStore_->AdvanceSystemWatermark(systemWatermark);
        // The filter follows the live watermark, so a regression yields duplicates; GC follows the
        // maximum seen, so state once dropped is never needed again.
        GcWatermark_ = std::max(GcWatermark_, systemWatermark);
    }

    TSystemTimestamp GetSystemWatermark() const override
    {
        return InputMessagesStore_->GetSystemWatermark();
    }

    TFilterResult Filter(const std::vector<TInputMessageConstPtr>& messages, bool checkState) override
    {
        if (!checkState) {
            return InputMessagesStore_->Filter(messages, checkState);
        }

        const auto systemWatermark = GetSystemWatermark();
        // Verdicts of the frontiers; consulted only for eligible messages with a source.
        std::vector<EVerdict> verdicts(messages.size(), EVerdict::None);
        i64 missingSourceCount = 0;
        i64 duplicateCount = 0;
        for (int index = 0; index < std::ssize(messages); ++index) {
            const auto& message = messages[index];
            if (message->SystemTimestamp < systemWatermark ||
                !Context_->FrontierDeduplicationInputStreamIds.contains(message->StreamId))
            {
                continue;
            }
            const auto sourceId = message->GetSourceId();
            if (!sourceId) {
                ++missingSourceCount;
                continue;
            }
            if (IsDuplicate(*message, *sourceId, systemWatermark)) {
                verdicts[index] = EVerdict::Duplicate;
                ++duplicateCount;
            } else if (Mode_ != EInputDeduplication::FrontierFallback) {
                verdicts[index] = EVerdict::New;
            }
        }

        // A frozen frontier can prove a duplicate, but a miss still needs an input_messages lookup.
        const bool enforcing = Mode_ != EInputDeduplication::FrontierShadow;
        std::vector<TInputMessageConstPtr> inputMessagesStoreMessages;
        if (enforcing) {
            inputMessagesStoreMessages.reserve(messages.size());
            for (int index = 0; index < std::ssize(messages); ++index) {
                if (verdicts[index] == EVerdict::None) {
                    inputMessagesStoreMessages.push_back(messages[index]);
                }
            }
        }
        const auto inputMessagesResult = InputMessagesStore_->Filter(
            enforcing ? inputMessagesStoreMessages : messages,
            checkState);

        // The input_messages store keeps the relative order of the unprocessed messages.
        TFilterResult result;
        result.Unprocessed.reserve(messages.size());
        i64 wouldLoseCount = 0;
        i64 wouldDuplicateCount = 0;
        int unprocessedIndex = 0;
        for (int index = 0; index < std::ssize(messages); ++index) {
            const auto& message = messages[index];
            const auto verdict = verdicts[index];
            bool unprocessed = false;
            if (!enforcing || verdict == EVerdict::None) {
                unprocessed = unprocessedIndex < std::ssize(inputMessagesResult.Unprocessed) &&
                    inputMessagesResult.Unprocessed[unprocessedIndex] == message;
                if (unprocessed) {
                    ++unprocessedIndex;
                }
            }
            if (enforcing && verdict != EVerdict::None) {
                unprocessed = verdict == EVerdict::New;
                YT_TLOG_DEBUG_UNLESS(unprocessed, "MessageLifeCycle.PartitionStore: filtered by frontier")
                    .With("MessageId", message->MessageId)
                    .With("StreamId", message->StreamId);
            } else if (verdict == EVerdict::Duplicate && unprocessed) {
                ++wouldLoseCount;
                YT_TLOG_WARNING("Frontier deduplication would drop an unprocessed message")
                    .With("MessageId", message->MessageId)
                    .With("StreamId", message->StreamId)
                    .With("SourceId", *message->GetSourceId())
                    .With("SystemTimestamp", message->SystemTimestamp);
            } else if (verdict == EVerdict::New && !unprocessed) {
                ++wouldDuplicateCount;
            }
            (unprocessed ? result.Unprocessed : result.Processed).push_back(message);
        }
        YT_VERIFY(unprocessedIndex == std::ssize(inputMessagesResult.Unprocessed));

        YT_TLOG_WARNING_IF(missingSourceCount > 0, "Messages of frontier deduplicated streams have no source")
            .With("Count", missingSourceCount);

        MissingSourceCounter_.Increment(missingSourceCount);
        FilteredCounter_.Increment(duplicateCount);
        ShadowWouldLoseCounter_.Increment(wouldLoseCount);
        ShadowWouldDuplicateCounter_.Increment(wouldDuplicateCount);
        return result;
    }

    void Register(const std::vector<TInputMessageConstPtr>& messages) override
    {
        if (Mode_ == EInputDeduplication::FrontierFallback) {
            InputMessagesStore_->Register(messages);
            return;
        }

        std::vector<TInputMessageConstPtr> inputMessagesStoreMessages;
        i64 orderViolationCount = 0;
        for (const auto& message : messages) {
            const auto sourceId = Context_->FrontierDeduplicationInputStreamIds.contains(message->StreamId)
                ? message->GetSourceId()
                : std::nullopt;
            if (Mode_ == EInputDeduplication::FrontierShadow || !sourceId) {
                inputMessagesStoreMessages.push_back(message);
            }
            if (!sourceId) {
                continue;
            }
            TEntry newEntry{
                .Frontier = message->MessageId,
                .MaxSystemTimestamp = message->SystemTimestamp,
            };
            auto [it, inserted] = Pending_[message->StreamId].emplace(*sourceId, std::move(newEntry));
            if (inserted) {
                continue;
            }
            auto& entry = it->second;
            if (message->MessageId <= entry.Frontier) {
                ++orderViolationCount;
                YT_TLOG_WARNING("Unprocessed message of a source is not newer than its previous one in the batch")
                    .With("MessageId", message->MessageId)
                    .With("PreviousMessageId", entry.Frontier)
                    .With("StreamId", message->StreamId)
                    .With("SourceId", *sourceId);
            } else {
                entry.Frontier = message->MessageId;
            }
            entry.MaxSystemTimestamp = std::max(entry.MaxSystemTimestamp, message->SystemTimestamp);
        }
        OrderViolationsCounter_.Increment(orderViolationCount);
        InputMessagesStore_->Register(inputMessagesStoreMessages);
    }

    TFuture<void> Init() override
    {
        return BIND(&TFrontierDeduplicationStore::DoInit, MakeStrong(this))
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    void Sync(NApi::IDynamicTableTransactionPtr tx) override
    {
        InputMessagesStore_->Sync(tx);
        if (Mode_ == EInputDeduplication::FrontierFallback) {
            // Even the first write of inherited state after a merge can exceed the cell size limit.
            return;
        }

        NextState_.reset();

        // Most epochs change nothing; check that without copying the state.
        const auto delay = DynamicSpec_->RetiredFrontierDeduplicationDelay.Seconds();
        auto isPredecessorDue = [&] (const TPredecessor& predecessor) {
            return predecessor.MaxSystemTimestamp.Underlying() + delay < GcWatermark_.Underlying();
        };
        bool changed = !RowExists_ || ReferencesDirty_ ||
            !Pending_.empty() ||
            HasStaleEntries(Committed_.Own, GcWatermark_) ||
            AnyOf(Committed_.Inherited, [&] (const TInheritedRange& inherited) {
                return inherited.Entries.empty() || HasStaleEntries(inherited.Entries, GcWatermark_);
            }) ||
            AnyOf(Committed_.PendingDeletion, isPredecessorDue);
        if (!changed) {
            return;
        }

        auto pending = std::exchange(Pending_, {});
        auto next = Committed_;
        for (auto& [streamId, sources] : pending) {
            auto& nextSources = next.Own[streamId];
            for (auto& [sourceId, entry] : sources) {
                next.MaxSystemTimestamp = std::max(next.MaxSystemTimestamp, entry.MaxSystemTimestamp);
                auto [it, inserted] = nextSources.emplace(sourceId, entry);
                if (!inserted) {
                    it->second.Frontier = std::max(it->second.Frontier, entry.Frontier);
                    it->second.MaxSystemTimestamp = std::max(it->second.MaxSystemTimestamp, entry.MaxSystemTimestamp);
                }
            }
        }

        DropStaleEntries(&next.Own, GcWatermark_);
        for (auto& inherited : next.Inherited) {
            DropStaleEntries(&inherited.Entries, GcWatermark_);
            if (inherited.Entries.empty() && inherited.OwnedMaxSystemTimestamp) {
                next.PendingDeletion.push_back({inherited.PartitionId, *inherited.OwnedMaxSystemTimestamp});
            }
        }
        auto removed = std::erase_if(next.Inherited, [] (const TInheritedRange& inherited) {
            return inherited.Entries.empty();
        });

        // Every entry of a retired row is older than its newest one; the delay absorbs the lag between
        // the watermark this job has seen and the one other jobs still filter with.
        std::vector<TPartitionId> deletedPredecessorIds;
        std::erase_if(next.PendingDeletion, [&] (const TPredecessor& predecessor) {
            if (!isPredecessorDue(predecessor)) {
                return false;
            }
            deletedPredecessorIds.push_back(predecessor.PartitionId);
            return true;
        });

        const auto& partition = *Context_->Partition;
        NTables::IFrontierDeduplicationTable::TStateRow stateRow{
            .PartitionId = partition.PartitionId,
            .MaxSystemTimestamp = next.MaxSystemTimestamp,
            .GcWatermark = GcWatermark_,
            .StateCodec = DynamicSpec_->StateCodec,
            .State = SerializeState(next.Own, GetPartitionKeyRange(partition), DynamicSpec_->StateCodec),
        };
        NextReferencesBytes_ = ReferencesBytes_;
        if (!RowExists_ || ReferencesDirty_ || removed > 0 || !deletedPredecessorIds.empty()) {
            stateRow.References = SerializeReferences(next);
            NextReferencesBytes_ = std::ssize(*stateRow.References);
        }
        NextStateBytes_ = std::ssize(stateRow.State);
        Table_->WriteState(tx, stateRow);
        if (!RowExists_) {
            NTables::IFrontierDeduplicationTable::TRangeRow rangeRow{
                .PartitionId = partition.PartitionId,
                .LowerKey = partition.LowerKey,
                .UpperKey = partition.UpperKey,
            };
            Table_->WriteRange(tx, partition.ComputationId, rangeRow);
        }
        if (!deletedPredecessorIds.empty()) {
            YT_TLOG_INFO("Deleting retired frontier deduplication rows")
                .With("PartitionIds", deletedPredecessorIds)
                .With("GcWatermark", GcWatermark_);

            Table_->Delete(tx, partition.ComputationId, deletedPredecessorIds);
        }
        NextDeletedRowCount_ = std::ssize(deletedPredecessorIds);
        NextState_ = std::move(next);
    }

    void Commit() override
    {
        InputMessagesStore_->Commit();

        if (!NextState_) {
            return;
        }
        Committed_ = std::move(*NextState_);
        NextState_.reset();
        RowExists_ = true;
        StateBytes_ = NextStateBytes_;
        ReferencesBytes_ = NextReferencesBytes_;
        ReferencesDirty_ = false;
        RowsWrittenCounter_.Increment();
        RowsDeletedCounter_.Increment(NextDeletedRowCount_);
        UpdateGauges();
    }

private:
    const TInputStoreContextPtr Context_;
    TDynamicInputStoreSpecPtr DynamicSpec_;
    const IInputStorePtr InputMessagesStore_;
    const EInputDeduplication Mode_;
    const NTables::IFrontierDeduplicationTablePtr Table_;
    const NLogging::TLogger Logger;

    TState Committed_;
    //! Written by the last #Sync(); installed by #Commit().
    std::optional<TState> NextState_;
    //! Registered in the current epoch.
    TStreamEntries Pending_;
    TSystemTimestamp GcWatermark_ = ZeroSystemTimestamp;
    bool RowExists_ = false;
    bool ReferencesDirty_ = false;
    i64 ReferencesBytes_ = 0;
    i64 NextReferencesBytes_ = 0;
    i64 StateBytes_ = 0;
    i64 NextStateBytes_ = 0;
    i64 NextDeletedRowCount_ = 0;

    NProfiling::TGauge EntriesGauge_;
    NProfiling::TGauge InheritedRangesGauge_;
    NProfiling::TGauge StateBytesGauge_;
    NProfiling::TGauge ReferencesBytesGauge_;
    NProfiling::TGauge FallbackStreamsGauge_;
    NProfiling::TCounter FilteredCounter_;
    NProfiling::TCounter OrderViolationsCounter_;
    NProfiling::TCounter MissingSourceCounter_;
    NProfiling::TCounter ShadowWouldLoseCounter_;
    NProfiling::TCounter ShadowWouldDuplicateCounter_;
    NProfiling::TGauge PredecessorsGauge_;
    NProfiling::TCounter RowsWrittenCounter_;
    NProfiling::TCounter RowsDeletedCounter_;
    NProfiling::TCounter InitScanRowsCounter_;

    NProfiling::TProfiler GetProfiler() const
    {
        return Context_->Profiler.WithPrefix("/input_store/frontier_deduplication");
    }

    //! A committed message of the source is replayed with its system timestamp, so an entry vouches
    //! only for messages not newer than its newest one, and only while it is not older than the watermark.
    bool IsDuplicate(const TInputMessage& message, TSourceId sourceId, TSystemTimestamp systemWatermark) const
    {
        auto vouches = [&] (const TEntry* entry) {
            return entry &&
                entry->MaxSystemTimestamp >= systemWatermark &&
                message.SystemTimestamp <= entry->MaxSystemTimestamp &&
                message.MessageId <= entry->Frontier;
        };
        if (vouches(FindEntry(Committed_.Own, message.StreamId, sourceId))) {
            return true;
        }
        for (const auto& inherited : Committed_.Inherited) {
            if (inherited.Range.Contains(message.Key) &&
                vouches(FindEntry(inherited.Entries, message.StreamId, sourceId)))
            {
                return true;
            }
        }
        return false;
    }

    void DoInit()
    {
        const auto& partition = *Context_->Partition;
        auto row = WaitFor(Table_->LookupState(partition.PartitionId))
            .ValueOrThrow();
        std::vector<TPartitionId> parents;
        THashSet<TPartitionId> owned;
        if (row) {
            Committed_.Own = BuildEntriesFromProto(DeserializeState(*row).own());
            Committed_.MaxSystemTimestamp = row->MaxSystemTimestamp;
            GcWatermark_ = row->GcWatermark;
            auto references = DeserializeReferences(*row);
            for (const auto& protoParentId : references.owned()) {
                auto parentId = TPartitionId(FromProto<TGuid>(protoParentId));
                parents.push_back(parentId);
                owned.insert(parentId);
            }
            for (const auto& protoParentId : references.shared()) {
                parents.emplace_back(FromProto<TGuid>(protoParentId));
            }
            for (const auto& predecessor : references.pending_deletion()) {
                Committed_.PendingDeletion.push_back({
                    .PartitionId = TPartitionId(FromProto<TGuid>(predecessor.partition_id())),
                    .MaxSystemTimestamp = TSystemTimestamp(predecessor.max_system_timestamp()),
                });
            }
            StateBytes_ = std::ssize(row->State);
            ReferencesBytes_ = std::ssize(*row->References);
            RowExists_ = true;
        } else {
            const auto partitionRange = GetPartitionKeyRange(partition);
            auto ranges = WaitFor(Table_->ReadRanges(partition.ComputationId))
                .ValueOrThrow();
            InitScanRowsCounter_.Increment(std::ssize(ranges));
            for (const auto& range : ranges) {
                auto parentRange = GetRowRange(range);
                if (range.PartitionId != partition.PartitionId && Intersect(parentRange, partitionRange)) {
                    parents.push_back(range.PartitionId);
                    if (partitionRange.Contains(parentRange.Lower)) {
                        owned.insert(range.PartitionId);
                    }
                }
            }
            YT_TLOG_INFO("Scanned frontier deduplication directory")
                .With("ScannedRows", ranges.size())
                .With("OverlappingPartitionIds", parents);
        }
        if (!parents.empty()) {
            LoadParents(std::move(parents), std::move(owned));
        }
        UpdateGauges();

        std::vector<TStreamId> fallbackStreamIds;
        for (const auto& streamId : Context_->InputStreamIds) {
            if (!Context_->FrontierDeduplicationInputStreamIds.contains(streamId)) {
                fallbackStreamIds.push_back(streamId);
            }
        }
        YT_TLOG_INFO("Frontier deduplication store initialized")
            .With("Mode", Mode_)
            .With("FrontierStreamIds", Context_->FrontierDeduplicationInputStreamIds)
            .With("FallbackStreamIds", fallbackStreamIds)
            .With("RowFound", RowExists_)
            .With("Entries", CountEntries(Committed_.Own))
            .With("InheritedRanges", Committed_.Inherited.size())
            .With("Predecessors", CountPredecessors())
            .With("GcWatermark", GcWatermark_);
    }

    //! The directory and persisted references both cover all generations, so only own entries are needed.
    void LoadParents(std::vector<TPartitionId> parents, THashSet<TPartitionId> owned)
    {
        const auto partitionRange = GetPartitionKeyRange(*Context_->Partition);
        const auto parentCount = parents.size();
        auto rows = WaitFor(Table_->LookupParents(std::move(parents)))
            .ValueOrThrow();
        for (const auto& row : rows) {
            auto state = DeserializeState(row);
            TKeyRange parentRange{
                .Lower = state.has_lower_key() ? ConvertTo<TKey>(TYsonString(state.lower_key())) : MinKey(),
                .Upper = state.has_upper_key() ? ConvertTo<TKey>(TYsonString(state.upper_key())) : MaxKey(),
            };
            auto range = Intersect(parentRange, partitionRange);
            THROW_ERROR_EXCEPTION_UNLESS(
                range,
                "Frontier parent %v does not overlap the partition",
                row.PartitionId);

            auto entries = BuildEntriesFromProto(state.own());
            if (RowExists_) {
                // A reference can outlive some of the parent's entries.
                DropStaleEntries(&entries, GcWatermark_);
            } else {
                GcWatermark_ = std::max(GcWatermark_, row.GcWatermark);
                Committed_.MaxSystemTimestamp = std::max(Committed_.MaxSystemTimestamp, row.MaxSystemTimestamp);
            }
            const bool isOwner = owned.erase(row.PartitionId) > 0;
            if (entries.empty()) {
                if (isOwner) {
                    Committed_.PendingDeletion.push_back({row.PartitionId, row.MaxSystemTimestamp});
                }
            } else {
                Committed_.Inherited.push_back({
                    .PartitionId = row.PartitionId,
                    .Range = std::move(*range),
                    .Entries = std::move(entries),
                    .OwnedMaxSystemTimestamp = isOwner ? std::optional(row.MaxSystemTimestamp) : std::nullopt,
                });
            }
        }

        // A shared row may have been collected by its owner. Only a first directory scan
        // can also encounter an owned range whose state is already gone.
        if (RowExists_) {
            THROW_ERROR_EXCEPTION_UNLESS(
                owned.empty(),
                "Missing owned frontier parents %v",
                owned);
            ReferencesDirty_ = Committed_.Inherited.size() != parentCount;
        } else {
            for (const auto& parentId : owned) {
                Committed_.PendingDeletion.push_back({parentId, ZeroSystemTimestamp});
            }
        }
        YT_TLOG_INFO("Frontier deduplication state inherited from retired rows")
            .With("FoundStates", rows.size());
    }

    i64 CountPredecessors() const
    {
        return std::ssize(Committed_.PendingDeletion) + std::count_if(Committed_.Inherited.begin(), Committed_.Inherited.end(), [] (const TInheritedRange& inherited) {
            return inherited.OwnedMaxSystemTimestamp.has_value();
        });
    }

    void UpdateGauges()
    {
        i64 entries = CountEntries(Committed_.Own);
        for (const auto& inherited : Committed_.Inherited) {
            entries += CountEntries(inherited.Entries);
        }
        EntriesGauge_.Update(entries);
        InheritedRangesGauge_.Update(std::ssize(Committed_.Inherited));
        PredecessorsGauge_.Update(CountPredecessors());
        ReferencesBytesGauge_.Update(ReferencesBytes_);
        StateBytesGauge_.Update(StateBytes_);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::vector<TPartitionId> ListFrontierDeduplicationRowsToErase(
    const NTables::IFrontierDeduplicationTablePtr& table,
    const TPartition& partition)
{
    std::vector<TPartitionId> partitionIds{partition.PartitionId};
    auto row = WaitFor(table->LookupState(partition.PartitionId))
        .ValueOrThrow();

    if (row) {
        auto references = DeserializeReferences(*row);
        for (const auto& protoParentId : references.owned()) {
            partitionIds.emplace_back(FromProto<TGuid>(protoParentId));
        }
        for (const auto& predecessor : references.pending_deletion()) {
            partitionIds.emplace_back(FromProto<TGuid>(predecessor.partition_id()));
        }
        return partitionIds;
    }

    // A partition without its own row discovers owned predecessors as #Init() does.
    const auto partitionRange = GetPartitionKeyRange(partition);
    auto rangeRows = WaitFor(table->ReadRanges(partition.ComputationId))
        .ValueOrThrow();
    for (const auto& rangeRow : rangeRows) {
        if (rangeRow.PartitionId != partition.PartitionId && partitionRange.Contains(GetRowRange(rangeRow).Lower)) {
            partitionIds.push_back(rangeRow.PartitionId);
        }
    }
    return partitionIds;
}

////////////////////////////////////////////////////////////////////////////////

IInputStorePtr CreateFrontierDeduplicationStore(
    TInputStoreContextPtr context,
    TDynamicInputStoreSpecPtr dynamicSpec,
    IInputStorePtr inputMessagesStore)
{
    return New<TFrontierDeduplicationStore>(std::move(context), std::move(dynamicSpec), std::move(inputMessagesStore));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
