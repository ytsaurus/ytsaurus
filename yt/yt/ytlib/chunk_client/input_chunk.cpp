#include "input_chunk.h"

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>

#include <yt/yt/ytlib/controller_agent/serialize.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/client/chunk_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/phoenix/type_def.h>

#include <library/cpp/yt/misc/numeric_helpers.h>

namespace NYT::NChunkClient {

using namespace NControllerAgent;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTabletClient;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

size_t GetReadLimitSpaceUsed(const TInputChunk::TReadLimitHolder& readLimit)
{
    return readLimit
        ? sizeof(TReadLimit) + readLimit->KeyBound().Prefix.GetSpaceUsed()
        : 0;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TInputChunkBase::TInputChunkBase(const NProto::TChunkSpec& chunkSpec)
    : ChunkId_(GetObjectIdFromChunkSpec(chunkSpec))
    , TableIndex_(chunkSpec.has_table_index() ? chunkSpec.table_index() : -1)
    , ErasureCodec_(FromProto<NErasure::ECodec>(chunkSpec.erasure_codec()))
    , TableRowIndex_(chunkSpec.table_row_index())
    , RangeIndex_(chunkSpec.range_index())
    , TabletIndex_(chunkSpec.has_tablet_index() ? chunkSpec.tablet_index() : -1)
    , OverrideTimestamp_(chunkSpec.override_timestamp())
    , MaxClipTimestamp_(chunkSpec.max_clip_timestamp())
    , StripedErasure_(chunkSpec.striped_erasure())
{
    SetReplicas(GetReplicasFromChunkSpec(chunkSpec));

    const auto& chunkMeta = chunkSpec.chunk_meta();
    if (auto miscExt = FindProtoExtension<NProto::TMiscExt>(chunkMeta.extensions())) {
        TotalUncompressedDataSize_ = miscExt->uncompressed_data_size();

        // NB(psushin): we don't use overrides from master, since we can do the same estimates ourself.
        TotalDataWeight_ = miscExt->has_data_weight() && miscExt->data_weight() > 0
            ? miscExt->data_weight()
            : TotalUncompressedDataSize_;

        TotalRowCount_ = miscExt->row_count();

        CompressedDataSize_ = miscExt->compressed_data_size();

        MaxBlockSize_ = miscExt->has_max_data_block_size()
            ? miscExt->max_data_block_size()
            : DefaultMaxBlockSize;
        UniqueKeys_ = miscExt->unique_keys();
        if (miscExt->value_count() > 0) {
            ValuesPerRow_ = miscExt->value_count() / TotalRowCount_;
        }
    }

    if (IsDynamicStore()) {
        // TODO(ifsmirnov): See YT-12212 for reasonable estimates.
        ChunkFormat_ = EChunkFormat::TableUnversionedSchemalessHorizontal;
        TotalDataWeight_ = 1;
        TotalRowCount_ = 1;
        CompressedDataSize_ = 1;
        MaxBlockSize_ = DefaultMaxBlockSize;
        UniqueKeys_ = IsSortedDynamicStore();
        TabletId_ = GetTabletIdFromChunkSpec(chunkSpec);
    } else {
        auto chunkType = FromProto<EChunkType>(chunkMeta.type());
        auto chunkFormat = FromProto<EChunkFormat>(chunkMeta.format());
        YT_VERIFY(
            chunkType == EChunkType::Table ||
            chunkType == EChunkType::Hunk ||
            chunkType == EChunkType::File ||
            (chunkType == EChunkType::Journal && chunkFormat == EChunkFormat::JournalDistributed));
        ChunkFormat_ = chunkFormat;
    }
}

TChunkReplicaList TInputChunkBase::GetReplicas() const
{
    TChunkReplicaList replicas;
    for (auto replica : RawReplicas_) {
        if (replica.GetNodeId() != InvalidNodeId) {
            replicas.push_back(replica);
        }
    }
    return replicas;
}

void TInputChunkBase::SetReplicas(const TChunkReplicaList& replicas)
{
    RawReplicas_.fill(TChunkReplica());
    for (int index = 0; index < std::ssize(replicas); ++index) {
        auto replica = replicas[index];
        if (ErasureCodec_ == NErasure::ECodec::None) {
            if (index < MaxInputChunkReplicaCount) {
                RawReplicas_[index] = replica;
            }
        } else {
            int erasureIndex = replica.GetReplicaIndex();
            YT_VERIFY(erasureIndex < MaxInputChunkReplicaCount);
            RawReplicas_[erasureIndex] = replica;
        }
    }
}

TChunkId TInputChunkBase::EncodeReplica(TNodeId nodeId) const
{
    auto replicaIt = std::find_if(
        RawReplicas_.begin(),
        RawReplicas_.end(),
        [=] (TChunkReplica replica) { return replica.GetNodeId() == nodeId; });
    YT_VERIFY(replicaIt != RawReplicas_.end());
    return NChunkClient::EncodeChunkId(TChunkIdWithIndex(
        GetChunkId(),
        replicaIt->GetReplicaIndex()));
}

bool TInputChunkBase::IsDynamicStore() const
{
    return IsSortedDynamicStore() || IsOrderedDynamicStore();
}

bool TInputChunkBase::IsSortedDynamicStore() const
{
    return TypeFromId(ChunkId_) == EObjectType::SortedDynamicTabletStore;
}

bool TInputChunkBase::IsOrderedDynamicStore() const
{
    return TypeFromId(ChunkId_) == EObjectType::OrderedDynamicTabletStore;
}

bool TInputChunkBase::IsFile() const
{
    return ChunkFormat_ == EChunkFormat::FileDefault;
}

bool TInputChunkBase::IsHunk() const
{
    return
        ChunkFormat_ == EChunkFormat::HunkDefault ||
        ChunkFormat_ == EChunkFormat::HunkJournal;
}

bool TInputChunkBase::IsRowCountMeaningless() const
{
    // NB: Hunk and file chunks have no rows (well, they do not hold tabular data),
    // but their size statistics (data weight, (un)compressed data size)
    // are still accurate. So we do not want to apply selectivity factors, which
    // will inevitably yield poor results because of zero row count.
    return IsHunk() || IsFile();
}

bool TInputChunkBase::IsUnavailable(EChunkAvailabilityPolicy policy) const
{
    if (IsDynamicStore()) {
        // It is up to the reader to locate the dynamic store.
        return false;
    }

    return NChunkClient::IsUnavailable(
        GetReplicas(),
        GetErasureCodec(),
        policy);
}

// Intentionally used.
void TInputChunkBase::CheckOffsets()
{
    static_assert(offsetof(TInputChunkBase, ChunkId_) == 0, "invalid offset");
    static_assert(offsetof(TInputChunkBase, RawReplicas_) == 16, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TableIndex_) == 80, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ErasureCodec_) == 84, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TableRowIndex_) == 88, "invalid offset");
    static_assert(offsetof(TInputChunkBase, RangeIndex_) == 96, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ChunkFormat_) == 100, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ChunkIndex_) == 104, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TabletIndex_) == 112, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TabletId_) == 120, "invalid offset");
    static_assert(offsetof(TInputChunkBase, OverrideTimestamp_) == 136, "invalid offset");
    static_assert(offsetof(TInputChunkBase, MaxClipTimestamp_) == 144, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TotalUncompressedDataSize_) == 152, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TotalRowCount_) == 160, "invalid offset");
    static_assert(offsetof(TInputChunkBase, CompressedDataSize_) == 168, "invalid offset");
    static_assert(offsetof(TInputChunkBase, TotalDataWeight_) == 176, "invalid offset");
    static_assert(offsetof(TInputChunkBase, MaxBlockSize_) == 184, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ValuesPerRow_) == 192, "invalid offset");
    static_assert(offsetof(TInputChunkBase, UniqueKeys_) == 196, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ColumnSelectivityFactor_) == 200, "invalid offset");
    static_assert(offsetof(TInputChunkBase, StripedErasure_) == 208, "invalid offset");
    static_assert(offsetof(TInputChunkBase, ReadSizeSelectivityFactor_) == 216, "invalid offset");
    static_assert(sizeof(TInputChunkBase) == 224, "invalid sizeof");
}

////////////////////////////////////////////////////////////////////////////////

TInputChunk::TInputChunk(
    const NProto::TChunkSpec& chunkSpec,
    std::optional<int> keyColumnCount)
    : TInputChunkBase(chunkSpec)
    , LowerLimit_(chunkSpec.has_lower_limit()
        ? std::make_unique<TReadLimit>(chunkSpec.lower_limit(), /*isUpper*/ false, keyColumnCount.value_or(0))
        : nullptr)
    , UpperLimit_(chunkSpec.has_upper_limit()
        ? std::make_unique<TReadLimit>(chunkSpec.upper_limit(), /*isUpper*/ true, keyColumnCount.value_or(0))
        : nullptr)
    , BoundaryKeys_(FindBoundaryKeys(chunkSpec.chunk_meta(), keyColumnCount))
    , PartitionsExt_(HasProtoExtension<NTableClient::NProto::TPartitionsExt>(chunkSpec.chunk_meta().extensions())
        ? std::make_unique<NTableClient::NProto::TPartitionsExt>(
            GetProtoExtension<NTableClient::NProto::TPartitionsExt>(chunkSpec.chunk_meta().extensions()))
        : nullptr)
    , HeavyColumnarStatisticsExt_(HasProtoExtension<NTableClient::NProto::THeavyColumnStatisticsExt>(chunkSpec.chunk_meta().extensions())
        ? std::make_unique<NTableClient::NProto::THeavyColumnStatisticsExt>(
            GetProtoExtension<NTableClient::NProto::THeavyColumnStatisticsExt>(chunkSpec.chunk_meta().extensions()))
        : nullptr)
    , HunkChunkRefsExt_(HasProtoExtension<NTableClient::NProto::THunkChunkRefsExt>(chunkSpec.chunk_meta().extensions())
        ? std::make_unique<NTableClient::NProto::THunkChunkRefsExt>(
            GetProtoExtension<NTableClient::NProto::THunkChunkRefsExt>(chunkSpec.chunk_meta().extensions()))
        : nullptr)
{
    if (IsSortedDynamicStore()) {
        BoundaryKeys_ = std::make_unique<TOwningBoundaryKeys>();
        BoundaryKeys_->MinKey = LowerLimit_ && LowerLimit_->KeyBound()
            ? KeyBoundToLegacyRow(LowerLimit_->KeyBound())
            : MinKey();
        BoundaryKeys_->MaxKey = UpperLimit_ && UpperLimit_->KeyBound()
            ? KeyBoundToLegacyRow(UpperLimit_->KeyBound())
            : MaxKey();
    }

    if (IsOrderedDynamicStore() && UpperLimit_ && UpperLimit_->GetRowIndex()) {
        i64 lowerLimit = LowerLimit_ ? LowerLimit_->GetRowIndex().value_or(0) : 0;
        TotalRowCount_ = std::max<i64>(0, *UpperLimit_->GetRowIndex() - lowerLimit);
        TotalDataWeight_ = std::max(TotalDataWeight_, TotalRowCount_);
    }

    // TODO(max42): remove this after YT-14049.
    if (keyColumnCount && BoundaryKeys_) {
        if (BoundaryKeys_->MinKey.GetCount() > *keyColumnCount) {
            BoundaryKeys_->MinKey = GetKeyPrefix(BoundaryKeys_->MinKey, *keyColumnCount);
        }
        if (BoundaryKeys_->MaxKey.GetCount() > *keyColumnCount) {
            BoundaryKeys_->MaxKey = GetKeyPrefix(BoundaryKeys_->MaxKey, *keyColumnCount);
        }
    }

    const auto& chunkMeta = chunkSpec.chunk_meta();
    if (auto miscExt = FindProtoExtension<NProto::TMiscExt>(chunkMeta.extensions())) {
        if (miscExt->has_compression_dictionary_id()) {
            CompressionDictionaryId_ = FromProto<TChunkId>(miscExt->compression_dictionary_id());
        }
    }
}

void TInputChunk::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "input_chunk_base",
        [] (TThis* this_, auto& context) {
            NYT::Load<TInputChunkBase>(context, *static_cast<TInputChunkBase*>(this_));
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, *static_cast<const TInputChunkBase*>(this_));
        })();

    PHOENIX_REGISTER_FIELD(2, LowerLimit_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(3, UpperLimit_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(4, BoundaryKeys_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(5, PartitionsExt_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(6, HeavyColumnarStatisticsExt_,
        .template Serializer<TUniquePtrSerializer<>>());
    // COMPAT(achulkov2)
    PHOENIX_REGISTER_FIELD(7, BlockSelectivityFactor_,
        .SinceVersion(static_cast<int>(ESnapshotVersion::ChunkSliceStatistics)));
    // COMPAT(alexelexa)
    PHOENIX_REGISTER_FIELD(8, HunkChunkRefsExt_,
        .SinceVersion(static_cast<int>(ESnapshotVersion::RemoteCopyDynamicTableWithHunks))
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(9, CompressionDictionaryId_);
}

size_t TInputChunk::SpaceUsed() const
{
    return
        sizeof(*this) +
        GetReadLimitSpaceUsed(LowerLimit_) +
        GetReadLimitSpaceUsed(UpperLimit_) +
        (BoundaryKeys_ ? BoundaryKeys_->SpaceUsed() : 0) +
        (PartitionsExt_ ? PartitionsExt_->SpaceUsed() : 0) +
        (HeavyColumnarStatisticsExt_ ? HeavyColumnarStatisticsExt_->SpaceUsed() : 0);
}

//! Returns |false| iff the chunk has nontrivial limits.
bool TInputChunk::IsCompleteChunk() const
{
    return
        (!LowerLimit_ || LowerLimit_->IsTrivial()) &&
        (!UpperLimit_ || UpperLimit_->IsTrivial());
}

//! Returns |true| iff the chunk is complete and is large enough.
bool TInputChunk::IsLargeCompleteChunk(i64 desiredChunkSize) const
{
    if (!IsCompleteChunk()) {
        return false;
    }

    // ChunkSequenceWriter may actually produce a chunk a bit smaller than desiredChunkSize,
    // so we have to be more flexible here.
    return 0.9 * CompressedDataSize_ >= desiredChunkSize;
}

void TInputChunk::ReleaseBoundaryKeys()
{
    BoundaryKeys_.reset();
}

void TInputChunk::ReleasePartitionsExt()
{
    PartitionsExt_.reset();
}

void TInputChunk::ReleaseHeavyColumnarStatisticsExt()
{
    HeavyColumnarStatisticsExt_.reset();
}

i64 TInputChunk::GetRowCount() const
{
    if (IsOrderedDynamicStore() && (!UpperLimit_ || !UpperLimit_->GetRowIndex())) {
        return 1;
    }

    i64 lowerRowIndex = LowerLimit_ ? LowerLimit_->GetRowIndex().value_or(0) : 0;
    i64 upperRowIndex = UpperLimit_ ? UpperLimit_->GetRowIndex().value_or(TotalRowCount_) : TotalRowCount_;

    auto rowCount = std::max(0l, upperRowIndex - lowerRowIndex);
    YT_VERIFY(rowCount <= TotalRowCount_);
    return rowCount;
}

double TInputChunk::GetDataWeightSelectivityFactor() const
{
    return GetBlockSelectivityFactor().value_or(GetColumnSelectivityFactor());
}

i64 TInputChunk::GetDataWeight() const
{
    if (IsRowCountMeaningless()) {
        return TotalDataWeight_;
    }

    return std::max<i64>(
        ApplySelectivityFactors(TotalDataWeight_, /*applyReadSizeSelectivityFactors*/ false),
        GetRowCount());
}

i64 TInputChunk::GetUncompressedDataSize() const
{
    if (IsRowCountMeaningless()) {
        return TotalUncompressedDataSize_;
    }
    return ApplySelectivityFactors(TotalUncompressedDataSize_, /*applyReadSizeSelectivityFactors*/ true);
}

i64 TInputChunk::GetCompressedDataSize() const
{
    if (IsRowCountMeaningless()) {
        return CompressedDataSize_;
    }
    return ApplySelectivityFactors(CompressedDataSize_, /*applyReadSizeSelectivityFactors*/ true);
}

i64 TInputChunk::ApplySelectivityFactors(i64 dataSize, bool applyReadSizeSelectivityFactors) const
{
    auto rowCount = GetRowCount();

    auto result = dataSize;

    if (BlockSelectivityFactor_) {
        result = std::ceil(*BlockSelectivityFactor_ * result);
    } else {
        auto rowSelectivityFactor = static_cast<double>(rowCount) / TotalRowCount_;
        result = std::ceil(rowSelectivityFactor * result);
        if (applyReadSizeSelectivityFactors) {
            result = std::ceil(ReadSizeSelectivityFactor_ * result);
        } else {
            result = std::ceil(ColumnSelectivityFactor_ * result);
        }
    }

    return std::max<i64>({result, 1});
}

PHOENIX_DEFINE_TYPE(TInputChunk);

////////////////////////////////////////////////////////////////////////////////

//! ToProto is used to pass chunk specs to job proxy as part of TTableInputSpec.
void ToProto(NProto::TChunkSpec* chunkSpec, const TInputChunkPtr& inputChunk)
{
    SetObjectId(chunkSpec, inputChunk->GetChunkId());

    auto replicas = inputChunk->GetReplicas();
    ToProto(chunkSpec->mutable_replicas(), TChunkReplicaWithMediumList(replicas.begin(), replicas.end()));

    if (inputChunk->TableIndex_ >= 0) {
        chunkSpec->set_table_index(inputChunk->TableIndex_);
    }

    if (inputChunk->ErasureCodec_ != NErasure::ECodec::None) {
        chunkSpec->set_erasure_codec(ToProto(inputChunk->ErasureCodec_));
    }

    chunkSpec->set_striped_erasure(inputChunk->StripedErasure_);

    if (inputChunk->TableRowIndex_ > 0) {
        chunkSpec->set_table_row_index(inputChunk->TableRowIndex_);
    }

    if (inputChunk->RangeIndex_ > 0) {
        chunkSpec->set_range_index(inputChunk->RangeIndex_);
    }

    if (inputChunk->ChunkIndex_ > 0) {
        chunkSpec->set_chunk_index(inputChunk->ChunkIndex_);
    }

    if (inputChunk->TabletIndex_ >= 0) {
        chunkSpec->set_tablet_index(inputChunk->TabletIndex_);
    }

    if (inputChunk->OverrideTimestamp_) {
        chunkSpec->set_override_timestamp(ToProto(inputChunk->OverrideTimestamp_));
    }

    if (inputChunk->MaxClipTimestamp_) {
        chunkSpec->set_max_clip_timestamp(ToProto(inputChunk->MaxClipTimestamp_));
    }

    if (inputChunk->LowerLimit_) {
        ToProto(chunkSpec->mutable_lower_limit(), *inputChunk->LowerLimit_);
    }
    if (inputChunk->UpperLimit_) {
        ToProto(chunkSpec->mutable_upper_limit(), *inputChunk->UpperLimit_);
    }

    auto* chunkMeta = chunkSpec->mutable_chunk_meta();
    bool isDistributedJournal = inputChunk->ChunkFormat_ == EChunkFormat::JournalDistributed;
    chunkMeta->set_type(ToProto(isDistributedJournal ? EChunkType::Journal : EChunkType::Table));
    chunkMeta->set_format(ToProto(inputChunk->ChunkFormat_));
    chunkMeta->mutable_extensions();
}

void FromProto(TInputChunkPtr* inputChunk, const NProto::TChunkSpec& chunkSpec)
{
    *inputChunk = New<TInputChunk>(chunkSpec);
}

void FormatValue(TStringBuilderBase* builder, const TInputChunkPtr& inputChunk, TStringBuf /*spec*/)
{
    std::string boundaryKeys;
    if (inputChunk->BoundaryKeys()) {
        boundaryKeys = Format(
            "MinKey: %v, MaxKey: %v",
            inputChunk->BoundaryKeys()->MinKey,
            inputChunk->BoundaryKeys()->MaxKey);
    }

    Format(
        builder,
        "{ChunkId: %v, Replicas: %v, TableIndex: %v, ErasureCodec: %v, StripedErasure: %v, TableRowIndex: %v, "
        "RangeIndex: %v, ChunkIndex: %v, TabletIndex: %v, ChunkFormat: %v, UncompressedDataSize: %v, RowCount: %v, "
        "CompressedDataSize: %v, DataWeight: %v, MaxBlockSize: %v, LowerLimit: %v, UpperLimit: %v, "
        "BoundaryKeys: {%v}, PartitionsExt: {%v}, HunkChunkRefsExt: {%v}%v}",
        inputChunk->GetChunkId(),
        inputChunk->GetReplicas(),
        inputChunk->GetTableIndex(),
        inputChunk->GetErasureCodec(),
        inputChunk->GetStripedErasure(),
        inputChunk->GetTableRowIndex(),
        inputChunk->GetRangeIndex(),
        inputChunk->GetChunkIndex(),
        inputChunk->GetTabletIndex(),
        inputChunk->GetChunkFormat(),
        inputChunk->GetUncompressedDataSize(),
        inputChunk->GetRowCount(),
        inputChunk->GetCompressedDataSize(),
        inputChunk->GetDataWeight(),
        inputChunk->GetMaxBlockSize(),
        inputChunk->LowerLimit() ? std::make_optional(*inputChunk->LowerLimit()) : std::nullopt,
        inputChunk->UpperLimit() ? std::make_optional(*inputChunk->UpperLimit()) : std::nullopt,
        inputChunk->BoundaryKeys() ? boundaryKeys : "",
        inputChunk->PartitionsExt() ? inputChunk->PartitionsExt()->ShortDebugString() : "",
        inputChunk->HunkChunkRefsExt() ? inputChunk->HunkChunkRefsExt()->ShortDebugString() : "",
        MakeFormatterWrapper([&] (auto* builder) {
            if (inputChunk->CompressionDictionaryId()) {
                builder->AppendFormat(", CompressionDictionaryId: %v",
                    inputChunk->CompressionDictionaryId());
            }
        }));
}

////////////////////////////////////////////////////////////////////////////////

TWeightedInputChunk::TWeightedInputChunk(
    TInputChunkPtr inputChunk,
    i64 dataWeight)
    : DataWeight_(dataWeight)
    , InputChunk_(std::move(inputChunk))
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
