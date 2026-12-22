#include "chunk_view.h"

#include "helpers.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NChunkServer {

using namespace NCellMaster;
using namespace NChunkClient;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TChunkViewModifier TChunkViewModifier::WithReadRange(NChunkClient::TReadRange readRange) &&
{
    SetReadRange(ReadRangeToLegacyReadRange(readRange));
    return *this;
}

TChunkViewModifier TChunkViewModifier::WithTransactionId(NObjectClient::TTransactionId transactionId) &&
{
    SetTransactionId(transactionId);
    return *this;
}

TChunkViewModifier TChunkViewModifier::WithMaxClipTimestamp(TTimestamp maxClipTimestamp) &&
{
    SetMaxClipTimestamp(maxClipTimestamp);
    return *this;
}

void TChunkViewModifier::SetReadRange(NChunkClient::TLegacyReadRange readRange)
{
    YT_VERIFY(!readRange.LowerLimit().HasOffset());
    YT_VERIFY(!readRange.UpperLimit().HasOffset());
    YT_VERIFY(!readRange.LowerLimit().HasChunkIndex());
    YT_VERIFY(!readRange.UpperLimit().HasChunkIndex());
    YT_VERIFY(!readRange.LowerLimit().HasRowIndex());
    YT_VERIFY(!readRange.UpperLimit().HasRowIndex());

    if (readRange.LowerLimit().HasLegacyKey()) {
        for (auto value : readRange.LowerLimit().GetLegacyKey()) {
            YT_VERIFY(value.Type != EValueType::Min);
            YT_VERIFY(value.Type != EValueType::Max);
            YT_VERIFY(value.Type != EValueType::TheBottom);
        }
    }

    if (readRange.UpperLimit().HasLegacyKey()) {
        for (auto value : readRange.UpperLimit().GetLegacyKey()) {
            YT_VERIFY(value.Type != EValueType::Min);
            YT_VERIFY(value.Type != EValueType::Max);
            YT_VERIFY(value.Type != EValueType::TheBottom);
        }
    }

    if (readRange.UpperLimit().HasLegacyKey()) {
        const auto& key = readRange.UpperLimit().GetLegacyKey();
        YT_VERIFY(key != NTableClient::MaxKey());
    }

    ReadRange_ = std::move(readRange);
}

TChunkViewModifier TChunkViewModifier::RestrictedWith(const TChunkViewModifier& other) const
{
    TChunkViewModifier copy(*this);

    if (!other.ReadRange().LowerLimit().IsTrivial() || !other.ReadRange().UpperLimit().IsTrivial()) {
        copy.ReadRange_ = TLegacyReadRange(
            GetAdjustedLowerReadLimit(other.ReadRange().LowerLimit()),
            GetAdjustedUpperReadLimit(other.ReadRange().UpperLimit()));
    }

    if (other.TransactionId_) {
        copy.TransactionId_ = other.TransactionId_;
    }

    if (other.MaxClipTimestamp_) {
        copy.MaxClipTimestamp_ = other.MaxClipTimestamp_;
    }

    return copy;
}

TLegacyReadLimit TChunkViewModifier::GetAdjustedLowerReadLimit(TLegacyReadLimit readLimit) const
{
    if (ReadRange_.LowerLimit().HasLegacyKey()) {
        readLimit.MergeLowerLegacyKey(ReadRange_.LowerLimit().GetLegacyKey());
    }
    return readLimit;
}

TLegacyReadLimit TChunkViewModifier::GetAdjustedUpperReadLimit(TLegacyReadLimit readLimit) const
{
    if (ReadRange_.UpperLimit().HasLegacyKey()) {
        readLimit.MergeUpperLegacyKey(ReadRange_.UpperLimit().GetLegacyKey());
    }
    return readLimit;
}

void TChunkViewModifier::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, ReadRange_);
    PHOENIX_REGISTER_FIELD(2, TransactionId_);
    PHOENIX_REGISTER_FIELD(3, MaxClipTimestamp_);
}

PHOENIX_DEFINE_TYPE(TChunkViewModifier);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkViewModifier);

////////////////////////////////////////////////////////////////////////////////

int CompareButForReadRange(const TChunkViewModifier& lhs, const TChunkViewModifier& rhs)
{
    // When chunk view gets new attributes one should consider them here
    // so that adjacent chunk views are merged only if their attributes
    // are otherwise identical.

    if (lhs.GetTransactionId() != rhs.GetTransactionId()) {
        return lhs.GetTransactionId() < rhs.GetTransactionId() ? -1 : 1;
    }

    if (lhs.GetMaxClipTimestamp() != rhs.GetMaxClipTimestamp()) {
        return lhs.GetMaxClipTimestamp() < rhs.GetMaxClipTimestamp() ? -1 : 1;
    }

    return 0;
}

////////////////////////////////////////////////////////////////////////////////

const TLegacyReadRange& TChunkView::ReadRange() const noexcept
{
    return Modifier_.ReadRange();
}

TTransactionId TChunkView::GetTransactionId() const
{
    return Modifier_.GetTransactionId();
}

TTimestamp TChunkView::GetMaxClipTimestamp() const
{
    return Modifier_.GetMaxClipTimestamp();
}

void TChunkView::SetUnderlyingTree(TChunkTree* underlyingTree)
{
    YT_VERIFY(underlyingTree);

    switch (underlyingTree->GetType()) {
        case EObjectType::Chunk:
        case EObjectType::ErasureChunk:
            YT_VERIFY(underlyingTree->AsChunk()->GetChunkType() == EChunkType::Table);
            break;

        case EObjectType::SortedDynamicTabletStore:
        case EObjectType::OrderedDynamicTabletStore:
            break;

        default:
            YT_ABORT();
    }

    UnderlyingTree_ = underlyingTree;
}

std::string TChunkView::GetLowercaseObjectName() const
{
    return Format("chunk view %v", GetId());
}

std::string TChunkView::GetCapitalizedObjectName() const
{
    return Format("Chunk view %v", GetId());
}

TYPath TChunkView::GetObjectPath() const
{
    return Format("//sys/chunk_views/%v", GetId());
}

void TChunkView::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TChunkTree>();

    PHOENIX_REGISTER_FIELD(1, UnderlyingTree_);
    PHOENIX_REGISTER_FIELD(2, Parents_);
    PHOENIX_REGISTER_FIELD(3, Modifier_);
}

TReadRange TChunkView::GetCompleteReadRange(TComparator comparator)
{
    auto lowerKeyBound = GetLowerKeyBoundOrThrow(UnderlyingTree_, comparator.GetLength());
    auto upperKeyBound = GetUpperKeyBoundOrThrow(UnderlyingTree_, comparator.GetLength());
    auto readRange = ReadRangeFromLegacyReadRange(
        Modifier_.ReadRange(),
        comparator.GetLength());
    comparator.ReplaceIfStrongerKeyBound(readRange.LowerLimit().KeyBound(), lowerKeyBound);
    comparator.ReplaceIfStrongerKeyBound(readRange.UpperLimit().KeyBound(), upperKeyBound);
    return readRange;
}

void TChunkView::AddParent(TChunkList* parent)
{
    Parents_.push_back(parent);
}

void TChunkView::RemoveParent(TChunkList* parent)
{
    auto it = std::find(Parents_.begin(), Parents_.end(), parent);
    YT_VERIFY(it != Parents_.end());
    Parents_.erase(it);
}

TChunkTreeStatistics TChunkView::GetStatistics() const
{
    return GetChunkTreeStatistics(UnderlyingTree_);
}

THunkChunkTreeStatistics TChunkView::GetHunkStatistics() const
{
    return GetHunkChunkTreeStatistics(UnderlyingTree_);
}

PHOENIX_DEFINE_TYPE(TChunkView);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkView);

////////////////////////////////////////////////////////////////////////////////

int CompareButForReadRange(const TChunkView* lhs, const TChunkView* rhs)
{
    const auto& lhsChunkId = lhs->GetUnderlyingTree()->GetId();
    const auto& rhsChunkId = rhs->GetUnderlyingTree()->GetId();

    if (lhsChunkId != rhsChunkId) {
        return lhsChunkId < rhsChunkId ? -1 : 1;
    } else {
        return CompareButForReadRange(lhs->Modifier(), rhs->Modifier());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
