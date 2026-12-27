#pragma once

#include "public.h"

#include "chunk_tree.h"
#include "chunk_tree_statistics.h"
#include "cumulative_statistics.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/client/table_client/key_bound.h>

#include <yt/yt/core/misc/indexed_vector.h>

#include <yt/yt/core/phoenix/yson_decl.h>

#include <library/cpp/yt/memory/range.h>
#include <library/cpp/yt/memory/ref_tracked.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

struct TChunkListDynamicData
    : public NObjectServer::TObjectDynamicData
{
    //! Used to mark visited chunk lists with "unique" marks.
    ui64 VisitMark = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TChunkList
    : public TChunkTree
    , public TRefTracked<TChunkList>
{
public:
    //! This many starting children are null.
    DEFINE_BYVAL_RW_PROPERTY(int, TrimmedChildCount);
    DEFINE_BYREF_RW_PROPERTY(std::vector<TChunkTreeRawPtr>, Children);

    //! Chunk list kind: static, dynamic table root, tablet etc.
    DEFINE_BYVAL_RO_PROPERTY(EChunkListKind, Kind);

    using TChildToIndexMap = THashMap<TChunkTreeRawPtr, int>;
    DEFINE_BYREF_RW_PROPERTY(TChildToIndexMap, ChildToIndex);

    //! The i-th value is, roughly speaking, equal to the sum of statistics
    //! for children 0..i for all i in [0..Children.size() - 1]. See detailed
    //! description in cumulative_statistics.h.
    DEFINE_BYREF_RW_PROPERTY(TCumulativeStatistics, CumulativeStatistics);

    //! Increases each time the list changes.
    //! Enables optimistic locking during chunk tree traversing.
    DEFINE_BYVAL_RO_PROPERTY(int, Version);

public:
    struct TAppendTabletChunkLists
    {
        TChunkList* OriginatingChunkList;
        TChunkList* AppendDeltaChunkList;
    };

public:
    explicit TChunkList(TChunkListId id);

    TChunkListDynamicData* GetDynamicData() const;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

    void CheckInvariants(NCellMaster::TBootstrap* bootstrap) const override;

    TRange<TChunkTreeRawPtr> Parents() const;
    void AddParent(TChunkTree* parent);
    void RemoveParent(TChunkTree* parent);

    TRange<TChunkOwnerBaseRawPtr> TrunkOwningNodes() const;
    TRange<TChunkOwnerBaseRawPtr> BranchedOwningNodes() const;
    void AddOwningNode(TChunkOwnerBase* node);
    void RemoveOwningNode(TChunkOwnerBase* node);

    void IncrementVersion();

    void ValidateLastChunkSealed();
    void ValidateUniqueAncestors();

    ui64 GetVisitMark() const;
    void SetVisitMark(ui64 value);
    static ui64 GenerateVisitMark();

    int GetGCWeight() const override;

    void SetKind(EChunkListKind kind);

    bool IsSealed() const;

    //! Whether the chunk list maintains and propagates tree statistics. False only for a scratch chunk
    //! list, which is a mere holder of chunks.
    bool HasStatistics() const;

    bool IsHunkRoot() const;

    bool IsHunkRelated() const;

    bool HasCumulativeStatistics() const;
    bool HasAppendableCumulativeStatistics() const;
    bool HasModifiableCumulativeStatistics() const;
    bool HasTrimmableCumulativeStatistics() const;

    //! Main tree specifics.

    TChunkTreeStatistics& Statistics();
    const TChunkTreeStatistics& Statistics() const;

    NTableClient::TKeyBound GetPivotKeyBound() const;
    //! Min key for sorted dynamic tablet chunk lists.
    NTableClient::TLegacyOwningKey GetPivotKey() const;
    void SetPivotKey(NTableClient::TLegacyOwningKey pivotKey);

    //! Hunk tree specifics.

    const THunkChunkTreeStatistics& HunkStatistics() const;
    void AccumulateHunkStatistics(TChunk* chunk, bool force = false);
    void DeaccumulateHunkStatistics(TChunk* chunk);
    void ResetHunkStatistics();
    void CopyHunkStatistics(TChunkList* other);
    void AccumulateNewlyReferencedHunkDataSize(TChunk* chunk, i64 dataSizeDelta);

    //! Common statistics accessors.

    int GetRank() const;

    bool HasChildToIndexMapping() const;
    //! Checks if the chunk list already contains #child.
    //! Only supported for chunk lists with child to index mapping (\see #HasChildToIndexMapping).
    bool HasChild(TChunkTree* child) const;

    // COMPAT(dave11ar): Remove when all branched append chunk lists will be in new format.
    bool IsNewAppendTabletChunkList() const;

    TAppendTabletChunkLists GetAppendTabletChunkLists() const;

private:
    struct TMainTreeChunkListTraits
    {
        TChunkTreeStatistics Statistics;
        NTableClient::TLegacyOwningKey PivotKey;

        using TSaveContext = NCellMaster::TSaveContext;
        using TLoadContext = NCellMaster::TLoadContext;

        PHOENIX_DECLARE_TYPE(TMainTreeChunkListTraits, 0xe6ac51b2);
        PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TMainTreeChunkListTraits);
    };

    friend void Serialize(const TMainTreeChunkListTraits& value, NYson::IYsonConsumer* consumer);

    struct THunkTreeChunkListTraits
    {
        THunkChunkTreeStatistics Statistics;

        using TSaveContext = NCellMaster::TSaveContext;
        using TLoadContext = NCellMaster::TLoadContext;

        PHOENIX_DECLARE_TYPE(THunkTreeChunkListTraits, 0xc239e1f4);
        PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(THunkTreeChunkListTraits);
    };

    friend void Serialize(const THunkTreeChunkListTraits& value, NYson::IYsonConsumer* consumer);

    TIndexedVector<TChunkTreeRawPtr> Parents_;
    TIndexedVector<TChunkOwnerBaseRawPtr> TrunkOwningNodes_;
    TIndexedVector<TChunkOwnerBaseRawPtr> BranchedOwningNodes_;

    std::variant<
        TMainTreeChunkListTraits,
        THunkTreeChunkListTraits> ChunkListTraits_;

    PHOENIX_DECLARE_TYPE(TChunkList, 0x393e2ed3);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TChunkList);
};

DEFINE_MASTER_OBJECT_TYPE(TChunkList)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer

#define CHUNK_LIST_INL_H_
#include "chunk_list-inl.h"
#undef CHUNK_LIST_INL_H_
