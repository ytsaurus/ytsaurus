#include "tablet_chunk_manager.h"

#include "config.h"
#include "helpers.h"
#include "hunk_storage_node.h"
#include "hunk_tablet.h"
#include "tablet_cell_bundle.h"
#include "stores_update_throttler.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/config.h>

#include <yt/yt/server/master/table_server/table_node.h>

#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/dynamic_store.h>
#include <yt/yt/server/master/chunk_server/helpers.h>
#include <yt/yt/server/master/chunk_server/chunk_tree_traverser.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/session_id.h>

#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/helpers.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>

#include <library/cpp/iterator/enumerate.h>

namespace NYT::NTabletServer {

using namespace NCellMaster;
using namespace NChunkServer;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NHydra;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NProfiling;
using namespace NTableClient;
using namespace NTableServer;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NTabletClient;

using NChunkClient::NProto::TMiscExt;
using NTableClient::NProto::TBoundaryKeysExt;
using NTableClient::NProto::THunkChunkRefsExt;
using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TabletServerLogger;

////////////////////////////////////////////////////////////////////////////////

struct TProfilingCounters
{
    TProfilingCounters() = default;

    explicit TProfilingCounters(const TProfiler& profiler)
        : CopyChunkListIfSharedActionCount(profiler.Counter("/copy_chunk_list_if_shared/action_count"))
        , UpdateTabletStoresStoreCount(profiler.Counter("/update_tablet_stores/store_count"))
        , UpdateTabletStoresHunkChunkCount(profiler.Counter("/update_tablet_stores/hunk_chunk_count"))
        , UpdateTabletStoresTime(profiler.TimeCounter("/update_tablet_stores/cumulative_time"))
        , CopyChunkListTime(profiler.TimeCounter("/copy_chunk_list_if_shared/cumulative_time"))
    { }

    const TCounter CopyChunkListIfSharedActionCount{};
    const TCounter UpdateTabletStoresStoreCount{};
    const TCounter UpdateTabletStoresHunkChunkCount{};
    const TTimeCounter UpdateTabletStoresTime{};
    const TTimeCounter CopyChunkListTime{};
};

////////////////////////////////////////////////////////////////////////////////

class TTabletChunkManager
    : public ITabletChunkManager
    , public TMasterAutomatonPart
{
public:
    TTabletChunkManager(
        TBootstrap* bootstrap,
        IInvokerPtr storesUpdateThrottlerInvoker)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::TabletManager)
        , StoresUpdateThrottler_(CreateStoresUpdateThrottler(New<TStoresUpdateThrottlerConfig>()))
        , StoresUpdateThrottlerInvoker_(std::move(storesUpdateThrottlerInvoker))
    { }

    void Initialize() override
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(
            BIND_NO_PROPAGATE(&TTabletChunkManager::OnDynamicConfigChanged, MakeWeak(this)));
    }

    void CopyChunkListsIfShared(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex,
        bool force = false) override
    {
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            CopyChunkListIfShared(
                table,
                contentType,
                firstTabletIndex,
                lastTabletIndex,
                force);
        }
    }

    void CopyChunkListIfShared(
        TTableNode* table,
        EChunkListContentType contentType,
        int firstTabletIndex,
        int lastTabletIndex,
        bool force = false) override
    {
        TWallTimer timer;
        auto* counters = GetCounters({}, table);
        auto reportTimeGuard = Finally([&] {
            counters->CopyChunkListTime.Add(timer.GetElapsedTime());
        });

        int actionCount = 0;

        auto* oldRootChunkList = table->GetChunkList(contentType);
        auto& chunkLists = oldRootChunkList->Children();
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        auto checkStatisticsMatch = [] (const TChunkTreeStatistics& lhs, TChunkTreeStatistics rhs) {
            rhs.ChunkListCount = lhs.ChunkListCount;
            rhs.Rank = lhs.Rank;
            return lhs == rhs;
        };

        std::variant<TChunkTreeStatistics, THunkChunkTreeStatistics> oldStatistics;
        if (oldRootChunkList->IsHunkRelated()) {
            oldStatistics = oldRootChunkList->HunkStatistics();
        } else {
            oldStatistics = oldRootChunkList->Statistics();
        }

        if (oldRootChunkList->GetObjectRefCounter(/*flushUnrefs*/ true) > 1) {
            auto updateChunkListStatisticsIncrementally = !oldRootChunkList->IsHunkRelated();

            auto* newRootChunkList = chunkManager->CreateChunkList(oldRootChunkList->GetKind());
            if (!updateChunkListStatisticsIncrementally) {
                newRootChunkList->CopyHunkStatistics(oldRootChunkList);
            }

            chunkManager->AttachToChunkList(
                newRootChunkList,
                TRange(chunkLists).Slice(0, firstTabletIndex),
                updateChunkListStatisticsIncrementally);

            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto* oldTabletChunkList = chunkLists[index]->AsChunkList();
                auto* newTabletChunkList = chunkManager->CloneTabletChunkList(oldTabletChunkList);
                chunkManager->AttachToChunkList(
                    newRootChunkList,
                    {newTabletChunkList},
                    updateChunkListStatisticsIncrementally);

                actionCount += newTabletChunkList->IsHunkRelated()
                    ? newTabletChunkList->HunkStatistics().ChunkCount
                    : newTabletChunkList->Statistics().ChunkCount;

                if (newTabletChunkList->IsHunkRelated()) {
                    if (newTabletChunkList->HunkStatistics() != oldTabletChunkList->HunkStatistics()) {
                        YT_TLOG_ALERT("Invalid tablet chunk list hunk statistics while copying root chunk list")
                            .With("TableId", table->GetId())
                            .With("TabletIndex", index)
                            .With("NewHunkStatistics", newTabletChunkList->HunkStatistics())
                            .With("OldHunkStatistics", oldTabletChunkList->HunkStatistics());
                    }
                }
            }

            chunkManager->AttachToChunkList(
                newRootChunkList,
                TRange(chunkLists).Slice(lastTabletIndex + 1, chunkLists.size()),
                updateChunkListStatisticsIncrementally);

            actionCount += newRootChunkList->Children().size();

            // Replace root chunk list.
            table->SetChunkList(contentType, newRootChunkList);
            newRootChunkList->AddOwningNode(table);
            oldRootChunkList->RemoveOwningNode(table);

            // NB: No need checking hunk root chunk list statistics because they are just copied as is.
            if (!newRootChunkList->IsHunkRelated()) {
                const auto& oldTypedStatistics = std::get<TChunkTreeStatistics>(oldStatistics);
                if (!checkStatisticsMatch(newRootChunkList->Statistics(), oldTypedStatistics)) {
                    YT_TLOG_ALERT("Invalid new root chunk list statistics")
                        .With("TableId", table->GetId())
                        .With("NewRootChunkListStatistics", newRootChunkList->Statistics())
                        .With("Statistics", oldTypedStatistics);
                }
            }
        } else {
            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto* oldTabletChunkList = chunkLists[index]->AsChunkList();
                if (force || oldTabletChunkList->GetObjectRefCounter(/*flushUnrefs*/ true) > 1) {
                    auto* newTabletChunkList = chunkManager->CloneTabletChunkList(oldTabletChunkList);
                    chunkManager->ReplaceChunkListChild(oldRootChunkList, index, newTabletChunkList);

                    actionCount += newTabletChunkList->IsHunkRelated()
                        ? newTabletChunkList->HunkStatistics().ChunkCount
                        : newTabletChunkList->Statistics().ChunkCount;

                    if (oldTabletChunkList->IsHunkRelated()) {
                        if (newTabletChunkList->HunkStatistics() != oldTabletChunkList->HunkStatistics()) {
                            YT_TLOG_ALERT("Invalid tablet chunk list hunk statistics")
                                .With("TableId", table->GetId())
                                .With("OldHunkStatistics", oldTabletChunkList->HunkStatistics())
                                .With("NewHunkStatistics", newTabletChunkList->HunkStatistics());
                        }
                    } else {
                        // NB: ReplaceChunkListChild assumes that statistics are updated by caller.
                        // Here everything remains the same except for missing subtablet chunk lists.
                        int subtabletChunkListCount = oldTabletChunkList->Statistics().ChunkListCount - 1;
                        if (subtabletChunkListCount > 0) {
                            TChunkTreeStatistics delta{};
                            delta.ChunkListCount = -subtabletChunkListCount;
                            AccumulateUniqueAncestorsStatistics(newTabletChunkList, delta);
                        }
                    }
                }
            }

            if (oldRootChunkList->IsHunkRelated()) {
                const auto& oldTypedStatistics = std::get<THunkChunkTreeStatistics>(oldStatistics);
                if (oldRootChunkList->HunkStatistics() != oldTypedStatistics) {
                    YT_TLOG_ALERT("Invalid old root chunk list hunk statistics")
                        .With("TableId", table->GetId())
                        .With("OldRootChunkListHunkStatistics", oldRootChunkList->HunkStatistics())
                        .With("HunkStatistics", oldTypedStatistics);
                }
            } else {
                const auto& oldTypedStatistics = std::get<TChunkTreeStatistics>(oldStatistics);
                if (!checkStatisticsMatch(oldRootChunkList->Statistics(), oldTypedStatistics)) {
                    YT_TLOG_ALERT("Invalid old root chunk list statistics")
                        .With("TableId", table->GetId())
                        .With("OldRootChunkListStatistics", oldRootChunkList->Statistics())
                        .With("Statistics", oldTypedStatistics);
                }
            }
        }

        if (actionCount > 0) {
            counters->CopyChunkListIfSharedActionCount.Increment(actionCount);
        }
    }

    //! Create a read range for a chunk that is being put into a tablet.
    //! Lower and upper limits will be present only if existing chunk read range
    //! does not fit into the tablet from the corresponding side.
    static TReadRange MakeReadRangeForChunkView(
        const TReadRange& chunkReadRange,
        TOwningKeyBound lowerPivot,
        TOwningKeyBound upperPivot,
        const TComparator& comparator)
    {
        TReadRange newReadRange;

        if (comparator.CompareKeyBounds(chunkReadRange.LowerLimit().KeyBound(), lowerPivot) < 0) {
            newReadRange.LowerLimit().KeyBound() = lowerPivot;
        }
        if (comparator.CompareKeyBounds(chunkReadRange.UpperLimit().KeyBound(), upperPivot) > 0) {
            newReadRange.UpperLimit().KeyBound() = upperPivot;
        }

        return newReadRange;
    }

    void ReshardTable(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TTabletId>& oldTabletIds,
        const std::vector<TOwningKeyBound>& oldPivotKeyBounds,
        const std::vector<TLegacyOwningKey>& newPivotKeys,
        const std::vector<i64>& newTabletCumulativeDataWeights,
        const THashSet<TStoreId>& oldEdenStoreIds) override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto tablets = TMutableRange(table->MutableTablets());
        auto newTablets = tablets.Slice(firstTabletIndex, firstTabletIndex + newTabletCount);

        int oldTabletCount = lastTabletIndex - firstTabletIndex + 1;

        // Copy chunk tree if somebody holds a reference.
        CopyChunkListsIfShared(table, firstTabletIndex, lastTabletIndex);

        TChunkLists oldRootChunkLists;
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            oldRootChunkLists[contentType] = table->GetChunkList(contentType);
        }

        TEnumIndexedArray<EChunkListContentType, std::vector<TChunkTreeRawPtr>> newTabletChunkLists;
        for (auto& tabletChunkLists : newTabletChunkLists) {
            tabletChunkLists.reserve(newTabletCount);
        }

        TChunkLists newRootChunkLists;
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            auto* chunkList = chunkManager->CreateChunkList(oldRootChunkLists[contentType]->GetKind());
            newRootChunkLists[contentType] = chunkList;
        }

        // Initialize new tablet chunk lists.
        if (table->IsPhysicallySorted()) {
            auto comparator = table->GetSchema()->AsCompactTableSchema()->ToComparator();

            // This excludes hunk chunks.
            std::vector<TChunkTree*> chunksOrViews;

            // Chunk views that were created to fit chunks into old tablet range
            // and may later become useless after MergeChunkViewRanges.
            // We ref them after creation and unref at the end so they are
            // properly destroyed.
            std::vector<TChunkView*> temporarilyReferencedChunkViews;

            std::vector<i64> oldTabletSizes(oldTabletCount);

            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto* mainTabletChunkList = oldRootChunkLists[EChunkListContentType::Main]->Children()[index]->AsChunkList();
                auto tabletStores = EnumerateStoresInChunkTree(mainTabletChunkList);

                const auto& lowerPivot = oldPivotKeyBounds[index - firstTabletIndex];
                const auto& upperPivot = oldPivotKeyBounds[index - firstTabletIndex + 1];

                for (auto chunkTree : tabletStores) {
                    TChunk* chunk = nullptr;
                    if (chunkTree->GetType() == EObjectType::ChunkView) {
                        auto* chunkView = chunkTree->AsChunkView();
                        chunk = chunkView->GetUnderlyingTree()->AsChunk();
                        auto readRange = chunkView->GetCompleteReadRange(comparator);

                        // Check if chunk view fits into the old tablet completely.
                        // This might not be the case if the chunk view comes from bulk insert and has no read range.
                        if (comparator.CompareKeyBounds(readRange.LowerLimit().KeyBound(), lowerPivot) < 0 ||
                            comparator.CompareKeyBounds(upperPivot, readRange.UpperLimit().KeyBound()) < 0)
                        {
                            if (!chunkView->GetTransactionId()) {
                                YT_TLOG_ALERT("Chunk view without transaction id is not fully inside its tablet")
                                    .With("ChunkViewId", chunkView->GetId())
                                    .With("UnderlyingTreeId", chunkView->GetUnderlyingTree()->GetId())
                                    .With("EffectiveLowerLimit", readRange.LowerLimit().KeyBound())
                                    .With("EffectiveUpperLimit", readRange.UpperLimit().KeyBound())
                                    .With("PivotKey", lowerPivot)
                                    .With("NextPivotKey", upperPivot);
                            }

                            auto newReadRange = MakeReadRangeForChunkView(
                                readRange,
                                lowerPivot,
                                upperPivot,
                                comparator);

                            auto* newChunkView = chunkManager->CreateChunkView(
                                chunkView,
                                TChunkViewModifier().WithReadRange(newReadRange));
                            objectManager->RefObject(newChunkView);
                            temporarilyReferencedChunkViews.push_back(newChunkView);

                            chunkTree = newChunkView;
                        }
                    } else if (IsPhysicalChunkType(chunkTree->GetType())) {
                        chunk = chunkTree->AsChunk();
                    } else {
                        YT_TLOG_ALERT("Unexpected chunk tree kind encountered during reshard")
                            .With("TableId", table->GetId())
                            .With("TabletId", oldTabletIds[index - firstTabletIndex])
                            .With("ChunkTreeId", chunkTree->GetId());
                    }

                    chunksOrViews.push_back(chunkTree);
                    if (chunk) {
                        oldTabletSizes[index - firstTabletIndex] += chunk->GetCompressedDataSize();
                    }
                }
            }

            SortUnique(chunksOrViews, TObjectIdComparer());

            auto keyColumnCount = table->GetSchema()->AsCompactTableSchema()->GetKeyColumnCount();

            // Create new tablet chunk lists.
            for (int index = 0; index < newTabletCount; ++index) {
                auto* mainTabletChunkList = chunkManager->CreateChunkList(EChunkListKind::SortedDynamicTablet);
                mainTabletChunkList->SetPivotKey(newPivotKeys[index]);
                newTabletChunkLists[EChunkListContentType::Main].push_back(mainTabletChunkList);

                auto* hunkTabletChunkList = chunkManager->CreateChunkList(EChunkListKind::Hunk);
                newTabletChunkLists[EChunkListContentType::Hunk].push_back(hunkTabletChunkList);
            }

            // Move chunks or views from the resharded tablets to appropriate chunk lists.
            std::vector<std::vector<TChunkView*>> newTabletChildrenToBeMerged(newTablets.size());
            std::vector<std::vector<TChunkTreeRawPtr>> newTabletHunkChunks(newTablets.size());
            std::vector<std::vector<TStoreId>> newEdenStoreIds(newTablets.size());

            // |new_tablet_index| -> {|old_tablet_index| -> |inherited_size|}.
            std::vector<THashMap<int, i64>> inheritedTabletSizes(newTablets.size());

            for (auto* chunkOrView : chunksOrViews) {
                NChunkClient::TReadRange readRange;
                TChunk* chunk;
                if (chunkOrView->GetType() == EObjectType::ChunkView) {
                    auto* chunkView = chunkOrView->AsChunkView();
                    chunk = chunkView->GetUnderlyingTree()->AsChunk();
                    readRange = chunkView->GetCompleteReadRange(comparator);
                } else if (IsPhysicalChunkType(chunkOrView->GetType())) {
                    chunk = chunkOrView->AsChunk();
                    auto keyPair = GetChunkBoundaryKeys(chunk->ChunkMeta()->GetExtension<TBoundaryKeysExt>(), keyColumnCount);
                    readRange = {
                        NChunkClient::TReadLimit(TOwningKeyBound::FromRow() >= keyPair.first),
                        NChunkClient::TReadLimit(TOwningKeyBound::FromRow() <= keyPair.second),
                    };
                } else {
                    YT_ABORT();
                }

                auto referencedHunkChunks = GetReferencedHunkChunks(chunk);
                i64 chunkSize = chunk->GetCompressedDataSize();

                TCompactFlatMap<int, TCompactVector<int, 2>, 2> descendantsByOldTablet;

                auto tabletsRange = GetIntersectingTablets(newTablets, readRange, comparator);
                for (auto it = tabletsRange.Begin(); it != tabletsRange.End(); ++it) {
                    auto* tablet = (*it)->As<TTablet>();
                    auto lowerPivot = tablet->GetPivotKeyBound();
                    auto upperPivot = tablet->GetIndex() == std::ssize(tablets) - 1
                        ? TOwningKeyBound::MakeEmpty(/*isUpper*/ false)
                        : tablets[tablet->GetIndex() + 1]->As<TTablet>()->GetPivotKeyBound();

                    int relativeNewTabletIndex = std::distance(newTablets.Begin(), it);
                    newTabletHunkChunks[relativeNewTabletIndex].insert(
                        newTabletHunkChunks[relativeNewTabletIndex].end(),
                        referencedHunkChunks.begin(),
                        referencedHunkChunks.end());

                    auto truncatedReadRange = IntersectReadRanges(
                        readRange,
                        TReadRange{
                            NChunkClient::TReadLimit(lowerPivot),
                            NChunkClient::TReadLimit(upperPivot.Invert())
                        },
                        comparator);

                    auto [beginRelativeOldTabletIndex, endRelativeOldTabletIndex] = GetIntersectingTablets(
                        TRange(oldPivotKeyBounds.begin(), std::prev(oldPivotKeyBounds.end())),
                        truncatedReadRange,
                        comparator);
                    YT_TLOG_ALERT_IF(
                        beginRelativeOldTabletIndex == endRelativeOldTabletIndex,
                        "Chunk didn't belong to any of the old tablets during reshard")
                        .With("TableId", table->GetId())
                        .With("ChunkId", chunk->GetId())
                        .With("ReadRange", readRange);

                    for (int relativeOldTabletIndex = beginRelativeOldTabletIndex;
                        relativeOldTabletIndex < endRelativeOldTabletIndex;
                        ++relativeOldTabletIndex)
                    {
                        descendantsByOldTablet[relativeOldTabletIndex].push_back(relativeNewTabletIndex);
                    }

                    // Chunks or chunk views created directly from chunks may be attached to tablets as is.
                    // On the other hand, old chunk views may link to the same chunk and have adjacent ranges,
                    // so we handle them separately.
                    if (chunkOrView->GetType() == EObjectType::ChunkView) {
                        // Read range given by tablet's pivot keys will be enforced later.
                        newTabletChildrenToBeMerged[relativeNewTabletIndex].push_back(chunkOrView->AsChunkView());
                    } else if (IsPhysicalChunkType(chunkOrView->GetType())) {
                        if (comparator.CompareKeyBounds(lowerPivot, readRange.LowerLimit().KeyBound()) <= 0 &&
                            comparator.CompareKeyBounds(readRange.UpperLimit().KeyBound(), upperPivot) <= 0)
                        {
                            // Chunk fits into the tablet.
                            chunkManager->AttachToChunkList(
                                newTabletChunkLists[EChunkListContentType::Main][relativeNewTabletIndex]->AsChunkList(),
                                {chunk});
                            if (oldEdenStoreIds.contains(chunk->GetId())) {
                                newEdenStoreIds[relativeNewTabletIndex].push_back(chunk->GetId());
                            }
                        } else {
                            // Chunk does not fit into the tablet, create chunk view.
                            auto newReadRange = MakeReadRangeForChunkView(
                                readRange,
                                lowerPivot,
                                upperPivot,
                                comparator);
                            auto* newChunkView = chunkManager->CreateChunkView(
                                chunk,
                                TChunkViewModifier().WithReadRange(newReadRange));
                            chunkManager->AttachToChunkList(
                                newTabletChunkLists[EChunkListContentType::Main][relativeNewTabletIndex]->AsChunkList(),
                                {newChunkView});
                            if (oldEdenStoreIds.contains(chunk->GetId())) {
                                newEdenStoreIds[relativeNewTabletIndex].push_back(newChunkView->GetId());
                            }
                        }
                    } else {
                        YT_ABORT();
                    }
                }

                for (const auto& [oldTabletIndex, descendants] : descendantsByOldTablet) {
                    i64 share = chunkSize / std::ssize(descendants);
                    i64 remainder = chunkSize % std::ssize(descendants);

                    // Give the first descendants one extra byte each to preserve the chunk size.
                    for (int index = 0; index < std::ssize(descendants); ++index) {
                        inheritedTabletSizes[descendants[index]][oldTabletIndex] += share + (index < remainder);
                    }
                }
            }

            for (int relativeIndex = 0; relativeIndex < std::ssize(newTablets); ++relativeIndex) {
                auto* tablet = newTablets[relativeIndex]->As<TTablet>();
                const auto& lowerPivot = tablet->GetPivotKeyBound();
                const auto& upperPivot = tablet->GetIndex() == std::ssize(tablets) - 1
                    ? TOwningKeyBound::MakeEmpty(/*isUpper*/ false)
                    : tablets[tablet->GetIndex() + 1]->As<TTablet>()->GetPivotKeyBound();

                std::vector<TChunkTreeRawPtr> mergedChunkViews;
                try {
                    mergedChunkViews = MergeChunkViewRanges(
                        newTabletChildrenToBeMerged[relativeIndex],
                        lowerPivot,
                        upperPivot,
                        comparator);
                } catch (const std::exception& ex) {
                    YT_TLOG_ALERT("Failed to merge chunk view ranges")
                        .With(ex);
                }

                auto* newTabletChunkList = newTabletChunkLists[EChunkListContentType::Main][relativeIndex]->AsChunkList();
                chunkManager->AttachToChunkList(newTabletChunkList, mergedChunkViews);

                for (auto chunkOrView : mergedChunkViews) {
                    if (oldEdenStoreIds.contains(chunkOrView->AsChunkView()->GetUnderlyingTree()->GetId())) {
                        newEdenStoreIds[relativeIndex].push_back(chunkOrView->GetId());
                    }
                }
            }

            for (int relativeIndex = 0; relativeIndex < std::ssize(newTablets); ++relativeIndex) {
                SetTabletEdenStoreIds(newTablets[relativeIndex]->As<TTablet>(), newEdenStoreIds[relativeIndex]);

                if (!newTabletHunkChunks[relativeIndex].empty()) {
                    SortUnique(newTabletHunkChunks[relativeIndex], TObjectIdComparer());
                    auto* hunkChunkList = newTabletChunkLists[EChunkListContentType::Hunk][relativeIndex]->AsChunkList();
                    chunkManager->AttachToChunkList(hunkChunkList, newTabletHunkChunks[relativeIndex]);
                }
            }

            for (int relativeNewTabletIndex = 0; relativeNewTabletIndex < std::ssize(newTablets); ++relativeNewTabletIndex) {
                auto* newTablet = newTablets[relativeNewTabletIndex]->As<TTablet>();

                auto& originatorTablets = newTablet->OriginatorTablets();
                originatorTablets.reserve(inheritedTabletSizes[relativeNewTabletIndex].size());

                auto lowerPivot = newTablet->GetPivotKeyBound();
                auto upperPivot = newTablet->GetIndex() == std::ssize(tablets) - 1
                    ? TOwningKeyBound::MakeEmpty(/*isUpper*/ false)
                    : tablets[newTablet->GetIndex() + 1]->As<TTablet>()->GetPivotKeyBound();

                auto [relativeOldTabletIndex, endRelativeOldTabletIndex] = GetIntersectingTablets(
                    TRange(oldPivotKeyBounds.begin(), std::prev(oldPivotKeyBounds.end())),
                    TReadRange{
                        NChunkClient::TReadLimit(lowerPivot),
                        NChunkClient::TReadLimit(upperPivot.Invert())
                    },
                    comparator);
                for (; relativeOldTabletIndex < endRelativeOldTabletIndex; ++relativeOldTabletIndex) {
                    originatorTablets.emplace_back(
                        oldTabletIds[relativeOldTabletIndex],
                        GetOrDefault(inheritedTabletSizes[relativeNewTabletIndex], relativeOldTabletIndex),
                        oldTabletSizes[relativeOldTabletIndex]);
                }
            }

            for (auto* chunkView : temporarilyReferencedChunkViews) {
                if (objectManager->UnrefObject(chunkView) == 0) {
                    YT_TLOG_DEBUG("Temporarily referenced chunk view dropped during reshard")
                        .With("ChunkViewId", chunkView->GetId());
                }
            }
        } else {
            auto cloneTabletChunkList = [&] (EChunkListContentType contentType, int tabletIndex) {
                auto* oldChunkList = oldRootChunkLists[contentType]->Children()[tabletIndex]->AsChunkList();
                auto* newChunkList = chunkManager->CloneTabletChunkList(oldChunkList);
                newTabletChunkLists[contentType].push_back(newChunkList);
            };

            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                for (int index = firstTabletIndex; index < firstTabletIndex + std::min(oldTabletCount, newTabletCount); ++index) {
                    cloneTabletChunkList(contentType, index);
                }
            }

            // If the number of tablets increases, just leave the new trailing ones empty.
            // If the number of tablets decreases, merge the original trailing ones.
            if (oldTabletCount > newTabletCount) {
                auto getTrailingChunks = [&] (EChunkListContentType contentType, int firstIndex, int lastIndex) {
                    std::vector<TChunkRawPtr> chunks;
                    for (int index = firstIndex; index <= lastIndex; ++index) {
                        auto* trailingChunkList = oldRootChunkLists[contentType]->Children()[index]->AsChunkList();
                        EnumerateChunksInChunkTree(trailingChunkList, &chunks);
                    }

                    std::vector<TChunkTreeRawPtr> chunkTrees;
                    chunkTrees.reserve(chunks.size());
                    for (auto chunk : chunks) {
                        chunkTrees.push_back(TChunkTreeRawPtr(chunk));
                    }
                    return chunkTrees;
                };

                YT_VERIFY(newTabletCount == std::ssize(newTabletChunkLists[EChunkListContentType::Main]));
                YT_VERIFY(newTabletCount == std::ssize(newTabletChunkLists[EChunkListContentType::Hunk]));

                auto mainTabletTrailingChunks = getTrailingChunks(
                    EChunkListContentType::Main,
                    firstTabletIndex + newTabletCount,
                    lastTabletIndex);
                auto* mainTabletChunkList = newTabletChunkLists[EChunkListContentType::Main].back()->AsChunkList();
                chunkManager->AttachToChunkList(mainTabletChunkList, mainTabletTrailingChunks);

                // NB: Here we also include hunk chunks of the last remaining tablet and we simply
                // reconstruct it so that we can guarantee uniqueness of the hunk chunks within it.
                auto hunkTabletTrailingChunks = getTrailingChunks(
                    EChunkListContentType::Hunk,
                    firstTabletIndex + newTabletCount - 1,
                    lastTabletIndex);
                SortUnique(hunkTabletTrailingChunks, TObjectIdComparer());
                auto* newLastHunkTabletChunkList = chunkManager->CreateChunkList(EChunkListKind::Hunk);
                chunkManager->AttachToChunkList(newLastHunkTabletChunkList, hunkTabletTrailingChunks);
                // TODO(babenko): fix properly in YT-26056
                objectManager->RefObject(newTabletChunkLists[EChunkListContentType::Hunk].back());
                objectManager->UnrefObject(newTabletChunkLists[EChunkListContentType::Hunk].back());
                newTabletChunkLists[EChunkListContentType::Hunk].back() = newLastHunkTabletChunkList;
            } else {
                YT_VERIFY(
                    newTabletCumulativeDataWeights.empty() ||
                    ssize(newTabletCumulativeDataWeights) == newTabletCount - oldTabletCount);

                for (int index = oldTabletCount; index < newTabletCount; ++index) {
                    auto* newMainChunkList = chunkManager->CreateChunkList(EChunkListKind::OrderedDynamicTablet);
                    auto* newHunkChunkList = chunkManager->CreateChunkList(EChunkListKind::Hunk);

                    auto* tablet = newTablets[index]->As<TTablet>();
                    auto cumulativeDataWeight = newTabletCumulativeDataWeights.empty()
                        ? 0
                        : newTabletCumulativeDataWeights[index - oldTabletCount];
                    InitializeOrderedTabletChunkListStatistics(
                        newMainChunkList,
                        tablet->GetTrimmedRowCount(),
                        cumulativeDataWeight);

                    newTabletChunkLists[EChunkListContentType::Main].push_back(newMainChunkList);
                    newTabletChunkLists[EChunkListContentType::Hunk].push_back(newHunkChunkList);
                }
            }

            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                YT_VERIFY(std::ssize(newTabletChunkLists[contentType]) == newTabletCount);
            }
        }

        // Update tablet chunk lists.
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            auto updateChunkListStatisticsIncrementally = contentType != EChunkListContentType::Hunk;

            if (!updateChunkListStatisticsIncrementally) {
                newRootChunkLists[contentType]->CopyHunkStatistics(oldRootChunkLists[contentType]);
            }

            const auto& oldTabletChunkLists = oldRootChunkLists[contentType]->Children();
            chunkManager->AttachToChunkList(
                newRootChunkLists[contentType],
                TRange(oldTabletChunkLists).Slice(0, firstTabletIndex),
                updateChunkListStatisticsIncrementally);
            chunkManager->AttachToChunkList(
                newRootChunkLists[contentType],
                newTabletChunkLists[contentType],
                updateChunkListStatisticsIncrementally);
            chunkManager->AttachToChunkList(
                newRootChunkLists[contentType],
                TRange(oldTabletChunkLists).Slice(lastTabletIndex + 1, oldTabletChunkLists.size()),
                updateChunkListStatisticsIncrementally);
        }

        // Replace root chunk list.
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            table->SetChunkList(contentType, newRootChunkLists[contentType]);
            newRootChunkLists[contentType]->AddOwningNode(table);
            oldRootChunkLists[contentType]->RemoveOwningNode(table);
        }
    }

    void ReshardHunkStorage(
        THunkStorageNode* hunkStorage,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount) override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        auto* oldRootChunkList = hunkStorage->GetChunkList();
        auto* newRootChunkList = chunkManager->CreateChunkList(EChunkListKind::HunkStorageRoot);
        std::vector<TChunkTreeRawPtr> newTabletChunkLists;
        newTabletChunkLists.reserve(newTabletCount);
        for (int index = 0; index < newTabletCount; ++index) {
            auto* newTabletChunkList = chunkManager->CreateChunkList(EChunkListKind::HunkTablet);
            newTabletChunkLists.push_back(newTabletChunkList);
        }

        const auto& oldTabletChunkLists = oldRootChunkList->Children();

        chunkManager->AttachToChunkList(
            newRootChunkList,
            TRange(oldTabletChunkLists).Slice(0, firstTabletIndex));

        chunkManager->AttachToChunkList(newRootChunkList, newTabletChunkLists);

        chunkManager->AttachToChunkList(
            newRootChunkList,
            TRange(oldTabletChunkLists).Slice(lastTabletIndex + 1,  oldTabletChunkLists.size()));

        oldRootChunkList->RemoveOwningNode(hunkStorage);
        hunkStorage->SetChunkList(newRootChunkList);
        newRootChunkList->AddOwningNode(hunkStorage);
    }

    int ThrottleTabletStoresUpdate(
        const std::string& bundleName,
        ETabletStoresUpdateReason updateReason,
        const std::vector<int>& storeCounts) override
    {
        YT_ASSERT_INVOKER_AFFINITY(StoresUpdateThrottlerInvoker_);

        for (auto [index, storeCount] : Enumerate(storeCounts)) {
            if (!StoresUpdateThrottler_->TryAcquire(bundleName, updateReason, storeCount)) {
                return index;
            }
        }

        return ssize(storeCounts);
    }

    void PrepareUpdateTabletStores(
        TTablet* tablet,
        NProto::TReqUpdateTabletStores* request) override
    {
        auto validateStoreType = [&] (TObjectId id, TStringBuf action) {
            auto type = TypeFromId(id);
            if (!IsChunkTabletStoreType(type) &&
                !IsDynamicTabletStoreType(type) &&
                type != EObjectType::ChunkView)
            {
                THROW_ERROR_EXCEPTION("Cannot %v store %v of type %Qlv",
                    action,
                    id,
                    type);
            }
        };

        auto validateHunkChunkType = [&] (TChunkId id, TStringBuf action) {
            auto type = TypeFromId(id);
            if (!IsPhysicalChunkType(type)) {
                THROW_ERROR_EXCEPTION("Cannot %v hunk chunk %v of type %Qlv",
                    action,
                    id,
                    type);
            }
        };

        for (const auto& descriptor : request->stores_to_add()) {
            validateStoreType(FromProto<TObjectId>(descriptor.store_id()), "attach");
        }

        for (const auto& descriptor : request->stores_to_remove()) {
            validateStoreType(FromProto<TObjectId>(descriptor.store_id()), "detach");
        }

        for (const auto& descriptor : request->hunk_chunks_to_add()) {
            validateHunkChunkType(FromProto<TChunkId>(descriptor.chunk_id()), "attach");
        }

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (const auto& descriptor : request->hunk_chunks_to_remove()) {
            auto chunkId = FromProto<TChunkId>(descriptor.chunk_id());
            validateHunkChunkType(chunkId, "detach");

            auto* chunk = chunkManager->GetChunkOrThrow(chunkId);
            if (!tablet->GetHunkChunkList()->HasChild(chunk)) {
                THROW_ERROR_EXCEPTION("Hunk chunk %v does not belong to tablet %v",
                    chunkId,
                    tablet->GetId());
            }
        }

        auto* table = tablet->GetTable();
        if (table->IsPhysicallySorted()) {
            PrepareUpdateTabletStoresSorted(tablet, request);
        } else {
            PrepareUpdateTabletStoresOrdered(tablet, request);
        }
    }

    NLogging::TLoggingTagList CommitUpdateTabletStores(
        TTablet* tablet,
        NTransactionServer::TTransaction* transaction,
        NProto::TReqUpdateTabletStores* request,
        NTabletClient::ETabletStoresUpdateReason updateReason) override
    {
        auto* table = tablet->GetTable();

        TWallTimer timer;
        auto counters = GetCounters(updateReason, table);
        auto updateTime = Finally([&] {
            counters->UpdateTabletStoresTime.Add(timer.GetElapsedTime());
        });

        // Collect all changes first.
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        // Dynamic stores are also possible.
        std::vector<TChunkTreeRawPtr> chunksToAttach;
        i64 attachedRowCount = 0;
        auto lastCommitTimestamp = table->GetLastCommitTimestamp();

        TChunk* flushedChunk = nullptr;

        auto validateChunkAttach = [&] (TChunk* chunk) {
            if (!IsObjectAlive(chunk)) {
                YT_TLOG_ALERT("Attempt to attach a zombie chunk")
                    .With("ChunkId", chunk->GetId());
            }
            if (!IsJournalChunkType(chunk->GetType()) && chunk->HasParents()) {
                YT_TLOG_ALERT("Attempt to attach a chunk that already has a parent")
                    .With("ChunkId", chunk->GetId());
            }
        };

        for (const auto& descriptor : request->stores_to_add()) {
            auto storeId = FromProto<TStoreId>(descriptor.store_id());
            auto type = TypeFromId(storeId);
            if (IsChunkTabletStoreType(type)) {
                auto* chunk = chunkManager->GetChunkOrThrow(storeId);
                validateChunkAttach(chunk);
                auto miscExt = chunk->ChunkMeta()->FindExtension<TMiscExt>();
                if (miscExt && miscExt->has_max_timestamp()) {
                    lastCommitTimestamp = std::max(lastCommitTimestamp, static_cast<TTimestamp>(miscExt->max_timestamp()));
                }

                attachedRowCount += chunk->GetRowCount();
                chunksToAttach.push_back(chunk);
            } else if (IsDynamicTabletStoreType(type)) {
                if (IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
                    YT_TLOG_ALERT("Attempt to attach dynamic store to a table with readable dynamic stores")
                        .With("TableId", table->GetId())
                        .With("TabletId", tablet->GetId())
                        .With("StoreId", storeId)
                        .With("Reason", updateReason);
                }
            } else {
                YT_ABORT();
            }
        }

        std::vector<TChunkTreeRawPtr> hunkChunksToAttach;
        hunkChunksToAttach.reserve(request->hunk_chunks_to_add_size());
        for (const auto& descriptor : request->hunk_chunks_to_add()) {
            auto chunkId = FromProto<TChunkId>(descriptor.chunk_id());
            auto* chunk = chunkManager->GetChunkOrThrow(chunkId);
            validateChunkAttach(chunk);
            hunkChunksToAttach.push_back(chunk);
        }

        if (updateReason == ETabletStoresUpdateReason::Flush) {
            YT_VERIFY(request->stores_to_add_size() <= 1);
            if (request->stores_to_add_size() == 1) {
                flushedChunk = chunksToAttach[0]->AsChunk();
            }

            if (request->request_dynamic_store_id()) {
                auto storeId = ReplaceTypeInId(
                    transaction->GetId(),
                    table->IsPhysicallySorted()
                        ? EObjectType::SortedDynamicTabletStore
                        : EObjectType::OrderedDynamicTabletStore);
                auto* dynamicStore = CreateDynamicStore(tablet, storeId);
                chunksToAttach.push_back(dynamicStore);
                YT_TLOG_DEBUG("Dynamic store attached to tablet during flush")
                    .With("TableId", table->GetId())
                    .With("TabletId", tablet->GetId())
                    .With("StoreId", storeId);
            }
        }

        {
            auto prolongationCookie = TChunkProlongationCookie(tablet->GetId());
            for (const auto& protoRemovedChunk : request->prolonged_chunks_to_remove()) {
                auto chunkId = FromProto<TChunkId>(protoRemovedChunk);
                chunkManager->ExpireProlongedChunk(chunkId, prolongationCookie);
                auto erasedCount = tablet->ProlongedChunks().erase(chunkId);

                YT_TLOG_ALERT_IF(erasedCount == 0,
                    "Expired prolonged chunk already missing from tablet state on master")
                    .With("TabletId", tablet->GetId())
                    .With("ChunkId", chunkId);
            }

            auto prolongationInstant = GetCurrentMutationContext()->GetTimestamp();
            for (const auto& protoProlongedChunk : request->prolonged_chunks_to_add()) {
                auto chunkId = FromProto<TChunkId>(protoProlongedChunk);
                auto [_, inserted] = tablet->ProlongedChunks().insert(chunkId);

                if (inserted) {
                    chunkManager->ProlongChunk(chunkId, prolongationCookie, prolongationInstant);
                } else {
                    YT_TLOG_DEBUG("Prolonged chunk already present in tablet state on master")
                        .With("TabletId", tablet->GetId())
                        .With("ChunkId", chunkId);
                }
            }
        }

        // Chunk views are also possible.
        std::vector<TChunkTreeRawPtr> chunksOrViewsToDetach;
        i64 detachedRowCount = 0;
        bool flatteningRequired = false;
        for (const auto& descriptor : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(descriptor.store_id());
            if (IsChunkTabletStoreType(TypeFromId(storeId))) {
                auto* chunk = chunkManager->GetChunkOrThrow(storeId);
                detachedRowCount += chunk->GetRowCount();
                chunksOrViewsToDetach.push_back(chunk);
                flatteningRequired |= !CanUnambiguouslyDetachChild(tablet->GetChunkList(), chunk);
            } else if (TypeFromId(storeId) == EObjectType::ChunkView) {
                auto* chunkView = chunkManager->GetChunkViewOrThrow(storeId);
                auto* chunk = chunkView->GetUnderlyingTree()->AsChunk();
                detachedRowCount += chunk->GetRowCount();
                chunksOrViewsToDetach.push_back(chunkView);
                flatteningRequired |= !CanUnambiguouslyDetachChild(tablet->GetChunkList(), chunkView);
            } else if (IsDynamicTabletStoreType(TypeFromId(storeId))) {
                if (auto* dynamicStore = chunkManager->FindDynamicStore(storeId)) {
                    YT_VERIFY(updateReason == ETabletStoresUpdateReason::Flush);
                    dynamicStore->SetFlushedChunk(flushedChunk);
                    if (!table->IsSorted()) {
                        // NB: Dynamic stores at the end of the chunk list do not contribute to row count,
                        // so the logical row count of the chunk list is exactly the number of rows
                        // in all tablet chunks.
                        dynamicStore->SetTableRowIndex(tablet->GetChunkList()->Statistics().LogicalRowCount);
                    }
                    chunksOrViewsToDetach.push_back(dynamicStore);
                }
            } else {
                YT_ABORT();
            }
        }

        std::vector<TChunkTreeRawPtr> hunkChunksToDetach;
        hunkChunksToDetach.reserve(request->hunk_chunks_to_remove_size());
        for (const auto& descriptor : request->hunk_chunks_to_remove()) {
            auto chunkId = FromProto<TStoreId>(descriptor.chunk_id());
            auto* chunk = chunkManager->GetChunkOrThrow(chunkId);
            hunkChunksToDetach.push_back(chunk);
        }

        // Update last commit timestamp.
        table->SetLastCommitTimestamp(lastCommitTimestamp);

        // Copy chunk trees if somebody holds a reference or if children cannot be detached unambiguously.
        CopyChunkListsIfShared(table, tablet->GetIndex(), tablet->GetIndex(), flatteningRequired);

        // Apply all requested changes.
        auto* tabletChunkList = tablet->GetChunkList();

        if (!table->IsPhysicallySorted() &&
            IsDynamicStoreReadEnabled(table, GetDynamicConfig()) &&
            updateReason == ETabletStoresUpdateReason::Flush)
        {
            // NB: Flushing ordered tablet requires putting a certain chunk in place of a certain dynamic store.

            const auto& children = tabletChunkList->Children();
            YT_VERIFY(!children.empty());

            auto* dynamicStoreToRemove = chunksOrViewsToDetach[0]->AsDynamicStore();
            int firstDynamicStoreIndex = GetFirstDynamicStoreIndex(tabletChunkList);
            YT_VERIFY(dynamicStoreToRemove == children[firstDynamicStoreIndex]);

            std::vector<TChunkTreeRawPtr> allDynamicStores(
                children.begin() + firstDynamicStoreIndex,
                children.end());

            // +2 is due to that the accounting is not very precise at the node part.
            if (allDynamicStores.size() > NTabletNode::DynamicStoreCountLimit + 2) {
                YT_TLOG_ALERT("Too many dynamic stores in ordered tablet chunk list")
                    .With("TableId", table->GetId())
                    .With("TabletId", tablet->GetId())
                    .With("ChunkListId", tabletChunkList->GetId())
                    .With("DynamicStoreCount", allDynamicStores.size())
                    .With("Limit", NTabletNode::DynamicStoreCountLimit + 2);
            }

            chunkManager->DetachFromChunkList(
                tabletChunkList,
                allDynamicStores,
                EChunkDetachPolicy::OrderedTabletSuffix);

            if (flushedChunk) {
                chunkManager->AttachToChunkList(tabletChunkList, {flushedChunk});
            }

            allDynamicStores.erase(allDynamicStores.begin());
            chunkManager->AttachToChunkList(tabletChunkList, allDynamicStores);

            if (request->request_dynamic_store_id()) {
                auto* dynamicStoreToAdd = chunksToAttach.back()->AsDynamicStore();
                chunkManager->AttachToChunkList(tabletChunkList, {dynamicStoreToAdd});
            }
        } else {
            AttachChunksToTablet(tablet, chunksToAttach);
            DetachChunksFromTablet(
                tablet,
                chunksOrViewsToDetach,
                updateReason == ETabletStoresUpdateReason::Trim
                    ? EChunkDetachPolicy::OrderedTabletPrefix
                    : EChunkDetachPolicy::SortedTablet);
        }

        AttachChunksToTablet(tablet, hunkChunksToAttach);

        // COMPAT(akozhikhov): Now we have proper check in Prepare, drop this next version.
        Y_UNUSED(EMasterReign::ValidateHunkChunksRemovalDuringPrepare);
        std::erase_if(hunkChunksToDetach, [&] (TChunkTreeRawPtr chunk) {
            if (HasParent(chunk, GetTabletChildParent(tablet, chunk))) {
                return false;
            }

            YT_LOG_ALERT("Hunk chunk to detach does not belong to tablet; skipped "
                "(TableId: %v, TabletId: %v, ChunkId: %v, UpdateReason: %v)",
                table->GetId(),
                tablet->GetId(),
                chunk->GetId(),
                updateReason);

            return true;
        });

        DetachChunksFromTablet(
            tablet,
            hunkChunksToDetach,
            table->IsPhysicallySorted()
                ? EChunkDetachPolicy::SortedTablet
                : EChunkDetachPolicy::OrderedTabletHunk);

        // Unstage just attached chunks.
        for (auto chunk : chunksToAttach) {
            if (IsChunkTabletStoreType(chunk->GetType())) {
                chunkManager->UnstageChunk(chunk->AsChunk());
            }
        }

        // Requisition update pursues two goals: updating resource usage and
        // setting requisitions to correct values. The latter is required both
        // for detached chunks (for obvious reasons) and attached chunks
        // (because the protocol doesn't allow for creating chunks with correct
        // requisitions from the start).
        for (auto chunk : chunksToAttach) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }
        for (auto chunk : chunksOrViewsToDetach) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }
        for (auto chunk : hunkChunksToAttach) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }
        for (auto chunk : hunkChunksToDetach) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }

        counters->UpdateTabletStoresStoreCount.Increment(chunksToAttach.size() + chunksOrViewsToDetach.size());
        counters->UpdateTabletStoresHunkChunkCount.Increment(hunkChunksToAttach.size() + hunkChunksToDetach.size());

        if (request->throttle_at_master() && IsLeader()) {
            auto bundle = table->GetTabletCellBundle();
            BIND(&IStoresUpdateThrottler::Acquire, StoresUpdateThrottler_)
                .Via(StoresUpdateThrottlerInvoker_)
                .Run(
                    bundle ? bundle->GetName() : "",
                    updateReason,
                    ssize(chunksToAttach) + ssize(hunkChunksToAttach));
        }

        return NLogging::TLoggingTagList()
            .With("AttachedChunkIds", MakeFormattableView(chunksToAttach, TObjectIdFormatter()))
            .With("DetachedChunkOrViewIds", MakeFormattableView(chunksOrViewsToDetach, TObjectIdFormatter()))
            .With("AttachedHunkChunkIds", MakeFormattableView(hunkChunksToAttach, TObjectIdFormatter()))
            .With("DetachedHunkChunkIds", MakeFormattableView(hunkChunksToDetach, TObjectIdFormatter()))
            .With("AttachedRowCount", attachedRowCount)
            .With("DetachedRowCount", detachedRowCount)
            .With("UpdateReason", updateReason);
    }

    NLogging::TLoggingTagList CommitUpdateHunkTabletStores(
        THunkTablet* tablet,
        NProto::TReqUpdateHunkTabletStores* request) override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        std::vector<TChunkTreeRawPtr> chunksToAdd;
        chunksToAdd.reserve(request->stores_to_add_size());
        for (const auto& storeToAdd : request->stores_to_add()) {
            auto chunkId = FromProto<NChunkClient::TSessionId>(storeToAdd.session_id()).ChunkId;
            auto* chunk = chunkManager->FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                YT_TLOG_ALERT("Requested to attach dead chunk to hunk tablet; ignored")
                    .With("ChunkId", chunkId)
                    .With("TabletId", tablet->GetId())
                    .With("HunkStorageId", tablet->GetOwner()->GetId());
                continue;
            }

            chunksToAdd.push_back(chunk);
        }

        AttachChunksToTablet(tablet, chunksToAdd);

        std::vector<TChunkTreeRawPtr> chunksToRemove;
        chunksToRemove.reserve(request->stores_to_remove_size());
        for (const auto& storeToRemove : request->stores_to_remove()) {
            auto chunkId = FromProto<TChunkId>(storeToRemove.store_id());
            auto* chunk = chunkManager->FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                YT_TLOG_ALERT("Requested to detach dead chunk from hunk tablet; ignored")
                    .With("ChunkId", chunkId)
                    .With("TabletId", tablet->GetId())
                    .With("HunkStorageId", tablet->GetOwner()->GetId());
                continue;
            }

            chunksToRemove.push_back(chunk);
        }

        DetachChunksFromTablet(tablet, chunksToRemove, EChunkDetachPolicy::HunkTablet);

        std::vector<TChunk*> chunksToMarkSealable;
        for (const auto& chunkToMarkSealable : request->stores_to_mark_sealable()) {
            auto chunkId = FromProto<TChunkId>(chunkToMarkSealable.store_id());
            auto* chunk = chunkManager->FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                YT_TLOG_ALERT("Requested to mark dead chunk as sealable; ignored")
                    .With("ChunkId", chunkId)
                    .With("TabletId", tablet->GetId())
                    .With("HunkStorageId", tablet->GetOwner()->GetId());
                continue;
            }

            chunksToMarkSealable.push_back(chunk);
        }

        for (auto* chunk : chunksToMarkSealable) {
            chunk->SetSealable(true);
            chunkManager->ScheduleChunkSeal(chunk);
        }

        for (auto chunk : chunksToAdd) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }
        for (auto chunk : chunksToRemove) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunk);
        }

        return NLogging::TLoggingTagList()
            .With("AddedChunkIds", MakeFormattableView(chunksToAdd, TObjectIdFormatter()))
            .With("RemovedChunkIds", MakeFormattableView(chunksToRemove, TObjectIdFormatter()))
            .With("MarkSealableChunkIds", MakeFormattableView(chunksToMarkSealable, TObjectIdFormatter()));
    }

    void MakeTableDynamic(NTableServer::TTableNode* table, i64 cumulativeDataWeight) override
    {
        auto* oldChunkList = table->GetChunkList();
        auto* oldHunkChunkList = table->GetHunkChunkList();

        auto chunks = EnumerateChunksInChunkTree(oldChunkList);

        // Compute last commit timestamp.
        auto lastCommitTimestamp = MinTimestamp;
        for (auto chunk : chunks) {
            auto miscExt = chunk->ChunkMeta()->FindExtension<TMiscExt>();
            if (miscExt && miscExt->has_max_timestamp()) {
                lastCommitTimestamp = std::max(lastCommitTimestamp, static_cast<TTimestamp>(miscExt->max_timestamp()));
            }
        }

        table->SetLastCommitTimestamp(lastCommitTimestamp);

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        auto* newChunkList = chunkManager->CreateChunkList(table->IsPhysicallySorted()
            ? EChunkListKind::SortedDynamicRoot
            : EChunkListKind::OrderedDynamicRoot);
        table->SetChunkList(newChunkList);
        newChunkList->AddOwningNode(table);

        auto* newHunkChunkList = chunkManager->CreateChunkList(EChunkListKind::HunkRoot);
        table->SetHunkChunkList(newHunkChunkList);
        newHunkChunkList->AddOwningNode(table);

        auto* tabletChunkList = chunkManager->CreateChunkList(table->IsPhysicallySorted()
            ? EChunkListKind::SortedDynamicTablet
            : EChunkListKind::OrderedDynamicTablet);
        if (table->IsPhysicallySorted()) {
            tabletChunkList->SetPivotKey(EmptyKey());
        } else {
            auto* tablet = table->Tablets()[0]->As<TTablet>();
            InitializeOrderedTabletChunkListStatistics(
                tabletChunkList,
                tablet->GetTrimmedRowCount(),
                cumulativeDataWeight);
        }
        chunkManager->AttachToChunkList(newChunkList, {tabletChunkList});

        std::vector<TChunkTreeRawPtr> chunkTrees(chunks.begin(), chunks.end());
        chunkManager->AttachToChunkList(tabletChunkList, chunkTrees);

        oldChunkList->RemoveOwningNode(table);

        auto* tabletHunkChunkList = chunkManager->CreateChunkList(EChunkListKind::Hunk);
        chunkManager->AttachToChunkList(newHunkChunkList, {tabletHunkChunkList});

        if (oldHunkChunkList) {
            auto hunkChunks = EnumerateChunksInChunkTree(oldHunkChunkList);

            // NB: In static tables it is guaranteed that we can only have single hunk root and single hunk chunk list.
            std::vector<TChunkTreeRawPtr> hunkChunkTrees(hunkChunks.begin(), hunkChunks.end());
            chunkManager->AttachToChunkList(tabletHunkChunkList, hunkChunkTrees);

            oldHunkChunkList->RemoveOwningNode(table);
        }
    }

    void MakeTableStatic(NTableServer::TTableNode* table) override
    {
        auto* oldChunkList = table->GetChunkList();
        auto* oldHunkChunkList = table->GetHunkChunkList();

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto* newChunkList = chunkManager->CreateChunkList(EChunkListKind::Static);

        table->SetChunkList(newChunkList);
        newChunkList->AddOwningNode(table);

        auto chunks = EnumerateChunksInChunkTree(oldChunkList);
        chunkManager->AttachToChunkList(newChunkList, std::vector<TChunkTreeRawPtr>{chunks.begin(), chunks.end()});

        auto hunkChunks = EnumerateChunksInChunkTree(oldHunkChunkList);
        if (hunkChunks.empty()) {
            table->SetHunkChunkList(nullptr);
        } else {
            auto* newHunkRootChunkList = chunkManager->CreateChunkList(EChunkListKind::HunkRoot);
            table->SetHunkChunkList(newHunkRootChunkList);
            newHunkRootChunkList->AddOwningNode(table);

            auto* newHunkChunkList = chunkManager->CreateChunkList(EChunkListKind::Hunk);
            chunkManager->AttachToChunkList(newHunkRootChunkList, {newHunkChunkList});

            std::vector<TChunkTreeRawPtr> hunkChunkTrees(hunkChunks.begin(), hunkChunks.end());
            SortUnique(hunkChunkTrees, TObjectIdComparer());
            chunkManager->AttachToChunkList(newHunkChunkList, hunkChunkTrees);
        }

        oldChunkList->RemoveOwningNode(table);
        oldHunkChunkList->RemoveOwningNode(table);
    }

    void SetTabletEdenStoreIds(TTablet* tablet, std::vector<TStoreId> edenStoreIds) override
    {
        i64 masterMemoryUsageDelta = -static_cast<i64>(tablet->EdenStoreIds().size() * sizeof(TStoreId));
        if (edenStoreIds.size() <= EdenStoreIdsSizeLimit) {
            tablet->EdenStoreIds() = std::move(edenStoreIds);
            tablet->EdenStoreIds().shrink_to_fit();
        } else {
            tablet->EdenStoreIds() = {};
        }
        masterMemoryUsageDelta += tablet->EdenStoreIds().size() * sizeof(TStoreId);

        auto* table = tablet->GetTable();
        table->SetTabletMasterMemoryUsage(
            table->GetTabletMasterMemoryUsage() + masterMemoryUsageDelta);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateMasterMemoryUsage(table);
    }

    void DetachChunksFromTablet(
        TTabletBase* tablet,
        const std::vector<TChunkTreeRawPtr>& chunkTrees,
        EChunkDetachPolicy policy) override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        if (policy == EChunkDetachPolicy::OrderedTabletPrefix ||
            policy == EChunkDetachPolicy::OrderedTabletSuffix ||
            policy == EChunkDetachPolicy::OrderedTabletHunk)
        {
            auto* chunkList = policy == EChunkDetachPolicy::OrderedTabletHunk
                ? tablet->GetHunkChunkList()
                : tablet->GetChunkList();
            chunkManager->DetachFromChunkList(chunkList, chunkTrees, policy);
            return;
        }

        YT_VERIFY(
            policy == EChunkDetachPolicy::SortedTablet ||
            policy == EChunkDetachPolicy::HunkTablet);

        // Ensure deteministic ordering of keys.
        std::map<TChunkList*, std::vector<TChunkTreeRawPtr>, TObjectIdComparer> childrenByParent;
        for (auto child : chunkTrees) {
            auto* parent = GetTabletChildParent(tablet, child);
            YT_VERIFY(HasParent(child, parent));
            childrenByParent[parent].push_back(child);
        }

        for (const auto& [parent, children] : childrenByParent) {
            chunkManager->DetachFromChunkList(parent, children, policy);
            PruneEmptySubtabletChunkList(parent);
        }
    }

    void WrapWithClipTimestampChunkViews(TTablet* tablet, TTimestamp maxClipTimestamp, bool isBackup) override
    {
        YT_VERIFY(tablet->GetState() == ETabletState::Unmounted);

        if (!maxClipTimestamp) {
            YT_TLOG_ALERT("Attempted to clip table by null timestamp")
                .With("TableId", tablet->GetTable()->GetId())
                .With("TabletId", tablet->GetId())
                .With("IsBackup", isBackup);
        }

        bool needFlatten = false;
        auto* chunkList = tablet->GetChunkList();
        for (auto child : chunkList->Children()) {
            if (child->GetType() == EObjectType::ChunkList) {
                needFlatten = true;
                break;
            }
        }

        auto* table = tablet->GetTable();
        CopyChunkListsIfShared(table, tablet->GetIndex(), tablet->GetIndex(), needFlatten);

        auto oldStatistics = tablet->GetTabletStatistics();
        table->DiscountTabletStatistics(oldStatistics);

        chunkList = tablet->GetChunkList();
        std::vector<TChunkTreeRawPtr> storesToDetach;
        std::vector<TChunkTreeRawPtr> storesToAttach;

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto& transactionManager = Bootstrap_->GetTransactionManager();

        for (auto store : chunkList->Children()) {
            TTimestamp minTimestamp = MinTimestamp;
            TTimestamp maxTimestamp = MaxTimestamp;

            auto takeTimestampsFromChunk = [&] (const TChunk* chunk) {
                auto miscExt = chunk->ChunkMeta()->FindExtension<TMiscExt>();
                if (miscExt) {
                    if (miscExt->has_min_timestamp()) {
                        minTimestamp = FromProto<NTransactionClient::TTimestamp>(miscExt->min_timestamp());
                    }
                    if (miscExt->has_max_timestamp()) {
                        maxTimestamp = FromProto<NTransactionClient::TTimestamp>(miscExt->max_timestamp());
                    }
                }
            };

            if (IsChunkTabletStoreType(store->GetType())) {
                takeTimestampsFromChunk(store->AsChunk());
            } else if (store->GetType() == EObjectType::ChunkView) {
                auto* chunkView = store->AsChunkView();

                if (auto transactionId = chunkView->GetTransactionId()) {
                    auto overrideTimestamp = transactionManager->GetTimestampHolderTimestamp(transactionId);
                    minTimestamp = overrideTimestamp;
                    maxTimestamp = overrideTimestamp;
                } else {
                    auto underlyingTree = chunkView->GetUnderlyingTree();
                    YT_VERIFY(IsChunkTabletStoreType(underlyingTree->GetType()));
                    takeTimestampsFromChunk(underlyingTree->AsChunk());
                }
            }

            if (maxTimestamp <= maxClipTimestamp) {
                continue;
            }

            storesToDetach.push_back(store);

            YT_VERIFY(isBackup || !IsDynamicTabletStoreType(store->GetType()));

            if (IsDynamicTabletStoreType(store->GetType()) &&
                !tablet->BackupCutoffDescriptor()->DynamicStoreIdsToKeep.contains(store->GetId()))
            {
                continue;
            }

            if (minTimestamp <= maxClipTimestamp) {
                auto* wrappedStore = chunkManager->CreateChunkView(
                    store,
                    TChunkViewModifier().WithMaxClipTimestamp(maxClipTimestamp));
                storesToAttach.push_back(wrappedStore);
            }
        }

        chunkManager->DetachFromChunkList(chunkList, storesToDetach, EChunkDetachPolicy::SortedTablet);
        chunkManager->AttachToChunkList(chunkList, storesToAttach);

        auto newStatistics = tablet->GetTabletStatistics();
        table->AccountTabletStatistics(newStatistics);
    }

    TError PromoteFlushedDynamicStores(TTablet* tablet) override
    {
        if (auto error = CheckAllDynamicStoresFlushed(tablet); !error.IsOK()) {
            return error;
        }

        YT_VERIFY(tablet->GetState() == ETabletState::Unmounted);

        auto* table = tablet->GetTable();
        CopyChunkListsIfShared(table, tablet->GetIndex(), tablet->GetIndex());
        auto* chunkList = tablet->GetChunkList();

        auto oldStatistics = tablet->GetTabletStatistics();
        table->DiscountTabletStatistics(oldStatistics);

        std::vector<TChunkTreeRawPtr> storesToDetach;
        std::vector<TChunkTreeRawPtr> storesToAttach;

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        for (auto store : chunkList->Children()) {
            if (store->GetType() == EObjectType::ChunkView) {
                auto* chunkView = store->AsChunkView();

                auto underlyingTree = chunkView->GetUnderlyingTree();
                if (!IsDynamicTabletStoreType(underlyingTree->GetType())) {
                    continue;
                }

                storesToDetach.push_back(chunkView);

                auto* dynamicStore = underlyingTree->AsDynamicStore();
                YT_VERIFY(dynamicStore->IsFlushed());

                if (const auto& chunk = dynamicStore->FlushedChunk()) {
                    // FIXME(ifsmirnov): chunk view is not always needed, check
                    // chunk min/max timestaps.
                    auto* wrappedStore = chunkManager->CreateChunkView(
                        chunk.Get(),
                        chunkView->Modifier());
                    storesToAttach.push_back(wrappedStore);
                }
            } else if (IsDynamicTabletStoreType(store->GetType())) {
                auto* dynamicStore = store->AsDynamicStore();
                YT_VERIFY(dynamicStore->IsFlushed());
                if (const auto& chunk = dynamicStore->FlushedChunk()) {
                    storesToAttach.push_back(chunk.Get());
                }
                storesToDetach.push_back(dynamicStore);
            }
        }

        std::vector<TChunkTreeRawPtr> referencedHunkChunks;
        auto collectReferencedHunkChunks = [&] (TChunk* chunk) {
            auto hunkChunks = GetReferencedHunkChunks(chunk);
            referencedHunkChunks.insert(
                referencedHunkChunks.end(),
                hunkChunks.begin(),
                hunkChunks.end());
        };

        for (auto store : storesToAttach) {
            switch (store->GetType()) {
                case EObjectType::Chunk:
                case EObjectType::ErasureChunk: {
                    collectReferencedHunkChunks(store->AsChunk());
                    break;
                }

                case EObjectType::ChunkView: {
                    auto* chunkView = store->AsChunkView();
                    auto underlyingTree = chunkView->GetUnderlyingTree();
                    YT_VERIFY(
                        underlyingTree->GetType() == EObjectType::Chunk ||
                        underlyingTree->GetType() == EObjectType::ErasureChunk);
                    collectReferencedHunkChunks(underlyingTree->AsChunk());
                    break;
                }

                default:
                    YT_ABORT();
            }
        }

        SortUnique(referencedHunkChunks, TObjectIdComparer());

        auto* hunkChunkList = tablet->GetHunkChunkList();
        std::vector<TChunkTreeRawPtr> hunkChunksToAttach;
        hunkChunksToAttach.reserve(referencedHunkChunks.size());
        for (auto hunkChunk : referencedHunkChunks) {
            if (!hunkChunkList->HasChild(hunkChunk)) {
                hunkChunksToAttach.push_back(hunkChunk);
            }
        }

        chunkManager->DetachFromChunkList(
            chunkList,
            storesToDetach,
            table->IsPhysicallySorted()
                ? EChunkDetachPolicy::SortedTablet
                : EChunkDetachPolicy::OrderedTabletSuffix);
        chunkManager->AttachToChunkList(chunkList, storesToAttach);

        if (!hunkChunksToAttach.empty()) {
            chunkManager->AttachToChunkList(hunkChunkList, hunkChunksToAttach);
        }

        auto newStatistics = tablet->GetTabletStatistics();
        table->AccountTabletStatistics(newStatistics);

        return {};
    }

    TError ApplyBackupCutoff(TTablet* tablet) override
    {
        if (!tablet->BackupCutoffDescriptor()) {
            return {};
        }

        auto backupMode = tablet->GetTable()->GetBackupMode();

        TError error;

        switch (backupMode) {
            case EBackupMode::OrderedStrongCommitOrdering:
            case EBackupMode::OrderedExact:
            case EBackupMode::OrderedAtLeast:
            case EBackupMode::OrderedAtMost:
            case EBackupMode::ReplicatedSorted:
                error = ApplyRowIndexBackupCutoff(tablet);
                break;

            case EBackupMode::SortedAsyncReplica:
                ApplyDynamicStoreListBackupCutoff(tablet);
                break;

            default:
                YT_ABORT();
        }

        return error;
    }

    TDynamicStore* CreateDynamicStore(TTablet* tablet, TDynamicStoreId hintId = NullObjectId) override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto id = GenerateDynamicStoreId(tablet, hintId);
        return chunkManager->CreateDynamicStore(id, tablet);
    }

private:
    const IStoresUpdateThrottlerPtr StoresUpdateThrottler_;
    const IInvokerPtr StoresUpdateThrottlerInvoker_;

    using TProfilerKey = std::tuple<std::optional<ETabletStoresUpdateReason>, std::string, bool>;
    THashMap<TProfilerKey, TProfilingCounters> Counters_;

    TProfilingCounters* GetCounters(std::optional<ETabletStoresUpdateReason> reason, TTabletOwnerBase* owner)
    {
        static TProfilingCounters nullCounters;
        if (IsRecovery()) {
            return &nullCounters;
        }

        // TODO(gritukan)
        if (!IsTableType(owner->GetType())) {
            return &nullCounters;
        }

        auto* table = owner->As<TTableNode>();
        auto cellBundle = table->GetTabletCellBundle();
        if (!cellBundle) {
            return &nullCounters;
        }

        if (!IsObjectAlive(table)) {
            return &nullCounters;
        }

        TProfilerKey key{reason, cellBundle->GetName(), table->IsPhysicallySorted()};
        auto it = Counters_.find(key);
        if (it != Counters_.end()) {
            return &it->second;
        }

        auto profiler = TabletServerProfiler()
            .WithSparse()
            .WithTag("tablet_cell_bundle", std::get<std::string>(key))
            .WithTag("table_type", table->IsPhysicallySorted() ? "sorted" : "ordered");

        if (reason) {
            profiler = profiler.WithTag("update_reason", FormatEnum(*reason));
        }

        it = Counters_.emplace(
            key,
            TProfilingCounters{profiler}).first;
        return &it->second;
    }

    const TDynamicTabletManagerConfigPtr& GetDynamicConfig() const
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->TabletManager;
    }

    void OnDynamicConfigChanged(const TDynamicClusterConfigPtr& /*oldConfig*/)
    {
        BIND(&IStoresUpdateThrottler::Reconfigure, StoresUpdateThrottler_)
            .Via(StoresUpdateThrottlerInvoker_)
            .Run(GetDynamicConfig()->StoresUpdateThrottler);
    }

    TError CheckAllDynamicStoresFlushed(TTablet* tablet)
    {
        auto makeError = [&] (const TDynamicStore* dynamicStore) {
            const auto* originalTablet = dynamicStore->GetTablet();
            const auto& originalTablePath = IsObjectAlive(originalTablet) && IsObjectAlive(originalTablet->GetTable())
                ? originalTablet->GetTable()->GetMountPath()
                : "";
            return TError("Cannot restore table from backup since "
                "dynamic store %v in tablet %v is not flushed",
                dynamicStore->GetId(),
                tablet->GetId())
                .With("original_table_path", originalTablePath)
                .With("table_id", tablet->GetTable()->GetId());
        };

        auto children = EnumerateStoresInChunkTree(tablet->GetChunkList());

        for (auto child : children) {
            if (child->GetType() == EObjectType::ChunkView) {
                auto underlyingTree = child->AsChunkView()->GetUnderlyingTree();
                if (IsDynamicTabletStoreType(underlyingTree->GetType()) &&
                    !underlyingTree->AsDynamicStore()->IsFlushed())
                {
                    return makeError(underlyingTree->AsDynamicStore());
                }
            } else if (IsDynamicTabletStoreType(child->GetType())) {
                const auto* dynamicStore = child->AsDynamicStore();
                if (!dynamicStore->IsFlushed()) {
                    return makeError(dynamicStore);
                }
            }
        }

        return {};
    }

    TError ApplyRowIndexBackupCutoff(TTablet* tablet)
    {
        auto* chunkList = tablet->GetChunkList();
        YT_VERIFY(chunkList->GetKind() == EChunkListKind::OrderedDynamicTablet);

        const auto& descriptor = *tablet->BackupCutoffDescriptor();

        if (tablet->GetTrimmedRowCount() > descriptor.CutoffRowIndex) {
            return TError(
                "Cannot backup ordered tablet %v since it is trimmed "
                "beyond cutoff row index",
                tablet->GetId())
                .With("tablet_id", tablet->GetId())
                .With("table_id", tablet->GetTable()->GetId())
                .With("trimmed_row_count", tablet->GetTrimmedRowCount())
                .With("cutoff_row_index", descriptor.CutoffRowIndex);
        }

        if (!descriptor.NextDynamicStoreId) {
            // Tablet was not mounted when the descriptor was generated by the node.
            // Either it is fully flushed, then this check succeeds; or it is is not
            // (so the descriptor was generated during freeze/unmount workflow) and we
            // have to abort the backup if some of the stores are not flushed.
            for (auto child : tablet->GetChunkList()->Children()) {
                if (child && IsDynamicTabletStoreType(child->GetType())) {
                    const auto* dynamicStore = child->AsDynamicStore();
                    if (!dynamicStore->IsFlushed()) {
                        return TError(
                            "Cannot backup ordered tablet %v since it is not fully flushed "
                            "and its origin was not mounted during the backup",
                            tablet->GetId())
                            .With("tablet_id", tablet->GetId())
                            .With("table_id", tablet->GetTable()->GetId());
                    }
                }
            }
        }

        // CopyChunkListsIfShared must be done before cutoff chunk index is calculated
        // because it omits trimmed chunks and thus may shift chunk indexes.
        CopyChunkListsIfShared(tablet->GetTable(), tablet->GetIndex(), tablet->GetIndex());
        chunkList = tablet->GetChunkList();

        int cutoffChildIndex = 0;
        const auto& children = chunkList->Children();
        const auto& statistics = chunkList->CumulativeStatistics();

        auto wrapInternalErrorAndLog = [&] (TError innerError) {
            innerError = innerError
                .With("table_id", tablet->GetTable()->GetId())
                .With("tablet_id", tablet->GetId())
                .With("cutoff_row_index", descriptor.CutoffRowIndex)
                .With("next_dynamic_store_id", descriptor.NextDynamicStoreId)
                .With("cutoff_child_index", cutoffChildIndex);
            auto error = TError("Cannot backup ordered tablet due to an internal error")
                .With(innerError);
            YT_TLOG_ALERT("Failed to perform backup cutoff")
                .With(error);
            return error;
        };

        bool hitDynamicStore = false;

        while (cutoffChildIndex < ssize(children)) {
            i64 cumulativeRowCount = statistics.GetPreviousSum(cutoffChildIndex).RowCount;
            auto child = children[cutoffChildIndex];

            if (child && child->GetId() == descriptor.NextDynamicStoreId) {
                if (cumulativeRowCount > descriptor.CutoffRowIndex) {
                    auto error = TError("Cumulative row count at the cutoff dynamic store "
                        "is greater than expected")
                        .With("cumulative_row_count", cumulativeRowCount);
                    return wrapInternalErrorAndLog(error);
                }

                hitDynamicStore = true;
                break;
            }

            if (cumulativeRowCount > descriptor.CutoffRowIndex) {
                auto error = TError("Cumulative row count exceeded cutoff row index")
                    .With("cumulative_row_count", cumulativeRowCount);
                return wrapInternalErrorAndLog(error);
            }

            if (cumulativeRowCount == descriptor.CutoffRowIndex) {
                break;
            }

            ++cutoffChildIndex;
        }

        if (statistics.GetPreviousSum(cutoffChildIndex).RowCount != descriptor.CutoffRowIndex &&
            !hitDynamicStore)
        {
            auto error = TError("Row count at final cutoff child index does not match cutoff row index")
                .With("cumulative_row_count", statistics.GetPreviousSum(cutoffChildIndex).RowCount);
            return wrapInternalErrorAndLog(error);
        }

        if (cutoffChildIndex == ssize(chunkList->Children())) {
            return {};
        }

        auto oldStatistics = tablet->GetTabletStatistics();
        auto* table = tablet->GetTable();
        table->DiscountTabletStatistics(oldStatistics);

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        std::vector<TChunkTreeRawPtr> childrenToDetach(
            chunkList->Children().data() + cutoffChildIndex,
            chunkList->Children().data() + ssize(children));
        chunkManager->DetachFromChunkList(
            chunkList,
            childrenToDetach,
            EChunkDetachPolicy::OrderedTabletSuffix);

        auto newStatistics = tablet->GetTabletStatistics();
        table->AccountTabletStatistics(newStatistics);

        return {};
    }

    void ApplyDynamicStoreListBackupCutoff(TTablet* tablet)
    {
        auto* chunkList = tablet->GetChunkList();
        YT_VERIFY(chunkList->GetKind() == EChunkListKind::SortedDynamicTablet);

        const auto& descriptor = *tablet->BackupCutoffDescriptor();

        std::vector<TChunkTreeRawPtr> storesToDetach;
        // NB: Cannot use tablet->DynamicStores() since dynamic stores in the chunk list
        // in fact belong to the other tablet and are not linked with this one.
        for (auto child : EnumerateStoresInChunkTree(tablet->GetChunkList())) {
            if (child->GetType() != EObjectType::SortedDynamicTabletStore) {
                continue;
            }
            if (!descriptor.DynamicStoreIdsToKeep.contains(child->GetId())) {
                storesToDetach.push_back(child);
            }
        }

        if (storesToDetach.empty()) {
            return;
        }

        YT_TLOG_DEBUG("Detaching unneeded dynamic stores from tablet after backup")
            .With("TabletId", tablet->GetId())
            .With("DynamicStoreIds", MakeFormattableView(storesToDetach, TObjectIdFormatter{}));

        CopyChunkListsIfShared(tablet->GetTable(), tablet->GetIndex(), tablet->GetIndex());
        chunkList = tablet->GetChunkList();

        auto oldStatistics = tablet->GetTabletStatistics();
        auto* table = tablet->GetTable();
        table->DiscountTabletStatistics(oldStatistics);

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        chunkManager->DetachFromChunkList(
            chunkList,
            storesToDetach,
            EChunkDetachPolicy::SortedTablet);

        auto newStatistics = tablet->GetTabletStatistics();
        table->AccountTabletStatistics(newStatistics);
    }

    TDynamicStoreId GenerateDynamicStoreId(const TTablet* tablet, TDynamicStoreId hintId = NullObjectId) const
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto type = tablet->GetTable()->IsPhysicallySorted()
            ? EObjectType::SortedDynamicTabletStore
            : EObjectType::OrderedDynamicTabletStore;
        return objectManager->GenerateId(type, hintId);
    }

    TChunkList* GetTabletChildParent(TTabletBase* tablet, TChunkTree* child)
    {
        if (IsHunkChunk(tablet, child)) {
            return tablet->GetHunkChunkList();
        } else {
            if (GetParentCount(child) == 1) {
                auto* parent = GetUniqueParent(child);
                return parent->AsChunkList();
            }
            return tablet->GetChunkList();
        }
    }

    void PruneEmptySubtabletChunkList(TChunkList* chunkList)
    {
        while (chunkList->GetKind() == EChunkListKind::SortedDynamicSubtablet && chunkList->Children().empty()) {
            auto* parent = GetUniqueParent(chunkList)->AsChunkList();
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            chunkManager->DetachFromChunkList(parent, {chunkList}, EChunkDetachPolicy::SortedTablet);
            chunkList = parent;
        }
    }

    std::vector<TChunk*> GetReferencedHunkChunks(TChunk* storeChunk)
    {
        auto hunkRefsExt = storeChunk->ChunkMeta()->FindExtension<THunkChunkRefsExt>();
        if (!hunkRefsExt) {
            return {};
        }

        std::vector<TChunk*> hunkChunks;

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (const auto& protoRef : hunkRefsExt->refs()) {
            auto hunkChunkId = FromProto<TChunkId>(protoRef.chunk_id());
            auto* hunkChunk = chunkManager->FindChunk(hunkChunkId);
            if (!IsObjectAlive(hunkChunk)) {
                YT_TLOG_ALERT("Store references a non-existing hunk chunk")
                    .With("StoreId", storeChunk->GetId())
                    .With("HunkChunkId", hunkChunkId);
                continue;
            }
            hunkChunks.push_back(hunkChunk);
        }

        return hunkChunks;
    }

    template <class TCallback>
    static std::pair<int, int> GetIntersectingTabletIndexes(
        int tabletCount,
        TCallback&& getPivotKey,
        const TReadRange& readRange,
        const TComparator& comparator)
    {
        YT_VERIFY(readRange.LowerLimit().KeyBound());
        YT_VERIFY(readRange.UpperLimit().KeyBound());

        auto beginTabletIndex = *std::ranges::partition_point(
            std::ranges::iota_view{0, tabletCount},
            [&] (int tabletIndex) {
                return comparator.IsRangeEmpty(
                    readRange.LowerLimit().KeyBound(),
                    getPivotKey(tabletIndex).Invert());
            });

        if (beginTabletIndex != 0) {
            --beginTabletIndex;
        }

        auto endTabletIndex = beginTabletIndex;
        while (endTabletIndex != tabletCount &&
            !comparator.IsRangeEmpty(
                getPivotKey(endTabletIndex),
                readRange.UpperLimit().KeyBound()))
        {
            ++endTabletIndex;
        }

        return {beginTabletIndex, endTabletIndex};
    }

    static TMutableRange<TTabletBaseRawPtr> GetIntersectingTablets(
        TMutableRange<TTabletBaseRawPtr> tablets,
        const TReadRange& readRange,
        const TComparator& comparator)
    {
        auto [beginTabletIndex, endTabletIndex] = GetIntersectingTabletIndexes(
            tablets.Size(),
            [&] (int tabletIndex) {
                return tablets[tabletIndex]->As<TTablet>()->GetPivotKeyBound();
            },
            readRange,
            comparator);

        return tablets.Slice(beginTabletIndex, endTabletIndex);
    }

    std::pair<int, int> GetIntersectingTablets(
        TRange<TOwningKeyBound> pivotKeyBounds,
        const TReadRange& readRange,
        const TComparator& comparator)
    {
        return GetIntersectingTabletIndexes(
            pivotKeyBounds.size(),
            [&] (int tabletIndex) {
                return pivotKeyBounds[tabletIndex];
            },
            readRange,
            comparator);
    }

    TReadRange IntersectReadRanges(
        const TReadRange& first,
        const TReadRange& second,
        const TComparator& comparator)
    {
        TReadRange result = first;
        comparator.ReplaceIfStrongerKeyBound(result.LowerLimit().KeyBound(), second.LowerLimit().KeyBound());
        comparator.ReplaceIfStrongerKeyBound(result.UpperLimit().KeyBound(), second.UpperLimit().KeyBound());

        return result;
     }

    // If there are several otherwise identical chunk views with adjacent read ranges
    // we merge them into one chunk view with the joint range.
    std::vector<TChunkTreeRawPtr> MergeChunkViewRanges(
        std::vector<TChunkView*> chunkViews,
        const TOwningKeyBound& lowerPivot,
        const TOwningKeyBound& upperPivot,
        const TComparator& comparator)
    {
        auto mergeResults = MergeAdjacentChunkViewRanges(std::move(chunkViews));
        std::vector<TChunkTreeRawPtr> result;

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        for (const auto& mergeResult : mergeResults) {
            auto* firstChunkView = mergeResult.FirstChunkView;
            auto* lastChunkView = mergeResult.LastChunkView;

            auto lowerLimit = firstChunkView->ReadRange().LowerLimit().HasLegacyKey()
                ? TOwningKeyBound::FromRow() >= firstChunkView->ReadRange().LowerLimit().GetLegacyKey()
                : TOwningKeyBound::MakeUniversal(/*isUpper*/ false);
            auto upperLimit = lastChunkView->ReadRange().UpperLimit().HasLegacyKey()
                ? TOwningKeyBound::FromRow() < lastChunkView->ReadRange().UpperLimit().GetLegacyKey()
                : TOwningKeyBound::MakeUniversal(/*isUpper*/ true);

            if (firstChunkView == lastChunkView &&
                comparator.CompareKeyBounds(lowerPivot, lowerLimit) <= 0 &&
                comparator.CompareKeyBounds(upperLimit, upperPivot) <= 0)
            {
                result.push_back(firstChunkView);
                continue;
            } else {
                NChunkClient::TReadRange readRange;
                auto adjustedLower = comparator.StrongerKeyBound(lowerLimit, lowerPivot);
                auto adjustedUpper = comparator.StrongerKeyBound(upperLimit, upperPivot.Invert());
                YT_VERIFY(comparator.CompareKeyBounds(adjustedLower, adjustedUpper) < 0);

                if (!adjustedLower.IsUniversal()) {
                    readRange.LowerLimit().KeyBound() = adjustedLower;
                }
                if (!adjustedUpper.IsUniversal()) {
                    readRange.UpperLimit().KeyBound() = adjustedUpper;
                }

                auto modifier = firstChunkView->Modifier();
                result.push_back(chunkManager->CreateChunkView(
                    firstChunkView->GetUnderlyingTree(),
                    std::move(modifier).WithReadRange(readRange)));
            }
        }

        return result;
    }

    static bool IsSubtabletInTabletChunkTree(const TChunkList* tabletChunkList, TChunkTreeRawPtr subtablet)
    {
        YT_VERIFY(subtablet->GetType() == EObjectType::ChunkList);

        auto* chunkList = subtablet->AsChunkList();
        if (chunkList->GetKind() != EChunkListKind::SortedDynamicSubtablet) {
            return false;
        }
        if (tabletChunkList->ChildToIndex().contains(chunkList)) {
            return true;
        }
        for (auto subtabletParent : chunkList->Parents()) {
            if (IsSubtabletInTabletChunkTree(tabletChunkList, subtabletParent)) {
                return true;
            }
        }

        return false;
    };

    void ValidateTabletContainsStore(const TTablet* tablet, TChunkTree* const store)
    {
        const auto* tabletChunkList = tablet->GetChunkList();

        // Fast path: the store belongs to the tablet directly.
        if (tabletChunkList->ChildToIndex().contains(store)) {
            return;
        }

        // NB(dave11ar): Subtrees from bulk insert can have any rank.
        // Subtrees contain only chunks, chunk views and sorted dynamic subtablets.
        auto storeType = store->GetType();

        if (IsChunkTabletStoreType(storeType)) {
            for (auto [parent, refCount] : store->AsChunk()->Parents()) {
                if (IsSubtabletInTabletChunkTree(tabletChunkList, parent)) {
                    return;
                }
            }
        }

        if (storeType == EObjectType::ChunkView) {
            for (auto parent : store->AsChunkView()->Parents()) {
                if (IsSubtabletInTabletChunkTree(tabletChunkList, parent)) {
                    return;
                }
            }
        }

        THROW_ERROR_EXCEPTION("Store %v does not belong to tablet %v",
            store->GetId(),
            tablet->GetId());
    }

    static int GetFirstDynamicStoreIndex(const TChunkList* chunkList)
    {
        YT_VERIFY(chunkList->GetKind() == EChunkListKind::OrderedDynamicTablet);

        const auto& children = chunkList->Children();
        int firstDynamicStoreIndex = std::ssize(children) - 1;
        YT_VERIFY(IsDynamicTabletStoreType(children[firstDynamicStoreIndex]->GetType()));
        while (firstDynamicStoreIndex > chunkList->GetTrimmedChildCount() &&
            IsDynamicTabletStoreType(children[firstDynamicStoreIndex - 1]->GetType()))
        {
            --firstDynamicStoreIndex;
        }

        return firstDynamicStoreIndex;
    }

    void PrepareUpdateTabletStoresSorted(
        TTablet* tablet,
        NProto::TReqUpdateTabletStores* request)
    {
        const auto* table = tablet->GetTable();

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (const auto& descriptor : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(descriptor.store_id());
            auto type = TypeFromId(storeId);

            if (IsChunkTabletStoreType(type)) {
                auto* chunk = chunkManager->GetChunkOrThrow(storeId);
                ValidateTabletContainsStore(tablet, chunk);
            } else if (type == EObjectType::ChunkView) {
                auto* chunkView = chunkManager->GetChunkViewOrThrow(storeId);
                ValidateTabletContainsStore(tablet, chunkView);
            } else if (IsDynamicTabletStoreType(type)) {
                if (table->GetMountedWithEnabledDynamicStoreRead()) {
                    auto* dynamicStore = chunkManager->GetDynamicStoreOrThrow(storeId);
                    ValidateTabletContainsStore(tablet, dynamicStore);
                }
            } else {
                THROW_ERROR_EXCEPTION("Cannot detach store %v of type %v from tablet %v",
                    storeId,
                    type,
                    tablet->GetId());
            }
        }
    }

    void PrepareUpdateTabletStoresOrdered(
        TTablet* tablet,
        NProto::TReqUpdateTabletStores* request)
    {
        auto tabletId = tablet->GetId();
        const auto* table = tablet->GetTable();
        const auto* tabletChunkList = tablet->GetChunkList();

        if (request->stores_to_add_size() > 0) {
            if (request->stores_to_add_size() > 1) {
                THROW_ERROR_EXCEPTION("Cannot attach more than one store to an ordered tablet %v at once",
                    tabletId);
            }

            const auto& descriptor = request->stores_to_add(0);
            auto storeId = FromProto<TStoreId>(descriptor.store_id());
            YT_VERIFY(descriptor.has_starting_row_index());
            if (tabletChunkList->Statistics().LogicalRowCount != descriptor.starting_row_index()) {
                THROW_ERROR_EXCEPTION("Invalid starting row index of store %v in tablet %v: expected %v, got %v",
                    storeId,
                    tabletId,
                    tabletChunkList->Statistics().LogicalRowCount,
                    descriptor.starting_row_index());
            }
        }

        auto updateReason = FromProto<ETabletStoresUpdateReason>(request->update_reason());

        if (updateReason == ETabletStoresUpdateReason::Trim) {
            int childIndex = tabletChunkList->GetTrimmedChildCount();
            const auto& children = tabletChunkList->Children();
            for (const auto& descriptor : request->stores_to_remove()) {
                auto storeId = FromProto<TStoreId>(descriptor.store_id());
                if (TypeFromId(storeId) == EObjectType::OrderedDynamicTabletStore) {
                    continue;
                }

                if (childIndex >= std::ssize(children)) {
                    THROW_ERROR_EXCEPTION("Attempted to trim store %v which is not part of tablet %v",
                        storeId,
                        tabletId);
                }
                if (children[childIndex]->GetId() != storeId) {
                    THROW_ERROR_EXCEPTION("Invalid store to trim in tablet %v: expected %v, got %v",
                        tabletId,
                        children[childIndex]->GetId(),
                        storeId);
                }
                ++childIndex;
            }
        }

        if (updateReason == ETabletStoresUpdateReason::Flush &&
            IsDynamicStoreReadEnabled(table, GetDynamicConfig()) &&
            !request->stores_to_remove().empty())
        {
            auto storeId = FromProto<TStoreId>(request->stores_to_remove(0).store_id());
            int firstDynamicStoreIndex = GetFirstDynamicStoreIndex(tabletChunkList);
            auto firstDynamicStore = tabletChunkList->Children()[firstDynamicStoreIndex];
            if (firstDynamicStore->GetId() != storeId) {
                THROW_ERROR_EXCEPTION("Attempted to flush ordered dynamic store out of order")
                    .With("first_dynamic_store_id", firstDynamicStore->GetId())
                    .With("flushed_store_id", storeId);
            }
        }
    }

    void AttachChunksToTablet(TTabletBase* tablet, const std::vector<TChunkTreeRawPtr>& chunkTrees)
    {
        auto* chunkList = tablet->GetChunkList();
        auto* hunkChunkList = tablet->GetHunkChunkList();

        std::vector<TChunkTreeRawPtr> storeChildren;
        std::vector<TChunkTreeRawPtr> hunkChildren;
        storeChildren.reserve(chunkTrees.size());
        hunkChildren.reserve(chunkTrees.size());
        for (auto child : chunkTrees) {
            if (IsHunkChunk(tablet, child)) {
                // NB: It is OK to try to attach hunk chunk multiple times.
                // Tablet node will take care of reference tracking and will detach
                // it only when it is not required by any store.
                if (hunkChunkList->HasChild(child)) {
                    continue;
                }
                hunkChildren.push_back(child);
            } else {
                storeChildren.push_back(child);
            }
        }

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        chunkManager->AttachToChunkList(chunkList, storeChildren);
        chunkManager->AttachToChunkList(hunkChunkList, hunkChildren);
    }

    //! Pretends that the freshly created chunk list of an ordered tablet already had
    //! |trimmedRowCount| rows, all of which have been trimmed away, of total |cumulativeDataWeight| weight.
    //! This way row indexes and the $cumulative_data_weight
    //! column of the tablet start from the given offsets rather than from zero.
    void InitializeOrderedTabletChunkListStatistics(
        TChunkList* chunkList,
        i64 trimmedRowCount,
        i64 cumulativeDataWeight)
    {
        YT_VERIFY(chunkList->Children().empty());
        YT_VERIFY(!chunkList->IsHunkRelated());

        // NB: Cumulative statistics do not track data weight, so it is enough
        // to adjust the aggregated statistics of the chunk list.
        chunkList->Statistics().LogicalDataWeight = cumulativeDataWeight;

        if (trimmedRowCount == 0) {
            return;
        }

        chunkList->Statistics().LogicalRowCount = trimmedRowCount;
        auto& cumulativeStatistics = chunkList->CumulativeStatistics();
        cumulativeStatistics.PushBack(TCumulativeStatisticsEntry(trimmedRowCount, /*chunkCount*/ 0, /*dataSize*/ 0));
        cumulativeStatistics.TrimFront(1);
    }
};

////////////////////////////////////////////////////////////////////////////////

ITabletChunkManagerPtr CreateTabletChunkManager(
    TBootstrap* bootstrap,
    IInvokerPtr storesUpdateThrottlerInvoker)
{
    return New<TTabletChunkManager>(bootstrap, std::move(storesUpdateThrottlerInvoker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
