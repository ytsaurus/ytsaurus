#include "chunk_owner_node_proxy.h"

#include "chunk.h"
#include "chunk_list.h"
#include "chunk_manager.h"
#include "chunk_reincarnator.h"
#include "chunk_replica_fetcher.h"
#include "chunk_view.h"
#include "chunk_visitor.h"
#include "config.h"
#include "dynamic_store.h"
#include "helpers.h"
#include "medium_base.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/helpers.h>

#include <yt/yt/server/master/node_tracker_server/node_directory_builder.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/table_server/master_table_schema.h>
#include <yt/yt/server/master/table_server/table_manager.h>

#include <yt/yt/server/master/tablet_server/tablet.h>
#include <yt/yt/server/master/tablet_server/tablet_manager.h>

#include <yt/yt/server/master/security_server/access_log.h>
#include <yt/yt/server/master/security_server/helpers.h>
#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/security_tags.h>

#include <yt/yt/server/master/sequoia_server/config.h>

#include <yt/yt/server/master/transaction_server/proto/transaction_manager.pb.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/sequoia/proto/transaction_manager.pb.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_service_proxy.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/ytlib/file_client/file_chunk_writer.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/sequoia_client/client.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/helpers.h>
#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/system_attribute_provider.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/library/numeric/util.h>

#include <library/cpp/yt/misc/numeric_helpers.h>
#include <library/cpp/yt/misc/range_formatters.h>

namespace NYT::NChunkServer {

using namespace NCellMaster;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCrypto;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHydra;
using namespace NNodeTrackerClient;
using namespace NNodeTrackerServer;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NTableClient;
using namespace NTableServer;
using namespace NTabletServer;
using namespace NTransactionServer;
using namespace NYson;
using namespace NYTree;
using namespace NServer;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

bool IsAccessLoggedMethod(const std::string& method)
{
    static const THashSet<std::string> methodsForAccessLog = {
        "Fetch",
        "EndUpload"
    };
    return methodsForAccessLog.contains(method);
}

static void PopulateChunkSpecWithReplicas(
    const TStoredChunkReplicaList& chunkReplicas,
    bool fetchParityReplicas,
    NNodeTrackerServer::TNodeDirectoryBuilder* nodeDirectoryBuilder,
    NChunkClient::NProto::TChunkSpec* chunkSpec)
{
    auto erasureCodecId = FromProto<NErasure::ECodec>(chunkSpec->erasure_codec());
    auto firstInfeasibleReplicaIndex = (erasureCodecId == NErasure::ECodec::None || fetchParityReplicas)
        ? std::numeric_limits<int>::max() // all replicas are feasible
        : NErasure::GetCodecOrThrow(erasureCodecId)->GetParams().DataPartCount;

    for (auto replica : chunkReplicas) {
        if (replica.GetReplicaIndex() >= firstInfeasibleReplicaIndex) {
            continue;
        }

        if (auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>()) {
            const auto* location = locationReplica->AsChunkLocationPtr();
            TNodePtrWithReplicaAndMediumIndex nodeReplica(
                location->GetNode(),
                replica.GetReplicaIndex(),
                replica.GetEffectiveMediumIndex());
            chunkSpec->add_replicas(ToProto<ui64>(nodeReplica));
            nodeDirectoryBuilder->Add(nodeReplica);
        }

        if (replica.As<EStoredReplicaType::OffshoreMedia>()) {
            NChunkClient::TChunkReplicaWithMedium offshoreReplica(
                OffshoreNodeId,
                replica.GetReplicaIndex(),
                replica.GetEffectiveMediumIndex());
            chunkSpec->add_replicas(ToProto<ui64>(offshoreReplica));
        }
    }
}

void BuildReplicalessChunkSpec(
    TBootstrap* bootstrap,
    TChunk* chunk,
    std::optional<i64> rowIndex,
    std::optional<int> tabletIndex,
    const TReadLimit& lowerLimit,
    const TReadLimit& upperLimit,
    const TChunkViewModifier* modifier,
    bool fetchAllMetaExtensions,
    const THashSet<int>& extensionTags,
    NChunkClient::NProto::TChunkSpec* chunkSpec)
{
    if (rowIndex) {
        chunkSpec->set_table_row_index(*rowIndex);
    }

    if (tabletIndex) {
        chunkSpec->set_tablet_index(*tabletIndex);
    }

    auto erasureCodecId = chunk->GetErasureCodec();

    ToProto(chunkSpec->mutable_chunk_id(), chunk->GetId());
    chunkSpec->set_erasure_codec(ToProto(erasureCodecId));
    chunkSpec->set_striped_erasure(chunk->GetStripedErasure());

    ToProto(
        chunkSpec->mutable_chunk_meta(),
        chunk->ChunkMeta(),
        fetchAllMetaExtensions ? nullptr : &extensionTags);

    // Try to keep responses small -- avoid producing redundant limits.
    if (!lowerLimit.IsTrivial()) {
        ToProto(chunkSpec->mutable_lower_limit(), lowerLimit);
    }
    if (!upperLimit.IsTrivial()) {
        ToProto(chunkSpec->mutable_upper_limit(), upperLimit);
    }

    i64 lowerRowLimit = lowerLimit.GetRowIndex().value_or(0);
    i64 upperRowLimit = upperLimit.GetRowIndex().value_or(chunk->GetRowCount());

    // If one of row indexes is present, then fields row_count_override and
    // uncompressed_data_size_override estimate the chunk range
    // instead of the whole chunk.
    // To ensure the correct usage of this rule, row indexes should be
    // either both set or not.
    if (lowerLimit.GetRowIndex() && !upperLimit.GetRowIndex()) {
        chunkSpec->mutable_upper_limit()->set_row_index(upperRowLimit);
    }

    if (upperLimit.GetRowIndex() && !lowerLimit.GetRowIndex()) {
        chunkSpec->mutable_lower_limit()->set_row_index(lowerRowLimit);
    }

    chunkSpec->set_row_count_override(upperRowLimit - lowerRowLimit);
    i64 dataWeight = chunk->GetDataWeight() > 0
        ? chunk->GetDataWeight()
        : chunk->GetUncompressedDataSize();

    if (chunkSpec->row_count_override() >= chunk->GetRowCount()) {
        chunkSpec->set_data_weight_override(dataWeight);
        chunkSpec->set_compressed_data_size_override(chunk->GetCompressedDataSize());
        chunkSpec->set_uncompressed_data_size_override(chunk->GetUncompressedDataSize());
    } else {
        // NB: If overlayed chunk is nested into another, it has zero row count and non-zero data weight.
        i64 dataWeightPerRow = DivCeil(dataWeight, std::max<i64>(chunk->GetRowCount(), 1));
        chunkSpec->set_data_weight_override(dataWeightPerRow * chunkSpec->row_count_override());

        double compressedDataSizePerRow = static_cast<double>(chunk->GetCompressedDataSize()) / std::max<i64>(chunk->GetRowCount(), 1);
        chunkSpec->set_compressed_data_size_override(SignedSaturationConversion(compressedDataSizePerRow * chunkSpec->row_count_override()));

        double uncompressedDataSizePerRow = static_cast<double>(chunk->GetUncompressedDataSize()) / std::max<i64>(chunk->GetUncompressedDataSize(), 1);
        chunkSpec->set_uncompressed_data_size_override(SignedSaturationConversion(uncompressedDataSizePerRow * chunkSpec->row_count_override()));
    }

    if (modifier) {
        if (auto timestampTransactionId = modifier->GetTransactionId()) {
            const auto& transactionManager = bootstrap->GetTransactionManager();
            chunkSpec->set_override_timestamp(
                ToProto(transactionManager->GetTimestampHolderTimestamp(timestampTransactionId)));
        }

        if (auto maxClipTimestamp = modifier->GetMaxClipTimestamp()) {
            chunkSpec->set_max_clip_timestamp(ToProto(maxClipTimestamp));
        }
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void BuildChunkSpec(
    TBootstrap* bootstrap,
    TChunk* chunk,
    const TStoredChunkReplicaList& chunkReplicas,
    std::optional<i64> rowIndex,
    std::optional<int> tabletIndex,
    const TReadLimit& lowerLimit,
    const TReadLimit& upperLimit,
    const TChunkViewModifier* modifier,
    bool fetchParityReplicas,
    bool fetchAllMetaExtensions,
    const THashSet<int>& extensionTags,
    NNodeTrackerServer::TNodeDirectoryBuilder* nodeDirectoryBuilder,
    NChunkClient::NProto::TChunkSpec* chunkSpec)
{
    BuildReplicalessChunkSpec(
        bootstrap,
        chunk,
        rowIndex,
        tabletIndex,
        lowerLimit,
        upperLimit,
        modifier,
        fetchAllMetaExtensions,
        extensionTags,
        chunkSpec);
    PopulateChunkSpecWithReplicas(
        chunkReplicas,
        fetchParityReplicas,
        nodeDirectoryBuilder,
        chunkSpec);
}

void BuildDynamicStoreSpec(
    TBootstrap* bootstrap,
    const TDynamicStore* dynamicStore,
    std::optional<int> tabletIndex,
    const TReadLimit& lowerLimit,
    const TReadLimit& upperLimit,
    NNodeTrackerServer::TNodeDirectoryBuilder* nodeDirectoryBuilder,
    NChunkClient::NProto::TChunkSpec* chunkSpec)
{
    const auto& tabletManager = bootstrap->GetTabletManager();
    auto tablet = dynamicStore->GetTablet();

    ToProto(chunkSpec->mutable_chunk_id(), dynamicStore->GetId());
    ToProto(chunkSpec->mutable_tablet_id(), GetObjectId(tablet));
    if (tabletIndex) {
        chunkSpec->set_tablet_index(*tabletIndex);
    }

    // Something non-zero.
    chunkSpec->set_row_count_override(1);
    chunkSpec->set_data_weight_override(1);
    chunkSpec->set_compressed_data_size_override(1);
    chunkSpec->set_uncompressed_data_size_override(1);

    // NB: Table_row_index is not filled here since:
    // 1) dynamic store reader receives it from the node;
    // 2) we cannot determine it at master when there are multiple consecutive dynamic stores.

    if (auto* node = tabletManager->FindTabletLeaderNode(tablet)) {
        nodeDirectoryBuilder->Add(node);
        chunkSpec->add_replicas(ToProto(TNodePtrWithReplicaAndMediumIndex(node, GenericChunkReplicaIndex, GenericMediumIndex)));
    }

    if (!lowerLimit.IsTrivial()) {
        ToProto(chunkSpec->mutable_lower_limit(), lowerLimit);
    }
    if (!upperLimit.IsTrivial()) {
        ToProto(chunkSpec->mutable_upper_limit(), upperLimit);
    }
    chunkSpec->set_row_index_is_absolute(true);
}

////////////////////////////////////////////////////////////////////////////////

TFuture<THashMap<TChunkId, ECrossMediumChunkStatus>> GetMulticellChunkReplicationStatuses(
    TBootstrap* bootstrap,
    const TChunkLists& chunkLists,
    bool onlyLocal)
{
    std::vector<TChunkRawPtr> chunks;
    for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
        if (auto* chunkList = chunkLists[contentType]) {
            EnumerateChunksInChunkTree(chunkList, &chunks);
        }
    }

    std::vector<TChunkRawPtr> nativeChunks;
    THashMap<TCellTag, std::vector<TChunkId>> cellTagToForeignChunkIds;

    for (auto chunk : chunks) {
        if (!chunk->IsForeign()) {
            nativeChunks.push_back(chunk);
        } else if (!onlyLocal) {
            auto cellTag = chunk->GetNativeCellTag();
            cellTagToForeignChunkIds[cellTag].push_back(chunk->GetId());
        }
    }

    const auto& chunkManager = bootstrap->GetChunkManager();

    if (cellTagToForeignChunkIds.empty() || onlyLocal) {
        return chunkManager->GetChunksReplicationStatuses(nativeChunks);
    }

    std::vector<TFuture<THashMap<TChunkId, ECrossMediumChunkStatus>>> futures;
    futures.push_back(chunkManager->GetChunksReplicationStatuses(nativeChunks));

    const auto& multicellManager = bootstrap->GetMulticellManager();
    const auto& securityManager = bootstrap->GetSecurityManager();
    auto userNameToForward = securityManager->GetAuthenticatedUserNameToForward();

    for (auto& [cellTag, chunkIds] : cellTagToForeignChunkIds) {
        auto channel = multicellManager->GetMasterChannelOrThrow(
            cellTag,
            NHydra::EPeerKind::Follower);
        TChunkServiceProxy proxy(std::move(channel));

        auto req = proxy.ComputeChunksReplicationStatuses();
        req->SetUser(userNameToForward);
        ToProto(req->mutable_chunk_ids(), chunkIds);
        futures.push_back(req->Invoke()
            .Apply(BIND([
                cellTag,
                chunkIds = std::move(chunkIds)
            ] (const TChunkServiceProxy::TRspComputeChunksReplicationStatusesPtr& statuses) {
                if (statuses->chunk_replication_statuses_size() != std::ssize(chunkIds)) {
                    YT_TLOG_ALERT_AND_THROW("Received incorrect chunk replication statuses")
                        .With("CellTag", cellTag)
                        .With("Expected", chunkIds.size())
                        .With("Received", statuses->chunk_replication_statuses_size());
                }
                THashMap<TChunkId, ECrossMediumChunkStatus> result;

                for (int index = 0; index < std::ssize(chunkIds); ++index) {
                    result[chunkIds[index]] = static_cast<ECrossMediumChunkStatus>(statuses->chunk_replication_statuses()[index]);
                }
                return result;
            })
            .AsyncViaGuarded(
                NRpc::TDispatcher::Get()->GetHeavyInvoker(),
                TError("Error computing chunk replication statuses"))));
    }

    return AllSucceeded(std::move(futures)).Apply(
        BIND([] (const std::vector<THashMap<TChunkId, ECrossMediumChunkStatus>>& statuses) {
            THashMap<TChunkId, ECrossMediumChunkStatus> result;
            for (const auto& status : statuses) {
                result.insert(status.begin(), status.end());
            }
            return result;
        })
        .AsyncViaGuarded(
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            TError("Error computing chunk replication statuses")));
}

////////////////////////////////////////////////////////////////////////////////

class TChunkOwnerNodeProxy::TFetchChunkVisitor
    : public IChunkVisitor
{
public:
    TFetchChunkVisitor(
        NCellMaster::TBootstrap* bootstrap,
        TChunkLists chunkLists,
        TCtxFetchPtr rpcContext,
        TFetchContext&& fetchContext,
        TComparator comparator,
        EChunkListContentType contentType)
        : Bootstrap_(bootstrap)
        , ChunkLists_(std::move(chunkLists))
        , RpcContext_(std::move(rpcContext))
        , FetchContext_(std::move(fetchContext))
        , Comparator_(std::move(comparator))
        , ContentType_(contentType)
        , NodeDirectoryBuilder_(
            RpcContext_->Response().mutable_node_directory(),
            FetchContext_.AddressType)
    {
        const auto& request = RpcContext_->Request();
        if (!request.fetch_all_meta_extensions()) {
            ExtensionTags_.insert(request.extension_tags().begin(), request.extension_tags().end());
        }
    }

    void Run()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (FetchContext_.Ranges.empty()) {
            ReplySuccess();
            return;
        }

        TraverseCurrentRange();
    }

private:
    NCellMaster::TBootstrap* const Bootstrap_;
    const TChunkLists ChunkLists_;
    const TCtxFetchPtr RpcContext_;
    const TFetchContext FetchContext_;
    const TComparator Comparator_;
    const EChunkListContentType ContentType_;

    std::vector<TEphemeralObjectPtr<TChunk>> Chunks_;

    int CurrentRangeIndex_ = 0;

    THashSet<int> ExtensionTags_;

    NNodeTrackerServer::TNodeDirectoryBuilder NodeDirectoryBuilder_;
    bool Finished_ = false;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    void TraverseCurrentRange()
    {
        auto context = CreateAsyncChunkTraverserContext(
            Bootstrap_,
            NCellMaster::EAutomatonThreadQueue::ChunkFetchingTraverser);

        TraverseChunkTree(
            std::move(context),
            this,
            ChunkLists_,
            FetchContext_.Ranges[CurrentRangeIndex_].LowerLimit(),
            FetchContext_.Ranges[CurrentRangeIndex_].UpperLimit(),
            Comparator_,
            /*testingOptions*/ {},
            ContentType_);
    }

    bool PopulateReplicas()
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

        // This is context switch, chunks may die.
        auto replicas = chunkReplicaFetcher->GetChunkReplicas(
            Chunks_,
            /*includeUnapproved*/ true);
        for (const auto& chunk : Chunks_) {
            if (!IsObjectAlive(chunk)) {
                ReplyError(TError("Chunk %v died during replica fetch",
                    chunk->GetId()));
                return false;
            }
        }

        for (auto& chunkSpec : *RpcContext_->Response().mutable_chunks()) {
            auto chunkId = FromProto<TChunkId>(chunkSpec.chunk_id());
            auto it = replicas.find(chunkId);
            if (it == replicas.end()) {
                continue;
            }

            const auto& chunkReplicasOrError = it->second;
            if (!chunkReplicasOrError.IsOK()) {
                ReplyError(chunkReplicasOrError);
                return false;
            }

            const auto& chunkReplicas = chunkReplicasOrError.Value();
            PopulateChunkSpecWithReplicas(
                chunkReplicas,
                FetchContext_.FetchParityReplicas,
                &NodeDirectoryBuilder_,
                &chunkSpec);
        }

        return true;
    }

    void ReplySuccess()
    {
        YT_VERIFY(!Finished_);
        Finished_ = true;

        RpcContext_->AnnotateResponse()
            .With("ChunkCount", RpcContext_->Response().chunks_size());
        RpcContext_->Reply();
    }

    void ReplyError(const TError& error)
    {
        if (Finished_) {
            return;
        }
        Finished_ = true;

        RpcContext_->Reply(error);
    }

    bool OnChunk(
        TChunk* chunk,
        TChunkList* /*parent*/,
        std::optional<i64> rowIndex,
        std::optional<int> tabletIndex,
        const TReadLimit& lowerLimit,
        const TReadLimit& upperLimit,
        const TChunkViewModifier* modifier) override
    {
        VerifyPersistentStateRead();

        const auto& configManager = Bootstrap_->GetConfigManager();
        const auto& dynamicConfig = configManager->GetConfig()->ChunkManager;
        if (RpcContext_->Response().chunks_size() >= dynamicConfig->MaxChunksPerFetch) {
            ReplyError(TError(NChunkClient::EErrorCode::TooManyChunksToFetch,
                "Attempt to fetch too many chunks in a single request")
                .With("limit", dynamicConfig->MaxChunksPerFetch));
            return false;
        }

        if (!chunk->IsConfirmed()) {
            ReplyError(TError("Cannot fetch an object containing an unconfirmed chunk %v",
                chunk->GetId()));
            return false;
        }

        Chunks_.push_back(TEphemeralObjectPtr<TChunk>(chunk));
        auto* chunkSpec = RpcContext_->Response().add_chunks();

        BuildReplicalessChunkSpec(
            Bootstrap_,
            chunk,
            rowIndex,
            tabletIndex,
            lowerLimit,
            upperLimit,
            modifier,
            RpcContext_->Request().fetch_all_meta_extensions(),
            ExtensionTags_,
            chunkSpec);
        chunkSpec->set_range_index(CurrentRangeIndex_);

        ValidateChunkFeatures(
            chunk->GetId(),
            FromProto<NChunkClient::EChunkFeatures>(chunkSpec->chunk_meta().features()),
            FetchContext_.SupportedChunkFeatures);

        return true;
    }

    bool OnChunkView(TChunkView* /*chunkView*/) override
    {
        if (FetchContext_.ThrowOnChunkViews) {
            THROW_ERROR_EXCEPTION(NChunkClient::EErrorCode::InvalidInputChunk,
                "Chunk view cannot be copied to remote cluster");
        }

        return false;
    }

    bool OnDynamicStore(
        TDynamicStore* dynamicStore,
        std::optional<int> tabletIndex,
        const TReadLimit& lowerLimit,
        const TReadLimit& upperLimit) override
    {
        if (FetchContext_.OmitDynamicStores) {
            return true;
        }

        YT_VERIFY(ContentType_ != EChunkListContentType::Hunk);

        if (dynamicStore->IsFlushed()) {
            if (const auto& chunk = dynamicStore->FlushedChunk()) {
                auto relativeLowerLimit = lowerLimit;
                auto relativeUpperLimit = upperLimit;

                i64 chunkStartRowIndex = dynamicStore->GetTableRowIndex();
                i64 chunkRowCount = chunk->GetRowCount();

                if (relativeLowerLimit.GetRowIndex()) {
                    i64 relativeLowerRowIndex = *relativeLowerLimit.GetRowIndex() - chunkStartRowIndex;
                    if (relativeLowerRowIndex >= chunkRowCount) {
                        return true;
                    }
                    relativeLowerLimit.SetRowIndex(std::max<i64>(relativeLowerRowIndex, 0));
                }
                if (relativeUpperLimit.GetRowIndex()) {
                    i64 relativeUpperRowIndex = *relativeUpperLimit.GetRowIndex() - chunkStartRowIndex;
                    if (relativeUpperRowIndex <= 0) {
                        return true;
                    }
                    relativeUpperLimit.SetRowIndex(std::min<i64>(relativeUpperRowIndex, chunkRowCount));
                }

                return OnChunk(
                    chunk.Get(),
                    /*parent*/ nullptr,
                    dynamicStore->GetTableRowIndex(),
                    tabletIndex,
                    relativeLowerLimit,
                    relativeUpperLimit,
                    /*modifier*/ nullptr);
            }
        } else {
            auto* chunkSpec = RpcContext_->Response().add_chunks();
            BuildDynamicStoreSpec(
                Bootstrap_,
                dynamicStore,
                tabletIndex,
                lowerLimit,
                upperLimit,
                &NodeDirectoryBuilder_,
                chunkSpec);
            chunkSpec->set_range_index(CurrentRangeIndex_);
        }
        return true;
    }

    void OnFinish(const TError& error) override
    {
        VerifyPersistentStateRead();

        if (!error.IsOK()) {
            ReplyError(error);
            return;
        }

        if (Finished_) {
            return;
        }

        ++CurrentRangeIndex_;
        if (CurrentRangeIndex_ == std::ssize(FetchContext_.Ranges)) {
            if (PopulateReplicas()) {
                ReplySuccess();
            }
        } else {
            TraverseCurrentRange();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

ENodeType TChunkOwnerNodeProxy::GetType() const
{
    return ENodeType::Entity;
}

bool TChunkOwnerNodeProxy::DoInvoke(const IYPathServiceContextPtr& context)
{
    YT_LOG_ACCESS_IF(
        IsAccessLoggedMethod(context->GetMethod()),
        context,
        GetId(),
        GetPath(),
        Transaction_);

    DISPATCH_YPATH_SERVICE_METHOD(Fetch,
        .SetHeavy(true)
        .SetResponseCodec(NCompression::ECodec::Lz4));
    DISPATCH_YPATH_SERVICE_METHOD(BeginUpload);
    DISPATCH_YPATH_SERVICE_METHOD(GetUploadParams);
    DISPATCH_YPATH_SERVICE_METHOD(EndUpload);
    return TNontemplateCypressNodeProxyBase::DoInvoke(context);
}

void TChunkOwnerNodeProxy::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    TNontemplateCypressNodeProxyBase::ListSystemAttributes(descriptors);

    const auto* node = GetThisImpl<TChunkOwnerBase>();
    auto isExternal = node->IsExternal();
    auto isTrunk = node->IsTrunk();

    const auto& securityManager = Bootstrap_->GetSecurityManager();
    auto* user = securityManager->GetAuthenticatedUser();
    auto isSuperuser = securityManager->IsSuperuser(user);

    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkListId)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkChunkListId)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HasHunkChunkList)
        .SetExternal(isExternal));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkIds)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CompressionStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ErasureStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::MulticellStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkFormatStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkMediaStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SnapshotStatistics)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::DeltaStatistics)
        .SetOpaque(true));
    descriptors->push_back(EInternedAttributeKey::ChunkCount);
    descriptors->push_back(EInternedAttributeKey::UncompressedDataSize);
    descriptors->push_back(EInternedAttributeKey::CompressedDataSize);
    descriptors->push_back(EInternedAttributeKey::CompressionRatio);
    descriptors->push_back(EInternedAttributeKey::UpdateMode);
    descriptors->push_back(EInternedAttributeKey::SecurityTagsUpdateMode);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationFactor)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Vital)
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Media)
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(EInternedAttributeKey::TransferableMedia);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkMedia)
        .SetPresent(node->GetHunkPrimaryMediumIndex().has_value())
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TransferableHunkMedia)
        .SetPresent(node->GetHunkPrimaryMediumIndex().has_value()));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::PrimaryMedium)
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(EInternedAttributeKey::PrimaryMediumId);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkPrimaryMedium)
        .SetPresent(node->GetHunkPrimaryMediumIndex().has_value())
        .SetWritable(true)
        .SetReplicated(true)
        .SetRemovable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkPrimaryMediumId)
        .SetPresent(node->GetHunkPrimaryMediumIndex().has_value()));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CompressionCodec)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ErasureCodec)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableStripedErasure)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkErasureCodec)
        .SetWritable(true)
        .SetPresent(node->GetType() == EObjectType::Table));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SecurityTags)
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkMergerMode)
        .SetWritable(true)
        .SetReplicated(true)
        .SetExternal(isExternal));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableSkynetSharing)
        .SetWritable(true)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::VersionedResourceUsage)
        .SetPresent(!isTrunk));
    descriptors->emplace_back(EInternedAttributeKey::ScheduleReincarnation)
        .SetWritable(!isExternal)
        .SetPresent(false);
    descriptors->emplace_back(EInternedAttributeKey::TableBackupEnabled);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkMergerStatus)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkMergerInfo)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->emplace_back(EInternedAttributeKey::LocalDetailedChunkReplicationStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true)
        .SetPresent(isSuperuser);
    descriptors->emplace_back(EInternedAttributeKey::DetailedChunkReplicationStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true)
        .SetPresent(isSuperuser);
    descriptors->emplace_back(EInternedAttributeKey::LocalLostChunkIds)
        .SetExternal(isExternal)
        .SetOpaque(true)
        .SetPresent(isSuperuser);
    descriptors->emplace_back(EInternedAttributeKey::LostChunkIds)
        .SetExternal(isExternal)
        .SetOpaque(true)
        .SetPresent(isSuperuser);
}

bool TChunkOwnerNodeProxy::GetBuiltinAttribute(
    TInternedAttributeKey key,
    IYsonConsumer* consumer)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    const auto* chunkList = node->GetChunkList();
    const auto* hunkChunkList = node->GetHunkChunkList();
    auto statistics = node->ComputeTotalStatistics();
    auto isExternal = node->IsExternal();

    switch (key) {
        case EInternedAttributeKey::ChunkListId:
            if (isExternal) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(chunkList->GetId());
            return true;

        case EInternedAttributeKey::HunkChunkListId:
            if (isExternal) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(GetObjectId(hunkChunkList));
            return true;

        case EInternedAttributeKey::HasHunkChunkList:
            if (isExternal) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(hunkChunkList != nullptr);
            return true;

        case EInternedAttributeKey::ChunkCount:
            BuildYsonFluently(consumer)
                .Value(statistics.ChunkCount);
            return true;

        case EInternedAttributeKey::SnapshotStatistics:
            BuildYsonFluently(consumer)
                .Value(node->SnapshotStatistics());
            return true;

        case EInternedAttributeKey::DeltaStatistics:
            BuildYsonFluently(consumer)
                .Value(node->DeltaStatistics());
            return true;

        case EInternedAttributeKey::UncompressedDataSize:
            BuildYsonFluently(consumer)
                .Value(statistics.UncompressedDataSize);
            return true;

        case EInternedAttributeKey::CompressedDataSize:
            BuildYsonFluently(consumer)
                .Value(statistics.CompressedDataSize);
            return true;

        case EInternedAttributeKey::CompressionRatio: {
            double ratio = statistics.UncompressedDataSize > 0
                ? static_cast<double>(statistics.CompressedDataSize) / statistics.UncompressedDataSize
                : 0;
            BuildYsonFluently(consumer)
                .Value(ratio);
            return true;
        }

        case EInternedAttributeKey::UpdateMode:
            BuildYsonFluently(consumer)
                .Value(node->GetUpdateMode());
            return true;

        case EInternedAttributeKey::SecurityTagsUpdateMode:
            BuildYsonFluently(consumer)
                .Value(node->GetSecurityTagsUpdateMode());
            return true;

        case EInternedAttributeKey::Media: {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            const auto& replication = node->Replication();
            BuildYsonFluently(consumer)
                .Value(TSerializableChunkReplication(replication, chunkManager));
            return true;
        }

        case EInternedAttributeKey::TransferableMedia: {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            const auto& replication = node->Replication();
            BuildYsonFluently(consumer)
                .Value(TSerializableTransferableChunkReplication(replication, chunkManager));
            return true;
        }

        case EInternedAttributeKey::HunkMedia: {
            if (!node->GetHunkPrimaryMediumIndex()) {
                break;
            }
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            auto replication = node->HunkReplication();
            BuildYsonFluently(consumer)
                .Value(TSerializableChunkReplication(replication, chunkManager));
            return true;
        }

        case EInternedAttributeKey::TransferableHunkMedia: {
            if (!node->GetHunkPrimaryMediumIndex()) {
                break;
            }
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            const auto& replication = node->HunkReplication();
            BuildYsonFluently(consumer)
                .Value(TSerializableTransferableChunkReplication(replication, chunkManager));
            return true;
        }

        case EInternedAttributeKey::ReplicationFactor: {
            const auto& replication = node->Replication();
            auto primaryMediumIndex = node->GetPrimaryMediumIndex();
            BuildYsonFluently(consumer)
                .Value(replication.Get(primaryMediumIndex).GetReplicationFactor());
            return true;
        }

        case EInternedAttributeKey::Vital:
            BuildYsonFluently(consumer)
                .Value(node->Replication().GetVital());
            return true;

        case EInternedAttributeKey::PrimaryMedium: {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            auto primaryMediumIndex = node->GetPrimaryMediumIndex();
            auto* medium = chunkManager->GetMediumByIndex(primaryMediumIndex);

            BuildYsonFluently(consumer)
                .Value(medium->GetName());
            return true;
        }

        case EInternedAttributeKey::PrimaryMediumId:{
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            auto primaryMediumIndex = node->GetPrimaryMediumIndex();
            auto* medium = chunkManager->GetMediumByIndex(primaryMediumIndex);

            BuildYsonFluently(consumer)
                .Value(medium->GetId());
            return true;
        }

        case EInternedAttributeKey::HunkPrimaryMedium: {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            auto hunkPrimaryMediumIndex = node->GetHunkPrimaryMediumIndex();
            if (!hunkPrimaryMediumIndex) {
                break;
            }
            auto* medium = chunkManager->GetMediumByIndex(*hunkPrimaryMediumIndex);

            BuildYsonFluently(consumer)
                .Value(medium->GetName());
            return true;
        }

        case EInternedAttributeKey::HunkPrimaryMediumId: {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            auto hunkPrimaryMediumIndex = node->GetHunkPrimaryMediumIndex();
            if (!hunkPrimaryMediumIndex) {
                break;
            }
            auto* medium = chunkManager->GetMediumByIndex(*hunkPrimaryMediumIndex);

            BuildYsonFluently(consumer)
                .Value(medium->GetId());
            return true;
        }

        case EInternedAttributeKey::CompressionCodec:
            BuildYsonFluently(consumer)
                .Value(node->GetCompressionCodec());
            return true;

        case EInternedAttributeKey::ErasureCodec:
            BuildYsonFluently(consumer)
                .Value(node->GetErasureCodec());
            return true;

        case EInternedAttributeKey::EnableStripedErasure:
            BuildYsonFluently(consumer)
                .Value(node->GetEnableStripedErasure());
            return true;

        case EInternedAttributeKey::HunkErasureCodec:
            // NB: Table node will override this.
            return false;

        case EInternedAttributeKey::SecurityTags:
            BuildYsonFluently(consumer)
                .Value(node->ComputeSecurityTags().Items);
            return true;

        case EInternedAttributeKey::ChunkMergerMode:
            if (isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(FormatEnum(node->GetChunkMergerMode()));
            return true;

        case EInternedAttributeKey::ChunkMergerStatus: {
            if (isExternal) {
                break;
            }

            RequireLeader();

            const auto& chunkManager = Bootstrap_->GetChunkManager();
            BuildYsonFluently(consumer)
                .Value(chunkManager->GetNodeChunkMergerStatus(node->GetId()));
            return true;
        }

        case EInternedAttributeKey::EnableSkynetSharing:
            BuildYsonFluently(consumer)
                .Value(node->GetEnableSkynetSharing());
            return true;

        case EInternedAttributeKey::ChunkMergerInfo: {
            if (isExternal) {
                break;
            }

            const auto& info = node->ChunkMergerInfo();
            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("chunk_count").Value(info.TraversalInfo.ChunkCount)
                    .Item("config_version").Value(info.TraversalInfo.ConfigVersion)
                    .Item("updated_since_last_merge").Value(info.UpdatedSinceLastMerge)
                    .Item("revision").Value(info.Revision)
                .EndMap();
            return true;
        }

        case EInternedAttributeKey::VersionedResourceUsage: {
            if (node->IsTrunk()) {
                break;
            }

            TChunkOwnerDataStatistics extraResourceUsage;
            auto* originator = node->GetOriginator()->As<TChunkOwnerBase>();
            switch (node->GetUpdateMode()) {
                case EUpdateMode::Overwrite:
                    extraResourceUsage = node->ComputeTotalStatistics();
                    break;

                case EUpdateMode::Append:
                    extraResourceUsage = node->DeltaStatistics();
                    break;

                case EUpdateMode::None:
                    switch (originator->GetUpdateMode()) {
                        case EUpdateMode::Overwrite:
                        case EUpdateMode::None:
                            if (node->GetRevision() != originator->GetRevision()) {
                                extraResourceUsage = node->ComputeTotalStatistics();
                            }
                            break;

                        case EUpdateMode::Append:
                            break;

                        default:
                            YT_ABORT();
                    }
                    break;

                default:
                    YT_ABORT();
            }

            BuildYsonFluently(consumer)
                .Value(extraResourceUsage);
            return true;
        }

        case EInternedAttributeKey::TableBackupEnabled: {
            const auto* account = node->Account().Get();

            BuildYsonFluently(consumer)
                .Value(account->GetBackupConfig().has_value());
            return true;
        }

        default:
            break;
    }

    return TNontemplateCypressNodeProxyBase::GetBuiltinAttribute(key, consumer);
}

TFuture<TYsonString> TChunkOwnerNodeProxy::GetBuiltinAttributeAsync(TInternedAttributeKey key)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    auto chunkLists = node->GetChunkLists();
    auto isExternal = node->IsExternal();

    const auto& chunkManagerConfig = Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager;

    switch (key) {
        case EInternedAttributeKey::ChunkIds: {
            if (isExternal) {
                break;
            }
            auto visitor = New<TChunkIdsAttributeVisitor>(
                Bootstrap_,
                chunkLists);
            return visitor->Run();
        }

        case EInternedAttributeKey::CompressionStatistics:
            if (isExternal) {
                break;
            }
            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) { return chunk->GetCompressionCodec(); });

        case EInternedAttributeKey::ErasureStatistics:
            if (isExternal) {
                break;
            }
            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) { return chunk->GetErasureCodec(); });

        case EInternedAttributeKey::MulticellStatistics:
            if (isExternal) {
                break;
            }
            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) { return chunk->GetNativeCellTag(); });

        case EInternedAttributeKey::ChunkFormatStatistics:
            if (isExternal) {
                break;
            }
            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) { return chunk->GetChunkFormat(); });

        case EInternedAttributeKey::ChunkMediaStatistics: {
            if (isExternal) {
                break;
            }

            std::vector<TEphemeralObjectPtr<TChunkList>> ephemeralChunkLists;
            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                ephemeralChunkLists.emplace_back(chunkLists[contentType]);
            }

            auto visitor = New<TChunkReplicasVisitor>(
                Bootstrap_,
                chunkLists);
            return visitor->Run()
                .Apply(BIND([chunkLists = std::move(chunkLists), ephemeralChunkLists = std::move(ephemeralChunkLists), this, this_ = MakeStrong(this)] (const THashMap<TChunkId, TErrorOr<std::vector<TSequoiaChunkReplica>>>& chunkIdToReplicas) {
                    const auto& chunkManager = Bootstrap_->GetChunkManager();
                    const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

                    return ComputeChunkStatistics(
                        Bootstrap_,
                        chunkLists,
                        [chunkReplicaFetcher, chunkIdToReplicas = std::move(chunkIdToReplicas)] (const TChunk* chunk) -> std::optional<int> {
                            auto it = chunkIdToReplicas.find(chunk->GetId());
                            if (it == chunkIdToReplicas.end()) {
                                // Maybe try one more time?
                                THROW_ERROR_EXCEPTION(
                                    NRpc::EErrorCode::TransientFailure,
                                    "Chunk %v replicas were not fetched",
                                    chunk->GetId());
                            }

                            const auto& sequoiaReplicas = it->second
                                .ValueOrThrow();

                            auto replicas = chunkReplicaFetcher->FilterAliveReplicas(sequoiaReplicas);
                            if (replicas.empty()) {
                                return std::nullopt;
                            }

                            // We should choose a single medium for the chunk if there are replicas
                            // with different media. We choose the most frequent medium if more than
                            // half replicas belong to it, otherwise arbitrary one.
                            int chosenMediumIndex = -1;
                            int chosenMediumReplicaCount = 0;

                            for (auto replica : replicas) {
                                int mediumIndex = replica.GetEffectiveMediumIndex();
                                if (mediumIndex == chosenMediumIndex || chosenMediumReplicaCount == 0) {
                                    chosenMediumIndex = mediumIndex;
                                    ++chosenMediumReplicaCount;
                                } else {
                                    --chosenMediumReplicaCount;
                                }
                            }

                            YT_VERIFY(chosenMediumIndex != -1);
                            return chosenMediumIndex;
                        },
                        [=] (int mediumIndex) {
                            return chunkManager->GetMediumByIndexOrThrow(mediumIndex)->GetName();
                        });
            }).AsyncViaGuarded(
                Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
                TError("Error computing chunk statistics")));
        }

        case EInternedAttributeKey::DetailedChunkReplicationStatistics:
        case EInternedAttributeKey::LocalDetailedChunkReplicationStatistics: {
            if (isExternal) {
                break;
            }

            ValidateSuperuserOnAttributeAccess(Bootstrap_->GetSecurityManager(), key.Unintern());

            return GetMulticellChunkReplicationStatuses(
                Bootstrap_,
                chunkLists,
                /*onlyLocal*/ key == EInternedAttributeKey::LocalDetailedChunkReplicationStatistics)
                .Apply(BIND([] (const THashMap<TChunkId, ECrossMediumChunkStatus>& statuses) {
                    TChunkReplicationStatistics statistics;
                    for (auto [chunkId, status] : statuses) {
                        ++statistics.Total;
                        if (Any(status & ECrossMediumChunkStatus::Lost)) {
                            ++statistics.Lost;
                        } else if (Any(status & ECrossMediumChunkStatus::Dead)) {
                            ++statistics.Dead;
                        } else {
                            ++statistics.Available;
                        }

                        if (Any(status & ECrossMediumChunkStatus::DataMissing)) {
                            ++statistics.DataMissing;
                        }

                        if (Any(status & ECrossMediumChunkStatus::ParityMissing)) {
                            ++statistics.ParityMissing;
                        }

                        if (Any(status & ECrossMediumChunkStatus::QuorumMissing)) {
                            ++statistics.QuorumMissing;
                        }

                        if (Any(status & ECrossMediumChunkStatus::MediumWiseLost)) {
                            ++statistics.MediumWiseLost;
                        }
                    }

                    return ConvertToYsonString(statistics);
                })
                .AsyncViaGuarded(
                    NRpc::TDispatcher::Get()->GetHeavyInvoker(),
                    TError("Error computing chunk replication statuses")));
        }

        case EInternedAttributeKey::LostChunkIds:
        case EInternedAttributeKey::LocalLostChunkIds: {
            if (isExternal) {
                break;
            }

            ValidateSuperuserOnAttributeAccess(Bootstrap_->GetSecurityManager(), key.Unintern());

            return GetMulticellChunkReplicationStatuses(
                Bootstrap_,
                chunkLists,
                /*onlyLocal*/ key == EInternedAttributeKey::LocalLostChunkIds)
                .Apply(BIND([
                    maxChunksToReport = chunkManagerConfig->MaxLostChunksToReportInDetailedReplicationStatistics
                ] (const THashMap<TChunkId, ECrossMediumChunkStatus>& statuses) {
                    std::vector<TChunkId> lostChunkIds;
                    for (const auto& [chunkId, status] : statuses) {
                        if (Any(status & ECrossMediumChunkStatus::Lost)) {
                            lostChunkIds.push_back(chunkId);
                        }
                    }
                    std::ranges::sort(lostChunkIds);
                    auto incomplete = std::ssize(lostChunkIds) > maxChunksToReport;
                    lostChunkIds.resize(std::min<int>(std::ssize(lostChunkIds), maxChunksToReport));

                    return BuildYsonStringFluently(EYsonFormat::Text)
                        .DoAttributesIf(incomplete, [] (auto fluent) {
                            fluent
                                .Item("incomplete").Value(true);
                        })
                        .Value(lostChunkIds);
                })
                .AsyncViaGuarded(
                    NRpc::TDispatcher::Get()->GetHeavyInvoker(),
                    TError("Error computing chunk replication statuses")));
        }

        default:
            break;
    }

    return TNontemplateCypressNodeProxyBase::GetBuiltinAttributeAsync(key);
}

bool TChunkOwnerNodeProxy::SetBuiltinAttribute(
    TInternedAttributeKey key,
    const TYsonString& value,
    bool force)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager;

    switch (key) {
        case EInternedAttributeKey::ReplicationFactor: {
            ValidateStorageParametersUpdate();
            int replicationFactor = ConvertTo<int>(value);
            SetReplicationFactor(replicationFactor);
            return true;
        }

        case EInternedAttributeKey::Vital: {
            ValidateStorageParametersUpdate();
            bool vital = ConvertTo<bool>(value);
            SetVital(vital);
            return true;
        }

        case EInternedAttributeKey::PrimaryMedium: {
            ValidateStorageParametersUpdate();
            auto mediumName = ConvertTo<std::string>(value);
            SetPrimaryMedium</*IsHunk*/ false>(mediumName, force);
            return true;
        }

        case EInternedAttributeKey::HunkPrimaryMedium: {
            ValidateStorageParametersUpdate();
            auto mediumName = ConvertTo<std::string>(value);
            SetPrimaryMedium</*IsHunk*/ true>(mediumName, force);
            return true;
        }

        case EInternedAttributeKey::Media: {
            ValidateStorageParametersUpdate();
            auto serializableReplication = ConvertTo<TSerializableChunkReplication>(value);
            SetReplication</*IsHunk*/ false>(serializableReplication);
            return true;
        }

        case EInternedAttributeKey::HunkMedia: {
            ValidateStorageParametersUpdate();
            auto serializableReplication = ConvertTo<TSerializableChunkReplication>(value);
            SetReplication</*IsHunk*/ true>(serializableReplication);
            return true;
        }

        case EInternedAttributeKey::CompressionCodec: {
            if (TrunkNode_->GetType() == EObjectType::Journal) {
                THROW_ERROR_EXCEPTION("Journal compression codec cannot be set");
            }

            ValidateAdHocPermission(EPermission::Write);

            const auto& uninternedKey = key.Unintern();
            auto codec = ConvertTo<NCompression::ECodec>(value);

            ValidateCompressionCodec(
                value,
                config->ForbiddenCompressionCodecs,
                config->ForbiddenCompressionCodecNameToAlias);

            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));
            node->SetCompressionCodec(codec);

            return true;
        }

        case EInternedAttributeKey::ErasureCodec: {
            if (TrunkNode_->GetType() == EObjectType::Journal) {
                THROW_ERROR_EXCEPTION("Journal erasure codec cannot be changed after creation");
            }

            ValidateAdHocPermission(EPermission::Write);
            ValidateErasureCodec(value, config->ForbiddenErasureCodecs);

            const auto& uninternedKey = key.Unintern();
            auto codec = ConvertTo<NErasure::ECodec>(value);
            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));
            node->SetErasureCodec(codec);

            return true;
        }

        case EInternedAttributeKey::EnableStripedErasure: {
            if (TrunkNode_->GetType() == EObjectType::Journal) {
                THROW_ERROR_EXCEPTION("Striped erasure cannot be enabled for journals");
            }

            ValidateAdHocPermission(EPermission::Write);

            const auto& uninternedKey = key.Unintern();
            auto enableStripedErasure = ConvertTo<bool>(value);
            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));
            node->SetEnableStripedErasure(enableStripedErasure);

            return true;
        }

        case EInternedAttributeKey::HunkErasureCodec:
            // NB: Table node will override this.
            THROW_ERROR_EXCEPTION("Hunk erasure codec can only be set for tables");

        case EInternedAttributeKey::Account: {
            if (!TNontemplateCypressNodeProxyBase::SetBuiltinAttribute(key, value, force)) {
                return false;
            }

            const auto& uninternedKey = key.Unintern();
            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));
            if (!node->IsExternal()) {
                ScheduleRequisitionUpdate();
            }
            return true;
        }

        case EInternedAttributeKey::SecurityTags: {
            auto* node = LockThisImpl<TChunkOwnerBase>();

            // This can probably be removed.
            if (node->GetUpdateMode() == EUpdateMode::Append) {
                THROW_ERROR_EXCEPTION("Cannot change security tags of a node in %Qlv update mode",
                    node->GetUpdateMode());
            }

            TSecurityTags securityTags{
                ConvertTo<TSecurityTagsItems>(value)
            };
            securityTags.Normalize();
            securityTags.Validate();

            // TODO(babenko): audit
            YT_TLOG_DEBUG("Updating node security tags")
                .With("NodeId", node->GetVersionedId())
                .With("OldSecurityTags", node->ComputeSecurityTags().Items)
                .With("NewSecurityTags", securityTags.Items);

            const auto& securityManager = Bootstrap_->GetSecurityManager();
            const auto& securityTagsRegistry = securityManager->GetSecurityTagsRegistry();
            node->SnapshotSecurityTags() = securityTagsRegistry->Intern(std::move(securityTags));
            node->DeltaSecurityTags() = {};
            if (!node->IsTrunk()) {
                node->SetSecurityTagsUpdateMode(ESecurityTagsUpdateMode::Overwrite);
            }

            return true;
        }

        case EInternedAttributeKey::ChunkMergerMode: {
            if (config->ChunkMerger->AllowSettingChunkMergerMode) {
                ValidateAdHocPermission(EPermission::Write);
            } else {
                ValidateAdHocPermission(EPermission::Administer);
            }

            const auto& uninternedKey = key.Unintern();
            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));

            auto mode = ConvertTo<EChunkMergerMode>(value);
            node->SetChunkMergerMode(mode);

            if (!node->IsExternal()) {
                MaybeScheduleChunkMerge();
            }
            return true;
        }

        case EInternedAttributeKey::EnableSkynetSharing: {
            ValidateAdHocPermission(EPermission::Write);

            const auto& uninternedKey = key.Unintern();
            auto enable = ConvertTo<bool>(value);
            auto* node = LockThisImpl<TChunkOwnerBase>(TLockRequest::MakeSharedAttribute(uninternedKey));
            node->SetEnableSkynetSharing(enable);

            return true;
        }

        case EInternedAttributeKey::ScheduleReincarnation: {
            auto* node = GetThisImpl<TChunkOwnerBase>();
            if (node->IsExternal()) {
                THROW_ERROR_EXCEPTION("Reincarnation cannot be scheduled for external chunk owners");
            }

            ValidateSuperuserOnAttributeModification(Bootstrap_->GetSecurityManager(), key.Unintern());

            // TODO(kvk1920): Schedule for hunk chunk list.
            const auto& chunkReincarnator = chunkManager->GetChunkReincarnator();
            chunkReincarnator->ScheduleReincarnation(
                node->GetChunkList(),
                ConvertTo<TChunkReincarnationOptions>(value));

            return true;
        }

        default:
            break;
    }

    return TNontemplateCypressNodeProxyBase::SetBuiltinAttribute(key, value, force);
}

bool TChunkOwnerNodeProxy::RemoveBuiltinAttribute(NYTree::TInternedAttributeKey key)
{
    switch (key) {
        case EInternedAttributeKey::HunkPrimaryMedium: {
            ValidateStorageParametersUpdate();
            RemoveHunkPrimaryMedium();
            return true;
        }

        default:
            break;
    }

    return TNontemplateCypressNodeProxyBase::RemoveBuiltinAttribute(key);
}

void TChunkOwnerNodeProxy::OnStorageParametersUpdated()
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    if (node->IsExternal()) {
        return;
    }

    ScheduleRequisitionUpdate();

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    tabletManager->OnNodeStorageParametersUpdated(node);
}

void TChunkOwnerNodeProxy::SetReplicationFactor(int replicationFactor)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    auto mediumIndex = node->GetPrimaryMediumIndex();
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto* medium = chunkManager->GetMediumByIndex(mediumIndex);

    auto replication = node->Replication();
    if (replication.Get(mediumIndex).GetReplicationFactor() == replicationFactor) {
        return;
    }

    ValidateReplicationFactor(replicationFactor);
    ValidatePermission(medium, EPermission::Use);

    auto policy = replication.Get(mediumIndex);
    policy.SetReplicationFactor(replicationFactor);
    replication.Set(mediumIndex, policy);
    ValidateChunkReplication(chunkManager, replication, mediumIndex);

    node->Replication() = replication;
    OnStorageParametersUpdated();
}

void TChunkOwnerNodeProxy::SetVital(bool vital)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    auto& replication = node->Replication();
    if (replication.GetVital() == vital) {
        return;
    }

    replication.SetVital(vital);
    OnStorageParametersUpdated();
}

template <bool IsHunk>
void TChunkOwnerNodeProxy::SetReplication(
    const TSerializableChunkReplication& serializableReplication)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto& replication = IsHunk ? node->HunkReplication() : node->Replication();

    // Copying for modification.
    auto newReplication = replication;
    // Preserves vitality.
    serializableReplication.ToChunkReplication(&newReplication, chunkManager);

    // Hunk primary medium index is nullable and requires additional validation.
    if constexpr (IsHunk) {
        if (!node->GetHunkPrimaryMediumIndex()) {
            THROW_ERROR_EXCEPTION("Cannot modify %Qv since %Qv is not set, consider setting it first",
                EInternedAttributeKey::HunkMedia.Unintern(),
                EInternedAttributeKey::HunkPrimaryMedium.Unintern());
        }
    }

    auto mediumIndex = IsHunk ? *node->GetHunkPrimaryMediumIndex() : node->GetPrimaryMediumIndex();

    ValidateMediaChange(replication, mediumIndex, newReplication);

    replication = newReplication;
    // NB: this is excessive both when IsHunk and when !IsHunk but the code cleaner.
    OnStorageParametersUpdated();

    const auto* medium = chunkManager->GetMediumByIndex(mediumIndex);
    YT_TLOG_DEBUG("Chunk owner replication changed")
        .With("Hunk", IsHunk)
        .With("NodeId", node->GetId())
        .With("PrimaryMedium", medium->GetName())
        .With("Replication", replication);
}

template <bool IsHunk>
void TChunkOwnerNodeProxy::SetPrimaryMedium(const std::string& mediumName, bool force)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto* medium = chunkManager->GetMediumByNameOrThrow(mediumName);

    TChunkReplication newReplication;
    auto shouldProceed = IsHunk
        ? ValidatePrimaryMediumChange(
            *medium,
            node->GetHunkPrimaryMediumIndex(),
            &newReplication,
            node->HunkReplication())
        : ValidatePrimaryMediumChange(
            *medium,
            node->GetPrimaryMediumIndex(),
            &newReplication,
            node->Replication());

    if (!shouldProceed) {
        return;
    }

    // TODO(shakurov): do chunk owner's TotalStatistics include hunks? Or are they
    // completely unaccounted atm? In any case, this validation is not entirely correct.
    if constexpr (!IsHunk) {
        if (!force) {
            ValidateResourceUsageIncreaseOnPrimaryMediumChange(medium, newReplication);
        }
    }

    if constexpr (IsHunk) {
        node->HunkReplication() = newReplication;
        node->SetHunkPrimaryMediumIndex(medium->GetIndex());
    } else {
        node->Replication() = newReplication;
        node->SetPrimaryMediumIndex(medium->GetIndex());
    }

    OnStorageParametersUpdated();

    YT_TLOG_DEBUG("Chunk owner primary medium changed")
        .With("Hunk", IsHunk)
        .With("NodeId", node->GetId())
        .With("PrimaryMedium", medium->GetName());
}

void TChunkOwnerNodeProxy::RemoveHunkPrimaryMedium()
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    auto hunkPrimaryMediumIndex = node->GetHunkPrimaryMediumIndex();
    if (!hunkPrimaryMediumIndex) {
        return;
    }

    node->ResetHunkPrimaryMediumIndex();
    node->HunkReplication().ClearEntries();

    OnStorageParametersUpdated();

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto* hunkPrimaryMedium = chunkManager->GetMediumByIndex(*hunkPrimaryMediumIndex);
    auto* primaryMedium = chunkManager->GetMediumByIndex(node->GetPrimaryMediumIndex());

    YT_TLOG_DEBUG("Chunk owner hunk primary medium removed, falling back to main primary medium")
        .With("NodeId", node->GetId())
        .With("HunkPrimaryMedium", hunkPrimaryMedium->GetName())
        .With("MainPrimaryMedium", primaryMedium->GetName());
}

void TChunkOwnerNodeProxy::ValidateResourceUsageIncreaseOnPrimaryMediumChange(TMedium* newPrimaryMedium, const TChunkReplication& newReplication)
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->IsTrunk());

    auto newPrimaryMediumIndex = newPrimaryMedium->GetIndex();
    auto* account = node->Account().Get();
    auto statistics = node->ComputeTotalStatistics();

    const auto& securityManager = Bootstrap_->GetSecurityManager();
    securityManager->ValidateResourceUsageIncrease(account, TClusterResources().SetMediumDiskSpace(
        newPrimaryMediumIndex,
        CalculateDiskSpaceUsage(
            newReplication.Get(newPrimaryMediumIndex).GetReplicationFactor(),
            statistics.RegularDiskSpace,
            statistics.ErasureDiskSpace)));
}

void TChunkOwnerNodeProxy::ValidateReadLimit(const NChunkClient::NProto::TReadLimit& /*readLimit*/) const
{ }

void TChunkOwnerNodeProxy::MaybeScheduleChunkMerge()
{
    auto* node = GetThisImpl<TChunkOwnerBase>();

    if (node->IsTrunk() && node->GetChunkMergerMode() != EChunkMergerMode::None) {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        chunkManager->ScheduleChunkMerge(node);
    }
}

void TChunkOwnerNodeProxy::ScheduleRequisitionUpdate()
{
    auto* node = GetThisImpl<TChunkOwnerBase>();

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    for (auto* chunkList : node->GetChunkLists()) {
        if (chunkList) {
            chunkManager->ScheduleChunkRequisitionUpdate(chunkList);
        }
    }
}

TComparator TChunkOwnerNodeProxy::GetComparator() const
{
    return TComparator();
}

void TChunkOwnerNodeProxy::ValidateInUpdate()
{
    auto* node = GetThisImpl<TChunkOwnerBase>();
    if (node->GetUpdateMode() == EUpdateMode::None) {
        THROW_ERROR_EXCEPTION("Node is not in an update mode");
    }
}

void TChunkOwnerNodeProxy::ValidateBeginUpload()
{ }

void TChunkOwnerNodeProxy::ValidateStorageParametersUpdate()
{
    ValidateNoTransaction();
}

void TChunkOwnerNodeProxy::GetBasicAttributes(TGetBasicAttributesContext* context)
{
    TBase::GetBasicAttributes(context);

    const auto* node = GetThisImpl<TChunkOwnerBase>();
    if (node->IsExternal()) {
        context->ExternalCellTag = node->GetExternalCellTag();
    }

    if (context->PopulateSecurityTags) {
        context->SecurityTags = node->ComputeSecurityTags();
    }

    context->ChunkCount = node->ComputeTotalStatistics().ChunkCount;

    auto* transaction = GetTransaction();
    if (node->IsExternal()) {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        context->ExternalTransactionId = transactionManager->GetNearestExternalizedTransactionAncestor(
            transaction,
            node->GetExternalCellTag());
    }
}

void TChunkOwnerNodeProxy::ReplicateBeginUploadRequestToExternalCell(
    TChunkOwnerBase* node,
    TTransactionId uploadTransactionId,
    NChunkClient::NProto::TReqBeginUpload* request,
    TChunkOwnerBase::TBeginUploadContext& uploadContext) const
{
    auto externalCellTag = node->GetExternalCellTag();
    const auto& transactionManager = Bootstrap_->GetTransactionManager();
    auto externalizedTransactionId = node->IsExternal()
        ? transactionManager->ExternalizeTransaction(Transaction_, {externalCellTag})
        : GetObjectId(Transaction_);

    auto replicationRequest = TChunkOwnerYPathProxy::BeginUpload(FromObjectId(GetId()));
    replicationRequest->set_update_mode(request->update_mode());
    replicationRequest->set_lock_mode(request->lock_mode());

    if (request->has_schema_mode()) {
        replicationRequest->set_schema_mode(request->schema_mode());
    }

    if (request->has_optimize_for()) {
        replicationRequest->set_optimize_for(request->optimize_for());
    }

    ToProto(replicationRequest->mutable_upload_transaction_id(), uploadTransactionId);
    if (request->has_upload_transaction_title()) {
        replicationRequest->set_upload_transaction_title(request->upload_transaction_title());
    }

    // NB: Journals and files have no schema.
    if (uploadContext.TableSchema) {
        auto tableSchemaId = uploadContext.TableSchema->GetId();
        ToProto(replicationRequest->mutable_table_schema_id(), tableSchemaId);
    }

    if (uploadContext.ChunkSchema) {
        if (!uploadContext.ChunkSchema->IsExported(externalCellTag)) {
            ToProto(replicationRequest->mutable_chunk_schema(), uploadContext.ChunkSchema->AsCompactTableSchema());
        }

        auto chunkSchemaId = uploadContext.ChunkSchema->GetId();
        ToProto(replicationRequest->mutable_chunk_schema_id(), chunkSchemaId);
    }

    SetTransactionId(replicationRequest, externalizedTransactionId);
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    // NB: Upload_transaction_timeout must remain null
    // NB: Upload_transaction_secondary_cell_tags must remain empty
    multicellManager->PostToMaster(replicationRequest, externalCellTag);
}

void TChunkOwnerNodeProxy::ReplicateEndUploadRequestToExternalCell(
    TChunkOwnerBase* node,
    NChunkClient::NProto::TReqEndUpload* request) const
{
    auto externalCellTag = node->GetExternalCellTag();
    const auto& transactionManager = Bootstrap_->GetTransactionManager();
    auto externalizedTransactionId = transactionManager->ExternalizeTransaction(Transaction_, {externalCellTag});

    auto replicationRequest = TChunkOwnerYPathProxy::EndUpload(FromObjectId(GetId()));
    if (request->has_statistics()) {
        replicationRequest->mutable_statistics()->CopyFrom(request->statistics());
    }
    if (request->has_optimize_for()) {
        replicationRequest->set_optimize_for(request->optimize_for());
    }
    if (request->has_chunk_format()) {
        replicationRequest->set_chunk_format(request->chunk_format());
    }
    if (request->has_compression_codec()) {
        replicationRequest->set_compression_codec(request->compression_codec());
    }
    if (request->has_erasure_codec()) {
        replicationRequest->set_erasure_codec(request->erasure_codec());
    }
    if (request->has_md5_hasher()) {
        replicationRequest->mutable_md5_hasher()->CopyFrom(request->md5_hasher());
    }
    if (request->has_security_tags()) {
        replicationRequest->mutable_security_tags()->CopyFrom(request->security_tags());
    }

    SetTransactionId(replicationRequest, externalizedTransactionId);
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    multicellManager->PostToMaster(replicationRequest, externalCellTag);
}

TMasterTableSchema* TChunkOwnerNodeProxy::CalculateEffectiveMasterTableSchema(
    TChunkOwnerBase* node,
    TCompactTableSchemaPtr schema,
    TMasterTableSchemaId schemaId,
    TTransaction* schemaHolder)
{
    const auto& tableManager = Bootstrap_->GetTableManager();
    if (node->IsNative()) {
        if (schema) {
            return tableManager->GetOrCreateNativeMasterTableSchema(std::move(schema), schemaHolder);
        }

        if (schemaId) {
            return tableManager->GetMasterTableSchemaOrThrow(schemaId);
        }

        return tableManager->GetEmptyMasterTableSchema();
    }

    YT_VERIFY(schemaId);

    if (schema) {
        return tableManager->CreateImportedTemporaryMasterTableSchema(std::move(schema), schemaHolder, schemaId);
    }

    return tableManager->GetMasterTableSchema(schemaId);
}

DEFINE_YPATH_SERVICE_METHOD(TChunkOwnerNodeProxy, Fetch)
{
    DeclareNonMutating();

    context->AnnotateRequest()
        .With("OmitDynamicStores", request->omit_dynamic_stores())
        .With("ThrowOnChunkViews", request->throw_on_chunk_views());

    // NB: No need for a permission check;
    // the client must have invoked GetBasicAttributes.

    ValidateNotExternal();

    TFetchContext fetchContext;
    fetchContext.FetchParityReplicas = request->fetch_parity_replicas();
    fetchContext.OmitDynamicStores = request->omit_dynamic_stores();
    fetchContext.ThrowOnChunkViews = request->throw_on_chunk_views();
    fetchContext.SupportedChunkFeatures = FromProto<NChunkClient::EChunkFeatures>(request->supported_chunk_features());
    fetchContext.AddressType = request->has_address_type()
        ? FromProto<EAddressType>(request->address_type())
        : EAddressType::InternalRpc;

    const auto* node = GetThisImpl<TChunkOwnerBase>();
    auto chunkLists = node->GetChunkLists();
    const auto& comparator = GetComparator();
    for (const auto& protoRange : request->ranges()) {
        ValidateReadLimit(protoRange.lower_limit());
        ValidateReadLimit(protoRange.upper_limit());

        auto& range = fetchContext.Ranges.emplace_back();
        FromProto(&range, protoRange, comparator.GetLength());
    }

    auto contentType = FromProto<EChunkListContentType>(request->chunk_list_content_type());
    auto visitor = New<TFetchChunkVisitor>(
        Bootstrap_,
        std::move(chunkLists),
        context,
        std::move(fetchContext),
        std::move(comparator),
        contentType);
    visitor->Run();
}

DEFINE_YPATH_SERVICE_METHOD(TChunkOwnerNodeProxy, BeginUpload)
{
    DeclareMutating();

    TChunkOwnerBase::TBeginUploadContext uploadContext(Bootstrap_);
    uploadContext.Mode = FromProto<EUpdateMode>(request->update_mode());
    if (uploadContext.Mode != EUpdateMode::Append && uploadContext.Mode != EUpdateMode::Overwrite) {
        THROW_ERROR_EXCEPTION("Invalid update mode %Qlv for a chunk owner node",
            uploadContext.Mode);
    }

    YT_LOG_ACCESS(
        context,
        GetId(),
        GetPath(),
        Transaction_,
        {{"mode", FormatEnum(uploadContext.Mode)}});

    auto lockMode = FromProto<ELockMode>(request->lock_mode());

    auto uploadTransactionTitle = request->has_upload_transaction_title()
        ? std::make_optional(request->upload_transaction_title())
        : std::nullopt;

    auto uploadTransactionTimeout = request->has_upload_transaction_timeout()
        ? std::make_optional(FromProto<TDuration>(request->upload_transaction_timeout()))
        : std::nullopt;

    auto tableSchema = request->has_table_schema()
        ? New<TCompactTableSchema>(request->table_schema())
        : nullptr;

    auto tableSchemaId = FromProto<TMasterTableSchemaId>(request->table_schema_id());

    auto chunkSchema = request->has_chunk_schema()
        ? New<TCompactTableSchema>(request->chunk_schema())
        : nullptr;

    auto offloadedSchemaDestruction = Finally([&] {
        if (tableSchema || chunkSchema) {
            NRpc::TDispatcher::Get()->GetHeavyInvoker()->Invoke(
                BIND([tableSchema = std::move(tableSchema), chunkSchema = std::move(chunkSchema)] { }));
        }
    });

    auto chunkSchemaId = FromProto<TMasterTableSchemaId>(request->chunk_schema_id());

    uploadContext.SchemaMode = FromProto<ETableSchemaMode>(request->schema_mode());

    if (request->has_optimize_for()) {
        uploadContext.OptimizeFor = FromProto<EOptimizeFor>(request->optimize_for());
    }

    auto uploadTransactionIdHint = FromProto<TTransactionId>(request->upload_transaction_id());

    auto replicatedToCellTags = FromProto<TCellTagSet>(request->upload_transaction_secondary_cell_tags());

    auto* node = GetThisImpl<TChunkOwnerBase>();
    auto nativeCellTag = node->GetNativeCellTag();
    auto externalCellTag = node->GetExternalCellTag();

    // Make sure |replicatedToCellTags| contains the external cell tag and
    // does not contain the native cell tag.
    if (externalCellTag >= MinValidCellTag && externalCellTag <= MaxValidCellTag) {
        replicatedToCellTags.insert(externalCellTag);
    }
    replicatedToCellTags.erase(nativeCellTag);

    // Construct |replicateStartToCellTags| containing the tags of cells
    // the upload transaction will be ultimately replicated to. This list never contains
    // the external cell tag.
    auto replicateStartToCellTags = replicatedToCellTags;
    replicateStartToCellTags.erase(externalCellTag);

    context->AnnotateRequest()
        .With("SchemaMode", uploadContext.SchemaMode)
        .With("UpdateMode", uploadContext.Mode)
        .With("OptimizeFor", uploadContext.OptimizeFor)
        .With("LockMode", lockMode)
        .With("Title", uploadTransactionTitle)
        .With("Timeout", uploadTransactionTimeout)
        .With("ReplicatedToCellTags", replicatedToCellTags)
        .With("IsTableSchemaPresent", tableSchema || tableSchemaId)
        .With("TableSchemaId", tableSchemaId)
        .With("ChunkSchemaId", chunkSchemaId);

    const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager;
    if (config->EnablePermissionValidationDuringUpload && node->IsNative()) {
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(node, EPermission::Write);
    }

    ValidateBeginUpload();

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& cypressManager = Bootstrap_->GetCypressManager();
    const auto& transactionManager = Bootstrap_->GetTransactionManager();
    const auto& tableManager = Bootstrap_->GetTableManager();

    YT_TLOG_ALERT_IF(
        !IsSchemafulType(node->GetType()) && (tableSchema || tableSchemaId),
        "Received a schema or schema ID while beginning upload into a non-schemaful node")
        .With("NodeId", node->GetId())
        .With("Schema", tableManager->GetHeavyTableSchemaSync(tableSchema))
        .With("SchemaId", tableSchemaId);

    YT_TLOG_ALERT_IF(
        !IsSchemafulType(node->GetType()) && (chunkSchema || chunkSchemaId),
        "Received a chunk schema or chunk schema ID while beginning upload into a non-schemaful node")
        .With("NodeId", node->GetId())
        .With("ChunkSchema", tableManager->GetHeavyTableSchemaSync(chunkSchema))
        .With("ChunkSchemaId", chunkSchemaId);

    std::vector<TTransactionRawPtr> prerequisiteTransactions;
    prerequisiteTransactions.reserve(request->upload_prerequisite_transaction_ids_size());
    for (auto id : request->upload_prerequisite_transaction_ids()) {
        auto transactionId = FromProto<TTransactionId>(id);
        auto* transaction = transactionManager->GetAndValidatePrerequisiteTransaction(transactionId);
        prerequisiteTransactions.push_back(transaction);
    }

    auto* uploadTransaction = transactionManager->StartUploadTransaction(
        /*parent*/ Transaction_,
        prerequisiteTransactions,
        replicatedToCellTags,
        uploadTransactionTimeout,
        uploadTransactionTitle,
        uploadTransactionIdHint);

    auto* lockedNode = cypressManager
        ->LockNode(TrunkNode_, uploadTransaction, lockMode, false, true)
        ->As<TChunkOwnerBase>();

    if (IsSchemafulType(node->GetType())) {
        tableManager->ValidateTableSchemaCorrespondence(
            node->GetVersionedId(),
            tableSchema,
            tableSchemaId);

        uploadContext.TableSchema = CalculateEffectiveMasterTableSchema(node, std::move(tableSchema), tableSchemaId, uploadTransaction);

        // NB: Chunk schema is at least as strict as the table schema, possibly more strict.
        // Thus we can send extra information only when they differ, and otherwise treat them the same way.
        if (chunkSchema || chunkSchemaId) {
            tableManager->ValidateTableSchemaCorrespondence(
                node->GetVersionedId(),
                chunkSchema,
                chunkSchemaId,
                /*tableSchemaFromConstrainedSchema*/ nullptr,
                /*isChunkSchema*/ true);

            uploadContext.ChunkSchema = CalculateEffectiveMasterTableSchema(node, std::move(chunkSchema), chunkSchemaId, uploadTransaction);
            ToProto(response->mutable_upload_chunk_schema_id(), uploadContext.ChunkSchema->GetId());
        } else {
            ToProto(response->mutable_upload_chunk_schema_id(), uploadContext.TableSchema->GetId());
        }
    }

    lockedNode->ValidateBeginUpload(uploadContext);

    if (!node->IsExternal()) {
        switch (uploadContext.Mode) {
            case EUpdateMode::Append: {
                auto* snapshotChunkList = lockedNode->GetChunkList();
                switch (snapshotChunkList->GetKind()) {
                    case EChunkListKind::Static: {
                        auto* newChunkList = chunkManager->CreateChunkList(EChunkListKind::Static);
                        newChunkList->AddOwningNode(lockedNode);

                        snapshotChunkList->RemoveOwningNode(lockedNode);
                        lockedNode->SetChunkList(newChunkList);

                        chunkManager->AttachToChunkList(newChunkList, {snapshotChunkList});

                        auto* appendDeltaChunkList = chunkManager->CreateChunkList(EChunkListKind::Static);
                        chunkManager->AttachToChunkList(newChunkList, {appendDeltaChunkList});

                        context->AnnotateResponse()
                            .With("NewChunkListId", newChunkList->GetId())
                            .With("SnapshotChunkListId", snapshotChunkList->GetId())
                            .With("AppendDeltaChunkListId", appendDeltaChunkList->GetId());
                        break;
                    }

                    case EChunkListKind::SortedDynamicRoot: {
                        auto* newChunkList = chunkManager->CreateChunkList(EChunkListKind::SortedDynamicRoot);
                        newChunkList->AddOwningNode(lockedNode);
                        snapshotChunkList->RemoveOwningNode(lockedNode);
                        lockedNode->SetChunkList(newChunkList);

                        for (int tabletIndex = 0; tabletIndex < ssize(snapshotChunkList->Children()); ++tabletIndex) {
                            auto* newTabletChunkList = chunkManager->CreateChunkList(EChunkListKind::SortedDynamicTablet);
                            auto* appendDeltaChunkList = chunkManager->CreateChunkList(EChunkListKind::SortedDynamicSubtablet);

                            chunkManager->AttachToChunkList(
                                newTabletChunkList,
                                {snapshotChunkList->Children()[tabletIndex], appendDeltaChunkList});

                            chunkManager->AttachToChunkList(newChunkList, {newTabletChunkList});

                            newTabletChunkList->SetPivotKey(snapshotChunkList->Children()[tabletIndex]->AsChunkList()->GetPivotKey());
                        }

                        context->AnnotateResponse()
                            .With("NewChunkListId", newChunkList->GetId())
                            .With("SnapshotChunkListId", snapshotChunkList->GetId());
                        break;
                    }

                    case EChunkListKind::JournalRoot:
                        break;

                    default:
                        THROW_ERROR_EXCEPTION("Unsupported chunk list kind %Qlv",
                            snapshotChunkList->GetKind());
                }
                break;
            }

            case EUpdateMode::Overwrite: {
                auto* oldMainChunkList = lockedNode->GetChunkList();
                switch (oldMainChunkList->GetKind()) {
                    case EChunkListKind::Static:
                    case EChunkListKind::SortedDynamicRoot: {
                        auto processChunkList = [&] (EChunkListContentType contentType, EChunkListKind appendChunkListKind) {
                            auto* oldChunkList = lockedNode->GetChunkList(contentType);
                            if (!oldChunkList) {
                                YT_VERIFY(
                                    contentType == EChunkListContentType::Hunk &&
                                    oldMainChunkList->GetKind() == EChunkListKind::Static);
                                return;
                            }

                            auto* newChunkList = chunkManager->CreateChunkList(oldChunkList->GetKind());
                            newChunkList->AddOwningNode(lockedNode);
                            lockedNode->SetChunkList(contentType, newChunkList);

                            if (oldMainChunkList->GetKind() == EChunkListKind::SortedDynamicRoot) {
                                for (int tabletIndex = 0; tabletIndex < ssize(oldMainChunkList->Children()); ++tabletIndex) {
                                    auto* newTabletChunkList = chunkManager->CreateChunkList(appendChunkListKind);
                                    if (!newTabletChunkList->IsHunkRelated()) {
                                        newTabletChunkList->SetPivotKey(
                                            oldMainChunkList->Children()[tabletIndex]->AsChunkList()->GetPivotKey());
                                    }

                                    chunkManager->AttachToChunkList(newChunkList, {newTabletChunkList});
                                }
                            } else if (oldMainChunkList->GetKind() == EChunkListKind::Static &&
                                contentType == EChunkListContentType::Hunk)
                            {
                                auto* appendChunkList = chunkManager->CreateChunkList(appendChunkListKind);
                                chunkManager->AttachToChunkList(newChunkList, {appendChunkList});
                            }

                            oldChunkList->RemoveOwningNode(lockedNode);
                        };
                        processChunkList(EChunkListContentType::Main, EChunkListKind::SortedDynamicTablet);
                        processChunkList(EChunkListContentType::Hunk, EChunkListKind::Hunk);

                        auto hunkChunkListId = lockedNode->GetHunkChunkList()
                            ? lockedNode->GetHunkChunkList()->GetId()
                            : NullChunkListId;
                        context->AnnotateResponse()
                            .With("NewChunkListId", lockedNode->GetChunkList()->GetId())
                            .With("NewHunkChunkListId", hunkChunkListId);

                        break;
                    }

                    case EChunkListKind::JournalRoot:
                        break;

                    default:
                        THROW_ERROR_EXCEPTION("Unsupported chunk list kind %Qlv",
                            oldMainChunkList->GetKind());
                }
                break;
            }

            default:
                THROW_ERROR_EXCEPTION("Unsupported update mode %Qlv",
                    uploadContext.Mode);
        }
    }

    auto uploadTransactionId = uploadTransaction->GetId();
    ToProto(response->mutable_upload_transaction_id(), uploadTransactionId);

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    response->set_cell_tag(ToProto(externalCellTag == NotReplicatedCellTagSentinel
        ? multicellManager->GetCellTag()
        : externalCellTag));

    lockedNode->BeginUpload(uploadContext);

    if (node->IsExternal()) {
        ReplicateBeginUploadRequestToExternalCell(node, uploadTransactionId, request, uploadContext);
    }

    if (!replicateStartToCellTags.empty()) {
        for (auto dstCellTag : replicateStartToCellTags) {
            auto externalizedTransactionId =
                transactionManager->ExternalizeTransaction(Transaction_, {dstCellTag});

            transactionManager->PostForeignTransactionStart(
                uploadTransaction,
                uploadTransactionId,
                externalizedTransactionId,
                {dstCellTag});
        }
    }

    context->AnnotateResponse()
        .With("UploadTransactionId", uploadTransactionId);
    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TChunkOwnerNodeProxy, GetUploadParams)
{
    DeclareNonMutating();

    bool fetchLastKey = request->fetch_last_key();
    bool fetchHunkChunkListId = request->fetch_hunk_chunk_list_id();
    bool fetchTabletHunkChunkListIds = request->fetch_tablet_hunk_chunk_list_ids();

    context->AnnotateRequest()
        .With("FetchLastKey", fetchLastKey)
        .With("FetchHunkChunkListId", fetchHunkChunkListId)
        .With("FetchTabletHunkChunkListIds", fetchTabletHunkChunkListIds);

    ValidateNotExternal();
    ValidateInUpdate();

    if (fetchHunkChunkListId && fetchTabletHunkChunkListIds) {
        THROW_ERROR_EXCEPTION("Parameters \"fetch_hunk_chunk_list_id\" and \"fetch_tablet_hunk_chunk_list_ids\" "
            "cannot be set to \"true\" simultaneously");
    }

    auto* node = GetThisImpl<TChunkOwnerBase>();
    auto* chunkList = node->GetChunkList();
    switch (chunkList->GetKind()) {
        case EChunkListKind::Static:
        case EChunkListKind::JournalRoot: {
            auto* snapshotChunkList = node->GetSnapshotChunkList();
            auto* appendDeltaChunkList = node->GetAppendDeltaChunkList();

            // NB: No hunk chunk list here as we only support appending into main chunk list.
            const auto& uploadChunkListId = appendDeltaChunkList->GetId();
            ToProto(response->mutable_chunk_list_id(), uploadChunkListId);

            if (fetchLastKey) {
                TLegacyOwningKey lastKey;
                if (!IsEmpty(snapshotChunkList)) {
                    lastKey = GetUpperBoundKeyOrThrow(snapshotChunkList);
                }
                ToProto(response->mutable_last_key(), lastKey);
            }

            response->set_row_count(snapshotChunkList->Statistics().RowCount);

            std::optional<TMD5Hasher> md5Hasher;
            node->GetUploadParams(&md5Hasher);
            ToProto(response->mutable_md5_hasher(), md5Hasher);

            context->AnnotateResponse()
                .With("UploadChunkListId", uploadChunkListId)
                .With("HasLastKey", response->has_last_key())
                .With("RowCount", response->row_count());
            break;
        }

        case EChunkListKind::SortedDynamicRoot: {
            auto updateMode = node->GetUpdateMode();

            auto* trunkChunkList = node->GetTrunkNode()->As<TChunkOwnerBase>()->GetChunkList();

            // COMPAT(dave11ar): Remove when all branched append chunk lists will be in new format.
            bool isOldAppendChunkList = updateMode == EUpdateMode::Append && !chunkList->IsNewAppendTabletChunkList();

            for (int tabletIndex = 0; tabletIndex < ssize(trunkChunkList->Children()); ++tabletIndex) {
                auto* tabletChunkList = chunkList->Children()[tabletIndex]->AsChunkList();

                auto chunkListKind = tabletChunkList->GetKind();
                if (chunkListKind != EChunkListKind::SortedDynamicTablet &&
                    (!isOldAppendChunkList || chunkListKind != EChunkListKind::SortedDynamicSubtablet))
                {
                    THROW_ERROR_EXCEPTION("Chunk list %v has unexpected kind %Qlv",
                        tabletChunkList->GetId(),
                        chunkListKind);
                }

                // COMPAT(dave11ar): Remove when all branched append chunk lists will be in new format.
                if (updateMode == EUpdateMode::Overwrite || !tabletChunkList->IsNewAppendTabletChunkList()) {
                    ToProto(response->add_tablet_chunk_list_ids(), tabletChunkList->GetId());
                } else {
                    auto appendTabletChunkLists = tabletChunkList->GetAppendTabletChunkLists();
                    ToProto(response->add_tablet_chunk_list_ids(), appendTabletChunkLists.AppendDeltaChunkList->GetId());
                }

                ToProto(response->add_pivot_keys(), tabletChunkList->GetPivotKey());
            }

            break;
        }

        default:
            THROW_ERROR_EXCEPTION("Chunk list %v has unexpected kind %Qlv",
                chunkList->GetId(),
                chunkList->GetKind());
    }

    if (fetchHunkChunkListId || fetchTabletHunkChunkListIds) {
        auto* hunkChunkList = node->GetHunkChunkList();
        if (!hunkChunkList) {
            THROW_ERROR_EXCEPTION("Requested hunk chunk list ids when there is no root hunk chunk list");
        }

        if (fetchHunkChunkListId && hunkChunkList->Children().size() != 1) {
            THROW_ERROR_EXCEPTION("Unexpected number of child hunk chunk lists: expected 1, got %v",
                hunkChunkList->Children().size());
        }

        for (auto childChunkList : hunkChunkList->Children()) {
            auto chunkListKind = childChunkList->AsChunkList()->GetKind();
            if (chunkListKind != EChunkListKind::Hunk) {
                THROW_ERROR_EXCEPTION("Chunk list %v has unexpected kind %Qlv when %Qv expected",
                    childChunkList->GetId(),
                    chunkListKind,
                    EChunkListKind::Hunk);
            }

            if (fetchHunkChunkListId) {
                ToProto(response->mutable_hunk_chunk_list_id(), childChunkList->GetId());
            } else {
                ToProto(response->add_tablet_hunk_chunk_list_ids(), childChunkList->GetId());
            }
        }
    }

    response->set_max_heavy_columns(Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager->MaxHeavyColumns);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TChunkOwnerNodeProxy, EndUpload)
{
    DeclareMutating();

    TChunkOwnerBase::TEndUploadContext uploadContext;

    if (request->has_statistics()) {
        uploadContext.Statistics = FromProto<TChunkOwnerDataStatistics>(request->statistics());
    }

    if (request->has_optimize_for()) {
        uploadContext.OptimizeFor = FromProto<EOptimizeFor>(request->optimize_for());
    }

    if (request->has_chunk_format()) {
        uploadContext.ChunkFormat = FromProto<EChunkFormat>(request->chunk_format());
    }

    if (request->has_md5_hasher()) {
        uploadContext.MD5Hasher = FromProto<std::optional<TMD5Hasher>>(request->md5_hasher());
    }

    if (request->has_security_tags()) {
        TSecurityTags securityTags{
            FromProto<TSecurityTagsItems>(request->security_tags().items())
        };
        securityTags.Normalize();
        securityTags.Validate();

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        const auto& securityTagsRegistry = securityManager->GetSecurityTagsRegistry();
        uploadContext.SecurityTags = securityTagsRegistry->Intern(std::move(securityTags));
    }

    if (request->has_compression_codec()) {
        uploadContext.CompressionCodec = FromProto<NCompression::ECodec>(request->compression_codec());
    }

    if (request->has_erasure_codec()) {
        uploadContext.ErasureCodec = FromProto<NErasure::ECodec>(request->erasure_codec());
    }

    context->AnnotateRequest()
        .With("Statistics", uploadContext.Statistics)
        .With("CompressionCodec", uploadContext.CompressionCodec)
        .With("ErasureCodec", uploadContext.ErasureCodec)
        .With("ChunkFormat", uploadContext.ChunkFormat)
        .With("MD5Hasher", uploadContext.MD5Hasher.has_value())
        .With("OptimizeFor", uploadContext.OptimizeFor);

    ValidateTransaction();
    ValidateInUpdate();

    if (uploadContext.ChunkFormat && uploadContext.OptimizeFor) {
        ValidateTableChunkFormatAndOptimizeFor(*uploadContext.ChunkFormat, *uploadContext.OptimizeFor);
    }

    auto* node = GetThisImpl<TChunkOwnerBase>();
    YT_VERIFY(node->GetTransaction() == Transaction_);

    node->EndUpload(uploadContext);

    if (node->IsExternal()) {
        ReplicateEndUploadRequestToExternalCell(node, request);
    }

    SetModified(EModificationType::Content);

    if (node->IsNative()) {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->CommitMasterTransaction(Transaction_, /*options*/ {});
    }

    context->Reply();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
