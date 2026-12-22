#include "chunk_tree.h"

#include "chunk.h"
#include "chunk_list.h"
#include "chunk_view.h"
#include "dynamic_store.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NChunkServer {

using namespace NObjectServer;
using namespace NTabletClient;
using namespace NCellMaster;
using namespace NChunkClient;

////////////////////////////////////////////////////////////////////////////////

TChunk* TChunkTree::AsChunk()
{
    YT_VERIFY(IsPhysicalChunkType(GetType()));
    return As<TChunk>();
}

const TChunk* TChunkTree::AsChunk() const
{
    YT_VERIFY(IsPhysicalChunkType(GetType()));
    return As<TChunk>();
}

TChunkView* TChunkTree::AsChunkView()
{
    YT_VERIFY(IsChunkView());
    return As<TChunkView>();
}

const TChunkView* TChunkTree::AsChunkView() const
{
    YT_VERIFY(IsChunkView());
    return As<TChunkView>();
}

TDynamicStore* TChunkTree::AsDynamicStore()
{
    YT_VERIFY(IsDynamicTabletStoreType(GetType()));
    return As<TDynamicStore>();
}

const TDynamicStore* TChunkTree::AsDynamicStore() const
{
    YT_VERIFY(IsDynamicTabletStoreType(GetType()));
    return As<TDynamicStore>();
}

TChunkList* TChunkTree::AsChunkList()
{
    YT_VERIFY(IsChunkList());
    return As<TChunkList>();
}

const TChunkList* TChunkTree::AsChunkList() const
{
    YT_VERIFY(IsChunkList());
    return As<TChunkList>();
}

bool TChunkTree::IsSealed() const
{
    auto type = GetType();
    if (IsPhysicalChunkType(type)) {
        return AsChunk()->IsSealed();
    } else if (type == EObjectType::ChunkList) {
        return AsChunkList()->IsSealed();
    } else {
        return true;
    }
}

bool TChunkTree::GetOverlayed() const
{
    auto type = GetType();
    if (IsPhysicalChunkType(type)) {
        return AsChunk()->GetOverlayed();
    } else {
        return false;
    }
}

bool TChunkTree::IsChunkList() const
{
    return GetType() == EObjectType::ChunkList;
}

bool TChunkTree::IsChunkView() const
{
    return GetType() == EObjectType::ChunkView;
}

void TChunkTree::CheckInvariants(TBootstrap* bootstrap) const
{
    TStagedObject::CheckInvariants(bootstrap);
}

void TChunkTree::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TStagedObject>();
}

PHOENIX_DEFINE_TYPE(TChunkTree);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkTree);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
