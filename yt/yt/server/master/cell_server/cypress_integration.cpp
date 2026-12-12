#include "cypress_integration.h"

#include "area.h"
#include "cell_base.h"
#include "tamed_cell_manager.h"

#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>

#include <yt/yt/server/master/cypress_server/node_detail.h>
#include <yt/yt/server/master/cypress_server/node_proxy_detail.h>
#include <yt/yt/server/master/cypress_server/virtual.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/lib/object_server/helpers.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/library/orchid/orchid_ypath_service.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NCellServer {

using namespace NApi;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NObjectClient;
using namespace NCypressServer;
using namespace NTransactionServer;
using namespace NObjectServer;
using namespace NCellMaster;
using namespace NCellarClient;
using namespace NConcurrency;
using namespace NOrchid;
using namespace NHydra;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

EObjectType BundleMapObjectTypeFromCellarType(ECellarType cellarType)
{
    switch (cellarType) {
        case ECellarType::Tablet:
            return EObjectType::TabletCellBundleMap;
        case ECellarType::Chaos:
            return EObjectType::ChaosCellBundleMap;
        default:
            YT_ABORT();
    }
}

EObjectType VirtualCellMapObjectTypeFromCellarType(ECellarType cellarType)
{
    switch (cellarType) {
        case ECellarType::Tablet:
            return EObjectType::VirtualTabletCellMap;
        case ECellarType::Chaos:
            return EObjectType::VirtualChaosCellMap;
        default:
            YT_ABORT();
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TVirtualAreaMap
    : public TVirtualSinglecellMapBase
{
public:
    using TVirtualSinglecellMapBase::TVirtualSinglecellMapBase;

private:
    std::vector<std::string> GetKeys(i64 limit) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto keys = ConvertToStrings(GetValues(cellManager->Areas(), limit), TObjectIdFormatter());
        return {keys.begin(), keys.end()};
    }

    virtual bool IsValid(TObject* object) const
    {
        return object->GetType() == EObjectType::Area;
    }

    i64 GetSize() const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        return std::ssize(cellManager->Areas());
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* area = cellManager->Areas().Find(TAreaId::FromString(key));
        if (!IsObjectAlive(area)) {
            return nullptr;
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        return objectManager->GetProxy(area);
    }
};

INodeTypeHandlerPtr CreateAreaMapTypeHandler(TBootstrap* bootstrap)
{
    YT_VERIFY(bootstrap);

    return CreateVirtualTypeHandler(
        bootstrap,
        EObjectType::AreaMap,
        BIND_NO_PROPAGATE([=] (INodePtr /*owningNode*/) -> IYPathServicePtr {
            return New<TVirtualAreaMap>(bootstrap);
        }),
        EVirtualNodeOptions::RedirectSelf);
}

////////////////////////////////////////////////////////////////////////////////

// COMPAT(danilalexeev)
class TCellNodeProxy
    : public TCypressMapNodeProxy
{
public:
    using TCypressMapNodeProxy::TCypressMapNodeProxy;

    IYPathService::TResolveResult ResolveAttributes(
        const TYPath& path,
        const IYPathServiceContextPtr& /*context*/) override
    {
        return TResolveResultThere{GetTargetProxy(), "/@" + path};
    }

    void DoWriteAttributesFragment(
        IAsyncYsonConsumer* consumer,
        const TAttributeFilter& attributeFilter,
        bool stable) override
    {
        GetTargetProxy()->WriteAttributesFragment(consumer, attributeFilter, stable);
    }

private:
    IObjectProxyPtr GetTargetProxy() const
    {
        auto key = GetParent()->AsMap()->GetChildKeyOrThrow(this);
        auto id = TCellId::FromString(key);

        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* cell = cellManager->GetCellOrThrow(id);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        return objectManager->GetProxy(cell, nullptr);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCellNodeTypeHandler
    : public TCypressMapNodeTypeHandler
{
public:
    using TCypressMapNodeTypeHandler::TCypressMapNodeTypeHandler;

    EObjectType GetObjectType() const override
    {
        return EObjectType::TabletCellNode;
    }

private:
    ICypressNodeProxyPtr DoGetProxy(
        TCypressMapNode* trunkNode,
        TTransaction* transaction) override
    {
        return New<TCellNodeProxy>(
            GetBootstrap(),
            &Metadata_,
            transaction,
            trunkNode);
    }
};

INodeTypeHandlerPtr CreateCellNodeTypeHandler(TBootstrap* bootstrap)
{
    return New<TCellNodeTypeHandler>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

class TVirtualCellBundleMap
    : public TVirtualSinglecellMapBase
{
public:
    TVirtualCellBundleMap(TBootstrap* bootstrap, ECellarType cellarType)
        : TVirtualSinglecellMapBase(bootstrap)
        , CellarType_(cellarType)
    { }

private:
    const ECellarType CellarType_;

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        return ToNames(GetItems(cellManager->CellBundles(CellarType_), limit));
    }

    i64 GetSize() const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        return std::ssize(cellManager->CellBundles(CellarType_));
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* cellBundle = cellManager->FindCellBundleByName(key, CellarType_, false /*activeLifeStageOnly*/);
        if (!IsObjectAlive(cellBundle)) {
            return nullptr;
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        return objectManager->GetProxy(cellBundle);
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeTypeHandlerPtr CreateCellBundleMapTypeHandler(
    TBootstrap* bootstrap,
    ECellarType cellarType)
{
    YT_VERIFY(bootstrap);

    return CreateVirtualTypeHandler(
        bootstrap,
        BundleMapObjectTypeFromCellarType(cellarType),
        BIND_NO_PROPAGATE([=] (INodePtr /*owningNode*/) -> IYPathServicePtr {
            return New<TVirtualCellBundleMap>(bootstrap, cellarType);
        }),
        EVirtualNodeOptions::RedirectSelf);
}

////////////////////////////////////////////////////////////////////////////////

class TVirtualCellMap
    : public TVirtualMapBase
{
public:
    TVirtualCellMap(TBootstrap* bootstrap, ECellarType cellarType)
        : Bootstrap_(bootstrap)
        , CellarType_(cellarType)
    { }

private:
    TBootstrap* const Bootstrap_;
    const ECellarType CellarType_;

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto cells = GetItems(cellManager->Cells(CellarType_), limit);
        std::vector<std::string> result;
        result.reserve(std::min(limit, std::ssize(cells)));
        for (const auto& cell : cells) {
            result.push_back(ToString(cell->GetId()));
        }
        return result;
    }

    i64 GetSize() const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        return std::ssize(cellManager->Cells(CellarType_));
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* cell = cellManager->FindCell(TTamedCellId::FromString(key));
        if (!IsObjectAlive(cell)) {
            return nullptr;
        }
        const auto& objectManager = Bootstrap_->GetObjectManager();
        return objectManager->GetProxy(cell);
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeTypeHandlerPtr CreateVirtualCellMapTypeHandler(
    TBootstrap* bootstrap,
    ECellarType cellarType)
{
    YT_VERIFY(bootstrap);

    return CreateVirtualTypeHandler(
        bootstrap,
        VirtualCellMapObjectTypeFromCellarType(cellarType),
        BIND_NO_PROPAGATE([=] (INodePtr /*owningNode*/) -> IYPathServicePtr {
            return New<TVirtualCellMap>(bootstrap, cellarType);
        }),
        EVirtualNodeOptions::RedirectSelf);
}

////////////////////////////////////////////////////////////////////////////////

class TCellOrchidNode
    : public TCypressNode
{
    using TCypressNode::TCypressNode;

    ENodeType GetNodeType() const override
    {
        return ENodeType::Entity;
    }

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TCellOrchidNode, 0x27aa427e);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TCellOrchidNode);
};

void TCellOrchidNode::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TCypressNode>();
}

PHOENIX_DEFINE_TYPE(TCellOrchidNode);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TCellOrchidNode);

////////////////////////////////////////////////////////////////////////////////

class TCellOrchidProxy
    : public TCypressNodeProxyBase<TNontemplateCypressNodeProxyBase, IEntityNode, TCellOrchidNode>
{
public:
    using TCypressNodeProxyBase::TCypressNodeProxyBase;

    TResolveResult Resolve(
        const TYPath& path,
        const IYPathServiceContextPtr& /*context*/) override
    {
        return TResolveResultHere{path};
    }

    ENodeType GetType() const override
    {
        return ENodeType::Entity;
    }

private:
    bool DoInvoke(const IYPathServiceContextPtr& context) override
    {
        auto* impl = GetThisImpl();

        static const std::string CellIdAttributeKey = "cell_id";
        auto attribute = impl->FindAttribute(CellIdAttributeKey);
        if (!attribute) {
            THROW_ERROR_EXCEPTION("Attribute \"cell_id\" is not specified for a cell Orchid node")
                .With("node_id", impl->GetId());
        }
        auto cellId = ConvertTo<TCellId>(*attribute);
        std::string orchidRoot;
        switch (TypeFromId(cellId)) {
            case EObjectType::TabletCell:
                orchidRoot = "//tablet_cells";
                break;
            case EObjectType::ChaosCell:
                orchidRoot = "//chaos_cells";
                break;
            default:
                THROW_ERROR_EXCEPTION("Unsupported cell type for a cell Orchid node")
                    .With("cell_id", cellId);
        }

        const auto& invoker = NRpc::TDispatcher::Get()->GetHeavyInvoker();
        invoker->Invoke(BIND([=, this, this_ = MakeStrong(this)] {
            try {
                auto address = GetLeaderAddressOrThrow(cellId);

                // TODO(max42): make customizable.
                constexpr TDuration timeout = TDuration::Seconds(60);

                auto orchidService = CreateOrchidYPathService(TOrchidOptions{
                    .Channel = Bootstrap_->GetNodeChannelFactory()->CreateChannel(address),
                    .RemoteRoot = Format("%v/%v", orchidRoot, cellId),
                    .Timeout = timeout,
                });
                orchidService->Invoke(context);
            } catch (const std::exception& ex) {
                context->Reply(ex);
            }
        }));

        return true;
    }

    std::string GetLeaderAddressOrThrow(TCellId cellId) const
    {
        try {
            if (!IsCellType(TypeFromId(cellId))) {
                THROW_ERROR_EXCEPTION("Specified \"cell_id\" does not correspond to any cell type");
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
                multicellManager->GetMasterChannelOrThrow(PrimaryMasterCellTagSentinel, NHydra::EPeerKind::Follower));

            auto batchReq = proxy.ExecuteBatch();
            auto req = TYPathProxy::Get(FromObjectId(cellId) + "/@peers");
            batchReq->AddRequest(req);

            auto batchRsp = WaitFor(batchReq->Invoke())
                .ValueOrThrow();
            auto rsp = batchRsp->GetResponse<TYPathProxy::TRspGet>(0)
                .ValueOrThrow();

            auto peers = ConvertToNode(TYsonString(rsp->value()))->AsList();
            for (const auto& item : peers->GetChildren()) {
                const auto& peer = item->AsMap();
                auto state = peer->GetChildValueOrDefault("state", NHydra::EPeerState::None);
                if (state == EPeerState::Leading) {
                    auto address = peer->GetChildValueOrThrow<std::string>("address");
                    return address;
                }
            }

            THROW_ERROR_EXCEPTION("Cell has no leader");
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error getting leader address")
                .With("cell_id", cellId)
                .With(ex);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCellOrchidTypeHandler
    : public TCypressNodeTypeHandlerBase<TCellOrchidNode>
{
public:
    using TCypressNodeTypeHandlerBase::TCypressNodeTypeHandlerBase;

    EObjectType GetObjectType() const override
    {
        return EObjectType::CellOrchidNode;
    }

    ENodeType GetNodeType() const override
    {
        return ENodeType::Entity;
    }

private:
    ICypressNodeProxyPtr DoGetProxy(
        TCellOrchidNode* trunkNode,
        TTransaction* transaction) override
    {
        return New<TCellOrchidProxy>(
            GetBootstrap(),
            &Metadata_,
            transaction,
            trunkNode);
    }
};

INodeTypeHandlerPtr CreateCellOrchidTypeHandler(TBootstrap* bootstrap)
{
    return New<TCellOrchidTypeHandler>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellServer
