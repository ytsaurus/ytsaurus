#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/server/master/cell_master/bootstrap.h>

#include <yt/yt/server/master/cypress_server/scion_node.h>
#include <yt/yt/server/master/cypress_server/scion_proxy_detail.h>

#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

namespace NYT::NCypressServer {
namespace {

using namespace NObjectClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TTestScionProxy
    : public TScionProxy
{
public:
    using TScionProxy::TScionProxy;
    using TSupportsRemove::RemoveThunk;

    NYPath::TYPath GetPath() const override
    {
        THROW_ERROR_EXCEPTION("Unexpected Cypress path lookup during direct scion removal");
    }
};

TEST(TScionProxyTest, RejectsDirectRemoval)
{
    auto nodeId = MakeSequoiaId(EObjectType::Scion, TCellTag(10), NTransactionClient::TTimestamp(1), /*entropy*/ 0);
    auto rootstockId = MakeId(EObjectType::Rootstock, TCellTag(11), /*counter*/ 2, /*entropy*/ 0);
    TScionNode scion{TVersionedNodeId(nodeId)};
    scion.SetRootstockId(rootstockId);
    scion.SetReachable(true);
    auto refCount = scion.RefObject();

    auto bootstrap = New<NCellMaster::TBootstrap>();
    NObjectServer::TObjectTypeMetadata metadata;
    auto proxy = New<TTestScionProxy>(bootstrap.Get(), &metadata, /*transaction*/ nullptr, &scion);
    auto context = CreateYPathContext(TYPathProxy::Remove("")->Serialize());
    EXPECT_THROW_WITH_SUBSTRING(
        proxy->RemoveThunk(context, /*options*/ {}),
        "Scion can only be removed through the Cypress proxy");

    EXPECT_EQ(scion.GetObjectRefCounter(), refCount);
    EXPECT_TRUE(scion.GetReachable());
    EXPECT_EQ(scion.GetRootstockId(), rootstockId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NCypressServer
