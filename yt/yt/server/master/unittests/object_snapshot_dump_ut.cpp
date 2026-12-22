#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/server/master/cypress_server/node_detail.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NObjectServer {
namespace {

using namespace NObjectClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TObjectSnapshotDumpTest, VersionedReferences)
{
    auto nodeId = MakeId(EObjectType::Int64Node, TCellTag(10), /*counter*/ 1, /*entropy*/ 1);
    auto transactionId = MakeId(EObjectType::Transaction, TCellTag(10), /*counter*/ 2, /*entropy*/ 2);
    NCypressServer::TScalarNode<i64> trunk{TVersionedObjectId(nodeId)};
    NCypressServer::TScalarNode<i64> branch{TVersionedObjectId(nodeId, transactionId)};
    TObject transaction(transactionId);

    auto dump = [] (const TObject* object) {
        return ConvertTo<std::string>(ConvertToYsonString(object));
    };

    EXPECT_EQ(dump(&trunk), ToString(TVersionedObjectId(nodeId)));
    EXPECT_EQ(dump(&branch), ToString(TVersionedObjectId(nodeId, transactionId)));
    EXPECT_EQ(dump(&transaction), ToString(transactionId));
    EXPECT_EQ(NDetail::FormatObjectId(nullptr), "<null>");
    EXPECT_EQ(ConvertToNode(ConvertToYsonString(static_cast<const TObject*>(nullptr)))->GetType(), ENodeType::Entity);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NObjectServer
