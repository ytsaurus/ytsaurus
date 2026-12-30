#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/server/lib/discovery_server/group.h>
#include <yt/yt/server/lib/discovery_server/group_tree.h>

#include <yt/yt/core/ytree/attribute_filter.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/helpers.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NDiscoveryServer {
namespace {

using namespace NDiscoveryClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TDiscoveryGroupTreeTest
    : public ::testing::Test
{
protected:
    const TGroupId GroupId_ = "/group";
    const TMemberId MemberId_ = "member";
    const std::vector<std::string> AttributeKeys_ = {
        "priority",
        "revision",
        "last_heartbeat_time",
        "last_attributes_update_time",
        "user_attribute",
    };

    TGroupTreePtr GroupTree_;
    TMemberPtr Member_;

    void SetUp() override
    {
        GroupTree_ = New<TGroupTree>(NLogging::TLogger("DiscoveryGroupTreeTest"));
        TGroupManagerInfo groupManagerInfo{New<TDiscoveryServerConfig>()};
        auto groups = GroupTree_->GetOrCreateGroups({GroupId_}, groupManagerInfo, /*respectLimits*/ true);

        TMemberInfo memberInfo;
        memberInfo.Id = MemberId_;
        memberInfo.Priority = 42;
        memberInfo.Revision = 7;
        memberInfo.Attributes = CreateEphemeralAttributes();
        memberInfo.Attributes->Set("user_attribute", "value");
        Member_ = groups.at(GroupId_)->AddOrUpdateMember(
            memberInfo,
            groupManagerInfo,
            TDuration::Hours(1),
            /*respectLimits*/ true);
    }

    void CheckAttributes(const IAttributeDictionary& attributes)
    {
        EXPECT_EQ(AttributeKeys_.size(), attributes.ListKeys().size());
        EXPECT_EQ(42, attributes.Get<i64>("priority"));
        EXPECT_EQ(7, attributes.Get<i64>("revision"));
        EXPECT_EQ(Member_->GetLastHeartbeatTime(), attributes.Get<TInstant>("last_heartbeat_time"));
        EXPECT_EQ(Member_->GetLastAttributesUpdateTime(), attributes.Get<TInstant>("last_attributes_update_time"));
        EXPECT_EQ("value", attributes.Get<std::string>("user_attribute"));
    }
};

////////////////////////////////////////////////////////////////////////////////

// Debug builds detect recursive member lock acquisitions deterministically,
// without requiring a concurrent heartbeat to arrive between the two acquisitions.
TEST_F(TDiscoveryGroupTreeTest, ListMemberAttributes)
{
    for (const auto& filter : {TAttributeFilter(), TAttributeFilter(AttributeKeys_)}) {
        auto members = ConvertToNode(GroupTree_->List(GroupId_ + "/@members", filter))->AsList();
        ASSERT_EQ(1, members->GetChildCount());
        auto member = members->GetChildOrThrow(0);
        EXPECT_EQ(MemberId_, member->AsString()->GetValue());
        CheckAttributes(member->Attributes());
    }
}

TEST_F(TDiscoveryGroupTreeTest, GetMemberWithAttributes)
{
    auto member = ConvertToNode(GroupTree_->Get(GroupId_ + "/@members/" + MemberId_, AttributeKeys_));
    CheckAttributes(member->Attributes());
}

TEST_F(TDiscoveryGroupTreeTest, GetMemberAttributes)
{
    auto attributes = ConvertToAttributes(GroupTree_->Get(GroupId_ + "/@members/" + MemberId_ + "/@", {}));
    CheckAttributes(*attributes);
}

TEST_F(TDiscoveryGroupTreeTest, GetIndividualMemberAttributes)
{
    auto attributes = CreateEphemeralAttributes();
    for (const auto& key : AttributeKeys_) {
        attributes->SetYson(key, GroupTree_->Get(GroupId_ + "/@members/" + MemberId_ + "/@" + key, {}));
    }
    CheckAttributes(*attributes);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NDiscoveryServer
