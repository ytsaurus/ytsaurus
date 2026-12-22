#include <yt/yql/providers/dq/actors/yt/lock.h>
#include <yt/yql/providers/dq/actors/yt/yt_wrapper.h>

#include <yt/yql/providers/dq/actors/events/events.h>

#include <yt/yql/providers/dq/common/attrs/attrs.h>

#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/ytree/convert.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/gmock_in_unittest/gmock.h>

#include <library/cpp/testing/unittest/registar.h>

#include <library/cpp/svnversion/svnversion.h>

#include <library/cpp/yson/node/node_io.h>

using namespace NActors;
using namespace NYql;

namespace {

bool AllowScheduledEvents(
    TTestActorRuntimeBase& runtime,
    TAutoPtr<IEventHandle>& event,
    TDuration delay,
    TInstant& deadline)
{
    Y_UNUSED(event);
    deadline = runtime.GetTimeProvider()->Now() + delay;
    return false;
}

struct TLockTestRuntime {
    explicit TLockTestRuntime(const TString& attributes = "{}")
    {
        Runtime.SetScheduledEventFilter(AllowScheduledEvents);
        Runtime.Initialize();
        YtActor = Runtime.AllocateEdgeActor();
        ParentActor = Runtime.AllocateEdgeActor();
        LockActor = Runtime.Register(
            CreateYtLock(YtActor, "//lock", "gwm", attributes, /*temporary*/ false),
            /*nodeIndex*/ 0,
            /*poolId*/ 0,
            TMailboxType::Simple,
            /*revolvingCounter*/ 0,
            ParentActor);
        Runtime.EnableScheduleForActor(LockActor);
    }

    TEvCreateNode::TPtr GrabCreatePrefixRequest() {
        return Runtime.GrabEdgeEvent<TEvCreateNode>(YtActor, TDuration::Seconds(5));
    }

    void SwitchToFollowerMode() {
        Runtime.Send(new IEventHandle(LockActor, ParentActor, new TEvBecomeFollower()));
    }

    auto StartLock()
    {
        auto prefix = GrabCreatePrefixRequest();
        UNIT_ASSERT(prefix);
        Runtime.Send(new IEventHandle(LockActor, YtActor, new TEvCreateNodeResponse(
            prefix->Get()->RequestId,
            NYT::TErrorOr<NYT::NCypressClient::TNodeId>(NYT::NCypressClient::TNodeId::Create()))));
        auto start = Runtime.GrabEdgeEvent<TEvStartTransaction>(YtActor, TDuration::Seconds(5));
        UNIT_ASSERT(start);

        TransactionId = NYT::NTransactionClient::TTransactionId::Create();
        const auto lockNodeId = NYT::NCypressClient::TNodeId::Create();
        auto transaction = NYT::New<NYT::NApi::TMockTransaction>();
        EXPECT_CALL(*transaction, GetId())
            .WillRepeatedly(::testing::Return(TransactionId));
        EXPECT_CALL(*transaction, CreateNode("//lock/gwm.lock", ::testing::_, ::testing::_))
            .WillOnce(::testing::Return(NYT::MakeFuture(lockNodeId)));
        EXPECT_CALL(*transaction, LockNode("#" + ToString(lockNodeId), ::testing::_, ::testing::_))
            .WillOnce(::testing::Return(NYT::MakeFuture(NYT::NApi::TLockNodeResult{})));
        Runtime.Send(new IEventHandle(LockActor, YtActor, new TEvStartTransactionResponse(
            start->Get()->RequestId, NYT::TErrorOr<NYT::NApi::ITransactionPtr>(transaction))));
        return transaction;
    }

    void CheckAttributes(const TEvMultisetAttributesNode& request, ui32 epoch, int attributeCount)
    {
        UNIT_ASSERT_VALUES_EQUAL("//lock/gwm/@", std::get<0>(request));
        const auto& prerequisites = std::get<2>(request).PrerequisiteTransactionIds;
        UNIT_ASSERT_VALUES_EQUAL(1, prerequisites.size());
        UNIT_ASSERT_VALUES_EQUAL(ToString(TransactionId), ToString(prerequisites.front()));
        const auto& attributes = std::get<1>(request);
        UNIT_ASSERT_VALUES_EQUAL(attributeCount, attributes->GetChildCount());
        UNIT_ASSERT_VALUES_EQUAL(epoch,
            NYT::NYTree::ConvertTo<ui32>(attributes->GetChildOrThrow(NCommonAttrs::EPOCH_ATTR)));
        UNIT_ASSERT_VALUES_EQUAL(GetProgramHash(),
            NYT::NYTree::ConvertTo<TString>(attributes->GetChildOrThrow(NCommonAttrs::REVISION_ATTR)));
    }

    TTestActorRuntimeBase Runtime;
    TActorId YtActor;
    TActorId ParentActor;
    TActorId LockActor;
    NYT::NTransactionClient::TTransactionId TransactionId;
};

void ReplyToAttributeWrite(TLockTestRuntime& env, IEventHandle& request, const NYT::TErrorOr<void>& result)
{
    IEventBase* response = nullptr;
    if (request.GetTypeRewrite() == TEvSetNode::EventType) {
        response = new TEvSetNodeResponse(request.Get<TEvSetNode>()->RequestId, result);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(TEvMultisetAttributesNode::EventType, request.GetTypeRewrite());
        response = new TEvMultisetAttributesNodeResponse(request.Get<TEvMultisetAttributesNode>()->RequestId, result);
    }
    env.Runtime.Send(new IEventHandle(request.Sender, env.YtActor, response));
}

void CheckAttributePublicationFailure(bool firstReplyFails, bool secondReplyFails)
{
    UNIT_ASSERT(firstReplyFails || secondReplyFails);
    TLockTestRuntime env;
    auto transaction = env.StartLock();
    const auto failedTransactionId = env.TransactionId;
    bool aborted = false;
    EXPECT_CALL(*transaction, SubscribeAborted(::testing::_)).Times(0);
    EXPECT_CALL(*transaction, Abort(::testing::_))
        .WillOnce([&] (const auto&) {
            aborted = true;
            return NYT::OKFuture;
        });

    auto epoch = env.Runtime.GrabEdgeEvent<TEvGetNode>(env.YtActor, TDuration::Seconds(5));
    UNIT_ASSERT(epoch);
    env.Runtime.Send(new IEventHandle(epoch->Sender, env.YtActor, new TEvGetNodeResponse(
        epoch->Get()->RequestId, NYT::NYson::TYsonString(TStringBuf("41u")))));

    // Accept both publication protocols so the same test reproduces the old
    // crash: fail one outstanding SetNode, then deliver the remaining reply
    // before answering the leader-info read. A multiset has just one reply.
    size_t attributeIndex = 0;
    while (true) {
        TAutoPtr<IEventHandle> request;
        auto [set, multiset, info] = env.Runtime.GrabEdgeEvents<TEvSetNode, TEvMultisetAttributesNode, TEvGetNode>(
            request, TDuration::Seconds(5));
        UNIT_ASSERT(request);
        if (info) {
            UNIT_ASSERT_VALUES_EQUAL("//lock/gwm/@", std::get<0>(*info));
            env.Runtime.Send(new IEventHandle(request->Sender, env.YtActor, new TEvGetNodeResponse(
                info->RequestId, NYT::NYson::TYsonString(TStringBuf("{host=other}")))));
            break;
        }
        UNIT_ASSERT(set || multiset);
        const bool fails = multiset || (attributeIndex++ == 0 ? firstReplyFails : secondReplyFails);
        ReplyToAttributeWrite(env, *request,
            fails ? NYT::TErrorOr<void>(NYT::TError("Attribute write failed")) : NYT::TErrorOr<void>());
    }

    TAutoPtr<IEventHandle> handle;
    auto events = env.Runtime.GrabEdgeEvents<TEvBecomeLeader, TEvBecomeFollower>(
        handle, TDuration::Seconds(5));
    UNIT_ASSERT_C(!std::get<0>(events), "Failed attribute write must not announce leadership");
    UNIT_ASSERT_C(std::get<1>(events), "Failed attribute write must follow leader");

    auto retryTransaction = env.StartLock();
    UNIT_ASSERT_C(aborted, "A failed publication retained its lock transaction");
    UNIT_ASSERT_UNEQUAL(ToString(failedTransactionId), ToString(env.TransactionId));
    bool retryAborted = false;
    EXPECT_CALL(*retryTransaction, SubscribeAborted(::testing::_)).Times(1);
    EXPECT_CALL(*retryTransaction, Abort(::testing::_))
        .WillOnce([&] (const auto&) {
            retryAborted = true;
            return NYT::OKFuture;
        });

    epoch = env.Runtime.GrabEdgeEvent<TEvGetNode>(env.YtActor, TDuration::Seconds(5));
    UNIT_ASSERT(epoch);
    env.Runtime.Send(new IEventHandle(epoch->Sender, env.YtActor, new TEvGetNodeResponse(
        epoch->Get()->RequestId, NYT::NYson::TYsonString(TStringBuf("41u")))));

    TActorId retryRequestActor;
    while (true) {
        auto [set, multiset, leader] = env.Runtime.GrabEdgeEvents<TEvSetNode, TEvMultisetAttributesNode, TEvBecomeLeader>(
            handle, TDuration::Seconds(5));
        UNIT_ASSERT(handle);
        if (leader) {
            UNIT_ASSERT_VALUES_EQUAL(42, leader->LeaderEpoch);
            UNIT_ASSERT_VALUES_EQUAL(ToString(env.TransactionId), leader->LeaderTransaction);
            break;
        }
        UNIT_ASSERT(set || multiset);
        retryRequestActor = handle->Sender;
        ReplyToAttributeWrite(env, *handle, NYT::TErrorOr<void>());
    }

    env.Runtime.Send(new IEventHandle(retryRequestActor, env.YtActor, new TEvents::TEvPoison()));
    UNIT_ASSERT(env.GrabCreatePrefixRequest());
    UNIT_ASSERT(retryAborted);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TYtLockTest) {

    Y_UNIT_TEST(MissingInfoNodeRestartsLeadershipEpoch) {
        TLockTestRuntime env;
        auto transaction = env.StartLock();
        EXPECT_CALL(*transaction, SubscribeAborted(::testing::_)).Times(1);

        auto epoch = env.Runtime.GrabEdgeEvent<TEvGetNode>(env.YtActor, TDuration::Seconds(5));
        UNIT_ASSERT(epoch);
        UNIT_ASSERT_VALUES_EQUAL("//lock/gwm/@" + NCommonAttrs::EPOCH_ATTR, std::get<0>(*epoch->Get()));
        env.Runtime.Send(new IEventHandle(epoch->Sender, env.YtActor, new TEvGetNodeResponse(
            epoch->Get()->RequestId,
            NYT::TErrorOr<NYT::NYson::TYsonString>(
                NYT::TError(NYT::NYTree::EErrorCode::ResolveError, "Info node is missing")))));
        auto info = env.GrabCreatePrefixRequest();
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL("//lock/gwm", std::get<0>(*info->Get()));
        const auto& prerequisites = std::get<2>(*info->Get()).PrerequisiteTransactionIds;
        UNIT_ASSERT_VALUES_EQUAL(1, prerequisites.size());
        UNIT_ASSERT_VALUES_EQUAL(ToString(env.TransactionId), ToString(prerequisites.front()));
        env.Runtime.Send(new IEventHandle(info->Sender, env.YtActor, new TEvCreateNodeResponse(
            info->Get()->RequestId,
            NYT::TErrorOr<NYT::NCypressClient::TNodeId>(NYT::NCypressClient::TNodeId::Create()))));

        auto attributes = env.Runtime.GrabEdgeEvent<TEvMultisetAttributesNode>(env.YtActor, TDuration::Seconds(5));
        UNIT_ASSERT(attributes);
        env.CheckAttributes(*attributes->Get(), /*epoch*/ 1, /*attributeCount*/ 2);
        env.Runtime.Send(new IEventHandle(attributes->Sender, env.YtActor,
            new TEvMultisetAttributesNodeResponse(attributes->Get()->RequestId, NYT::TErrorOr<void>())));

        auto leader = env.Runtime.GrabEdgeEvent<TEvBecomeLeader>(env.ParentActor, TDuration::Seconds(5));
        UNIT_ASSERT(leader);
        UNIT_ASSERT_VALUES_EQUAL(1, leader->Get()->LeaderEpoch);
        UNIT_ASSERT_VALUES_EQUAL(ToString(env.TransactionId), leader->Get()->LeaderTransaction);
    }

    Y_UNIT_TEST(ExistingEpochAndCustomAttributesAreWrittenTogether) {
        auto lockAttributes = NYT::TNode::CreateMap();
        lockAttributes["host"] = "leader";
        lockAttributes["weight"] = 2;
        lockAttributes[NCommonAttrs::EPOCH_ATTR] = 999u;
        lockAttributes[NCommonAttrs::REVISION_ATTR] = "old";
        TLockTestRuntime env(NYT::NodeToYsonString(lockAttributes));
        auto transaction = env.StartLock();
        EXPECT_CALL(*transaction, SubscribeAborted(::testing::_)).Times(1);

        auto epoch = env.Runtime.GrabEdgeEvent<TEvGetNode>(env.YtActor, TDuration::Seconds(5));
        UNIT_ASSERT(epoch);
        env.Runtime.Send(new IEventHandle(epoch->Sender, env.YtActor, new TEvGetNodeResponse(
            epoch->Get()->RequestId, NYT::NYson::TYsonString(TStringBuf("41u")))));

        auto attributes = env.Runtime.GrabEdgeEvent<TEvMultisetAttributesNode>(env.YtActor, TDuration::Seconds(5));
        UNIT_ASSERT(attributes);
        env.CheckAttributes(*attributes->Get(), /*epoch*/ 42, /*attributeCount*/ 4);
        const auto& values = std::get<1>(*attributes->Get());
        UNIT_ASSERT_VALUES_EQUAL("leader", NYT::NYTree::ConvertTo<TString>(values->GetChildOrThrow("host")));
        UNIT_ASSERT_VALUES_EQUAL(2, NYT::NYTree::ConvertTo<int>(values->GetChildOrThrow("weight")));
        env.Runtime.Send(new IEventHandle(attributes->Sender, env.YtActor,
            new TEvMultisetAttributesNodeResponse(attributes->Get()->RequestId, NYT::TErrorOr<void>())));

        auto leader = env.Runtime.GrabEdgeEvent<TEvBecomeLeader>(env.ParentActor, TDuration::Seconds(5));
        UNIT_ASSERT(leader);
        UNIT_ASSERT_VALUES_EQUAL(42, leader->Get()->LeaderEpoch);
        UNIT_ASSERT_VALUES_EQUAL(ToString(env.TransactionId), leader->Get()->LeaderTransaction);
    }

    Y_UNIT_TEST(FailedAttributeWriteWithPendingSuccessfulReply) {
        CheckAttributePublicationFailure(/*firstReplyFails*/ true, /*secondReplyFails*/ false);
    }

    Y_UNIT_TEST(FailedAttributeWriteWithPendingFailedReply) {
        CheckAttributePublicationFailure(/*firstReplyFails*/ true, /*secondReplyFails*/ true);
    }

    Y_UNIT_TEST(LastAttributeWriteFails) {
        CheckAttributePublicationFailure(/*firstReplyFails*/ false, /*secondReplyFails*/ true);
    }

    Y_UNIT_TEST(FirstLockAttemptIsImmediate) {
        TLockTestRuntime env;
        const auto start = env.Runtime.GetTimeProvider()->Now();

        auto createRequest = env.GrabCreatePrefixRequest();

        UNIT_ASSERT(createRequest);
        UNIT_ASSERT_VALUES_EQUAL(env.Runtime.GetTimeProvider()->Now() - start, TDuration::Zero());
    }

    Y_UNIT_TEST(FailedLockAttemptsAreRetriedAfterFiveSeconds) {
        TLockTestRuntime env;
        auto createRequest = env.GrabCreatePrefixRequest();
        UNIT_ASSERT(createRequest);

        for (size_t attempt = 0; attempt < 2; ++attempt) {
            const auto start = env.Runtime.GetTimeProvider()->Now();
            env.Runtime.Send(new IEventHandle(
                env.LockActor,
                env.YtActor,
                new TEvCreateNodeResponse(
                    createRequest->Get()->RequestId,
                    NYT::TErrorOr<NYT::NCypressClient::TNodeId>(NYT::TError("Test prefix creation failure")))));

            createRequest = env.GrabCreatePrefixRequest();

            UNIT_ASSERT(createRequest);
            UNIT_ASSERT_VALUES_EQUAL(env.Runtime.GetTimeProvider()->Now() - start, TDuration::Seconds(5));
        }
    }

    Y_UNIT_TEST(FollowerPollsLeaderInfoEveryFiveSeconds) {
        TLockTestRuntime env;
        auto createRequest = env.GrabCreatePrefixRequest();
        UNIT_ASSERT(createRequest);

        auto start = env.Runtime.GetTimeProvider()->Now();
        env.SwitchToFollowerMode();

        for (int poll = 0; poll < 2; ++poll) {
            auto getNodeRequest = env.Runtime.GrabEdgeEvent<TEvGetNode>(
                env.YtActor,
                TDuration::Seconds(5));

            UNIT_ASSERT(getNodeRequest);
            UNIT_ASSERT_VALUES_EQUAL(env.Runtime.GetTimeProvider()->Now() - start, TDuration::Seconds(5));

            start = env.Runtime.GetTimeProvider()->Now();
            env.Runtime.Send(new IEventHandle(
                env.LockActor,
                env.YtActor,
                new TEvGetNodeResponse(
                    getNodeRequest->Get()->RequestId,
                    NYT::TErrorOr<NYT::NYson::TYsonString>(NYT::NYson::TYsonString(TStringBuf("{}"))))));
        }
    }

    Y_UNIT_TEST(DelayedCreateNodeResponseDoesNotStartTransactionInFollowerMode) {
        TLockTestRuntime env;

        auto createRequest = env.GrabCreatePrefixRequest();
        UNIT_ASSERT(createRequest);
        env.SwitchToFollowerMode();

        env.Runtime.Send(new IEventHandle(
            env.LockActor,
            env.YtActor,
            new TEvCreateNodeResponse(
                createRequest->Get()->RequestId,
                NYT::TErrorOr<NYT::NCypressClient::TNodeId>(NYT::NCypressClient::TNodeId::Create()))));

        TAutoPtr<IEventHandle> handle;
        auto events = env.Runtime.GrabEdgeEvents<TEvStartTransaction, TEvGetNode>(
            handle,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(!std::get<0>(events), "A stale CreateNode response started a transaction");
        UNIT_ASSERT_C(std::get<1>(events), "Follower mode did not start polling leader info");
    }

    Y_UNIT_TEST(DelayedStartTransactionResponseIsAbortedInFollowerMode) {
        TLockTestRuntime env;

        auto createRequest = env.GrabCreatePrefixRequest();
        UNIT_ASSERT(createRequest);
        env.Runtime.Send(new IEventHandle(
            env.LockActor,
            env.YtActor,
            new TEvCreateNodeResponse(
                createRequest->Get()->RequestId,
                NYT::TErrorOr<NYT::NCypressClient::TNodeId>(NYT::NCypressClient::TNodeId::Create()))));

        auto startRequest = env.Runtime.GrabEdgeEvent<TEvStartTransaction>(
            env.YtActor,
            TDuration::Seconds(5));
        UNIT_ASSERT(startRequest);
        env.SwitchToFollowerMode();

        auto transaction = NYT::New<NYT::NApi::TMockTransaction>();
        EXPECT_CALL(*transaction, GetId())
            .WillOnce(::testing::Return(NYT::NTransactionClient::TTransactionId::Create()));
        EXPECT_CALL(*transaction, Abort(::testing::_))
            .WillOnce(::testing::Return(NYT::OKFuture));

        env.Runtime.Send(new IEventHandle(
            env.LockActor,
            env.YtActor,
            new TEvStartTransactionResponse(
                startRequest->Get()->RequestId,
                NYT::TErrorOr<NYT::NApi::ITransactionPtr>(transaction))));

        auto getNodeRequest = env.Runtime.GrabEdgeEvent<TEvGetNode>(
            env.YtActor,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(getNodeRequest, "Follower mode did not continue polling leader info");
    }
}
