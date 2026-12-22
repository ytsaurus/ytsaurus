#include <yt/yt/server/query_tracker/config.h>
#include <yt/yt/server/query_tracker/helpers.h>
#include <yt/yt/server/query_tracker/query_tracker_proxy.h>
#include <yt/yt/server/query_tracker/yql_engine.h>

#include <yt/yt/ytlib/query_tracker_client/records/query.record.h>

#include <yt/yt/client/transaction_client/noop_timestamp_provider.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ypath_client.h>

namespace NYT::NQueryTracker {
namespace {

using namespace NApi;
using namespace NQueryTracker;
using namespace NQueryTrackerClient::NRecords;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYson;
using namespace NYPath;
using namespace NYTree;
using namespace NConcurrency;

using ::testing::AnyNumber;
using ::testing::StrictMock;
using ::testing::Return;
using ::testing::_;

using TStrictMockClient = StrictMock<TMockClient>;
DEFINE_REFCOUNTED_TYPE(TStrictMockClient)

using TStrictMockTransaction = StrictMock<TMockTransaction>;
DEFINE_REFCOUNTED_TYPE(TStrictMockTransaction)

const TYPath StateRoot = "//sys/query_tracker";
const TQueryTrackerDynamicConfigPtr Config = New<TQueryTrackerDynamicConfig>();
const std::string AdminsGroup = "qt_admins";

const TYsonString EmptyMap = TYsonString(TStringBuf("{}"));
const TYsonString EmptyList = TYsonString(TStringBuf("[]"));
const std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> EmptyEngineProviders;

////////////////////////////////////////////////////////////////////////////////

template <typename TResult, typename TRecordDescriptor, typename TRecord>
TFuture<TResult> MakeQueryResult(
    const std::vector<TRecord>& records = {},
    bool isPartialRecord = false)
{
    auto rowBuffer = New<TRowBuffer>();

    std::vector<TUnversionedRow> rows;
    rows.reserve(records.size());
    for (const auto& record : records) {
        rows.push_back(record.ToUnversionedRow(
            rowBuffer,
            TRecordDescriptor::Get()->GetPartialIdMapping()));
    };

    auto schema = TRecordDescriptor::Get()->GetSchema();
    if (isPartialRecord) {
        schema = schema->ToKeys();
    }

    auto rowset = CreateRowset(schema, MakeSharedRange(rows, std::move(rowBuffer)));

    return MakeFuture(TResult{
        .Rowset = rowset,
    });
}

TUnversionedLookupRowsResult MakeEmptyLookupActiveRowsResult(int rows)
{
    return {
        .Rowset = CreateRowset(TActiveQueryDescriptor::Get()->GetSchema(), MakeSharedRange(
            std::vector<TUnversionedRow>(rows, TUnversionedRow{}),
            New<TRowBuffer>())),
    };
}

TUnversionedLookupRowsResult MakeEmptyLookupQueryByUserAndMutationIdRowsResult()
{
    return {
        .Rowset = CreateRowset(TQueryByUserAndMutationIdDescriptor::Get()->GetSchema(), MakeSharedRange(
            std::vector<TUnversionedRow>{TUnversionedRow{}},
            New<TRowBuffer>())),
    };
}

template <typename TRecord>
TRecord CreateSimpleQuery(const TQueryId& queryId, ui64 startTime = 0, const std::vector<std::string>& acos = {}, const std::string& query = "")
{
    return {
        .Key = {.QueryId = queryId},
        .Engine = EQueryEngine::Mock,
        .Query = query,
        .Files = EmptyList,
        .Settings = EmptyMap,
        .User = "user",
        .AccessControlObjects = ConvertToYsonString(acos),
        .StartTime = TInstant::FromValue(startTime),
        .State = EQueryState::Draft,
        .Progress = Compress("{}"),
        .Annotations = EmptyMap,
        .Secrets = EmptyList,
        .IsIndexed = true,
    };
}

class TQueryTrackerProxyTest
    : public ::testing::Test
{
public:
    void SetUp() override
    {
        MockClient = New<TStrictMockClient>();
        MockTransaction = New<TStrictMockTransaction>();

        Proxy = CreateQueryTrackerProxy(
            MockClient,
            StateRoot,
            Config,
            EmptyEngineProviders,
            /*expectedTablesVersion*/ 0,
            /*adminsGroup*/ std::nullopt);

        EXPECT_CALL(*MockClient, StartTransaction(_, _))
            .WillOnce(Return(MakeFuture((ITransactionPtr)MockTransaction)));
    }

    void ExpectUserExists()
    {
        EXPECT_CALL(*MockClient, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
            .WillOnce(Return(MakeFuture(EmptyList)));
    }

    void ExpectAcosExist(const std::vector<std::string>& acos)
    {
        for (const auto& aco : acos) {
            EXPECT_CALL(*MockClient, NodeExists(TYPath(Format("//sys/access_control_object_namespaces/queries/%v", aco)), _))
                .WillOnce(Return(MakeFuture(true)));
        }
    }

public:
    TIntrusivePtr<TStrictMockClient> MockClient;
    TIntrusivePtr<TStrictMockTransaction> MockTransaction;
    TQueryTrackerProxyPtr Proxy;
};

////////////////////////////////////////////////////////////////////////////////

TEST(TYqlProgressTest, ReadTaskInfoFromActiveAndFinishedQueries)
{
    const TYsonString taskInfo(TStringBuf(R"({Write=[{Tasks=[{
        Category=ytflow;
        Cluster=pythia;
        TaskId="//home/music/pipelines/features";
        Url="/pythia/flows/graph?path=%2F%2Fhome%2Fmusic%2Fpipelines%2Ffeatures";
        Flow={Cluster=pythia;PipelinePath="//home/music/pipelines/features"};
    }]}]})"));
    auto client = New<TStrictMockClient>();
    auto queryId = TQueryId::Create();
    auto options = ConvertToNode(TYsonString(TStringBuf("{progress_parts=[yql_task_info];after_main_revision=42}")))->AsMap();
    std::vector<TQueryProgressPartial> rows = {{
        .Key = {.QueryId = queryId, .PartName = "yql_task_info", .SubPartName = {}},
        .Revision = 43,
        .PartValue = Compress(taskInfo.ToString()),
        .Ttl = 60'000,
    }};
    for (bool active : {true, false}) {
        auto table = active ? "/active_query_progresses" : "/finished_query_progresses";
        EXPECT_CALL(*client, SelectRows(::testing::HasSubstr(table), _))
            .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TQueryProgressDescriptor>(rows)));
        auto read = active ? GetYqlProgressFromParts<true> : GetYqlProgressFromParts<false>;
        auto progress = ConvertToNode(read(queryId, client, StateRoot, TTimestamp(1), options))->AsMap();
        EXPECT_EQ(progress->GetChildValueOrThrow<ui32>("main_revision"), 43u);
        EXPECT_TRUE(AreNodesEqual(progress->GetChildOrThrow("yql_task_info"), ConvertToNode(taskInfo)));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TQueryTrackerAccessControlTest, MissingUserWithAco)
{
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
        .WillOnce(Return(MakeFuture<TYsonString>(TError(NYTree::EErrorCode::ResolveError, "No such user"))));

    EXPECT_THROW_WITH_SUBSTRING(
        CheckAccessControl("user", ConvertToYsonString(std::vector<std::string>{"aco"}), client, EPermission::Use, AdminsGroup),
        "request access to an access control object (ACO)");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TQueryTrackerAdminsConfigTest, OptionalGroup)
{
    auto config = New<TQueryTrackerBootstrapConfig>();

    EXPECT_FALSE(config->AdminsGroup);
    EXPECT_TRUE(HasQueryTrackerAdminAccess(
        {NSecurityClient::SuperusersGroupName},
        config->AdminsGroup));

    EXPECT_FALSE(HasQueryTrackerAdminAccess({AdminsGroup}, config->AdminsGroup));

    config->AdminsGroup = AdminsGroup;
    EXPECT_TRUE(HasQueryTrackerAdminAccess(
        {NSecurityClient::SuperusersGroupName},
        config->AdminsGroup));

    EXPECT_TRUE(HasQueryTrackerAdminAccess({AdminsGroup}, config->AdminsGroup));
    EXPECT_FALSE(HasQueryTrackerAdminAccess({"users", "everyone"}, config->AdminsGroup));
}

TEST(TQueryTrackerAdminsConfigTest, UnconfiguredGroupDoesNotBypassAccessControl)
{
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
        .WillOnce(Return(MakeFuture(ConvertToYsonString(
            std::vector<std::string>{AdminsGroup}))));

    EXPECT_EQ(
        CheckAccessControl("user", EmptyList, client, EPermission::Use, std::nullopt),
        NSecurityClient::ESecurityAction::Deny);
}

////////////////////////////////////////////////////////////////////////////////

class TQueryTrackerAdminBypassesAccessControlTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<std::string>
{ };

TEST_P(TQueryTrackerAdminBypassesAccessControlTest, BypassesAccessControl)
{
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
        .WillOnce(Return(MakeFuture(ConvertToYsonString(
            std::vector<std::string>{GetParam()}))));

    EXPECT_EQ(
        CheckAccessControl(
            "user",
            ConvertToYsonString(std::vector<std::string>{"nobody"}),
            client,
            EPermission::Use,
            AdminsGroup),
        NSecurityClient::ESecurityAction::Allow);
}

INSTANTIATE_TEST_SUITE_P(
    PrivilegedGroups,
    TQueryTrackerAdminBypassesAccessControlTest,
    ::testing::Values(
        NSecurityClient::SuperusersGroupName,
        AdminsGroup));

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryTrackerProxyTest, StartDraftQuery)
{
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_user_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_meta"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    ExpectUserExists();
    ExpectAcosExist({"aco1", "aco2"});

    auto queryId = TQueryId::Create();
    Proxy->StartQuery(
        queryId,
        EQueryEngine::Mock,
        "query",
        TStartQueryOptions {
            .Draft = true,
            .AccessControlObjects = std::vector<std::string>{"aco1", "aco2"},
        },
        "user");
}

TEST_F(TQueryTrackerProxyTest, StartQueryWithoutAcoDoesNotRequireUser)
{
    EXPECT_CALL(*MockTransaction, WriteRows(_, _, _, _, _)).Times(AnyNumber());
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    auto queryId = TQueryId::Create();
    EXPECT_EQ(Proxy->StartQuery(queryId, EQueryEngine::Mock, "query", TStartQueryOptions{}, "missing_user"), queryId);
}

TEST_F(TQueryTrackerProxyTest, StartQueryWithAcoRequiresUser)
{
    EXPECT_CALL(*MockClient, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
        .WillOnce(Return(MakeFuture<TYsonString>(TError(NYTree::EErrorCode::ResolveError, "No such user"))));

    EXPECT_THROW_WITH_SUBSTRING(
        Proxy->StartQuery(
            TQueryId::Create(),
            EQueryEngine::Mock,
            "query",
            TStartQueryOptions{.AccessControlObjects = std::vector<std::string>{"aco"}},
            "user"),
        "request access to an access control object (ACO)");
}

TEST_F(TQueryTrackerProxyTest, StartQueryWithMutationId)
{
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/queries_by_user_and_mutation_id"), _, _, _))
        .WillOnce(Return(MakeFuture(MakeEmptyLookupQueryByUserAndMutationIdRowsResult())));
    EXPECT_CALL(*MockTransaction, WriteRows(_, _, _, _, _))
        .Times(AnyNumber());
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/queries_by_user_and_mutation_id"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    TStartQueryOptions options{.Draft = true};
    options.MutationId = TGuid::Create();

    auto queryId = TQueryId::Create();
    EXPECT_EQ(queryId, Proxy->StartQuery(queryId, EQueryEngine::Mock, "query", options, "user"));
}

TEST_F(TQueryTrackerProxyTest, RetryStartQueryWithMutationId)
{
    auto mutationId = TGuid::Create();
    auto startedQueryId = TQueryId::Create();
    std::vector<TQueryByUserAndMutationId> records{
        {.Key = {.User = "user", .MutationId = mutationId}, .QueryId = startedQueryId},
    };
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/queries_by_user_and_mutation_id"), _, _, _))
        .WillOnce(Return(MakeQueryResult<TUnversionedLookupRowsResult, TQueryByUserAndMutationIdDescriptor>(records)));

    TStartQueryOptions options{.Draft = true};
    options.MutationId = mutationId;
    options.Retry = true;

    EXPECT_EQ(startedQueryId, Proxy->StartQuery(TQueryId::Create(), EQueryEngine::Mock, "query", options, "user"));
}

TEST_F(TQueryTrackerProxyTest, DuplicateStartQueryWithMutationId)
{
    auto mutationId = TGuid::Create();
    std::vector<TQueryByUserAndMutationId> records{
        {.Key = {.User = "user", .MutationId = mutationId}, .QueryId = TQueryId::Create()},
    };
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/queries_by_user_and_mutation_id"), _, _, _))
        .WillOnce(Return(MakeQueryResult<TUnversionedLookupRowsResult, TQueryByUserAndMutationIdDescriptor>(records)));

    TStartQueryOptions options{.Draft = true};
    options.MutationId = mutationId;

    EXPECT_THROW_WITH_SUBSTRING(
        Proxy->StartQuery(TQueryId::Create(), EQueryEngine::Mock, "query", options, "user"),
        "Duplicate request is not marked as \"retry\"");
}

TEST_F(TQueryTrackerProxyTest, ConcurrentStartQueryWithMutationId)
{
    auto mutationId = TGuid::Create();
    auto startedQueryId = TQueryId::Create();
    std::vector<TQueryByUserAndMutationId> records{
        {.Key = {.User = "user", .MutationId = mutationId}, .QueryId = startedQueryId},
    };
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/queries_by_user_and_mutation_id"), _, _, _))
        .WillOnce(Return(MakeFuture(MakeEmptyLookupQueryByUserAndMutationIdRowsResult())))
        .WillOnce(Return(MakeQueryResult<TUnversionedLookupRowsResult, TQueryByUserAndMutationIdDescriptor>(records)));
    EXPECT_CALL(*MockTransaction, WriteRows(_, _, _, _, _))
        .Times(AnyNumber());
    EXPECT_CALL(*MockTransaction, Commit(_))
        .WillOnce(Return(MakeFuture<TTransactionCommitResult>(TError(NTabletClient::EErrorCode::TransactionLockConflict, "Row lock conflict"))));

    TStartQueryOptions options{.Draft = true};
    options.MutationId = mutationId;
    options.Retry = true;

    EXPECT_EQ(startedQueryId, Proxy->StartQuery(TQueryId::Create(), EQueryEngine::Mock, "query", options, "user"));
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryTrackerProxyTest, AlterAnnotationAndAcoInFinishedQuery)
{
    auto queryId = TQueryId::Create();
    std::vector<TFinishedQuery> records{
        CreateSimpleQuery<TFinishedQuery>(queryId, 0, {"aco1", "aco2"}),
    };

    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/active_queries"), _, _, _))
        .WillRepeatedly(Return(MakeFuture(MakeEmptyLookupActiveRowsResult(1))));
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _))
        .WillRepeatedly(Return(MakeQueryResult<TUnversionedLookupRowsResult, TFinishedQueryDescriptor>(records)));

    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_user_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, DeleteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, DeleteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _)).Times(2);
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _, _)).Times(2);
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_meta"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    ExpectUserExists();
    ExpectAcosExist({"aco2", "aco3"});

    Proxy->AlterQuery(
        queryId,
        TAlterQueryOptions {
            .Annotations = ConvertToNode(ConvertToYsonString(std::map<std::string, std::string>{{"qwe", "asd"}}))->AsMap(),
            .AccessControlObjects = std::vector<std::string>{"aco2", "aco3"},
        },
        "user");
}

TEST_F(TQueryTrackerProxyTest, AlterAnnotationInEmptyFinishedQuery)
{
    auto queryId = TQueryId::Create();
    std::vector<TFinishedQuery> records{
        CreateSimpleQuery<TFinishedQuery>(queryId, 0, {"aco"}),
    };

    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/active_queries"), _, _, _))
        .WillRepeatedly(Return(MakeFuture(MakeEmptyLookupActiveRowsResult(1))));
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _))
        .WillRepeatedly(Return(MakeQueryResult<TUnversionedLookupRowsResult, TFinishedQueryDescriptor>(records)));

    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_user_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_meta"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    Proxy->AlterQuery(
        queryId,
        TAlterQueryOptions {
            .Annotations = ConvertToNode(ConvertToYsonString(std::map<std::string, std::string>{{"qwe", "asd"}}))->AsMap(),
        },
        "user");
}

TEST_F(TQueryTrackerProxyTest, AlterAnnotationInFinishedQueryWithSameText)
{
    auto queryId = TQueryId::Create();
    std::vector<TFinishedQuery> records{
        CreateSimpleQuery<TFinishedQuery>(queryId, 0, {"aco"}, "qwe asd"),
    };

    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/active_queries"), _, _, _))
        .WillRepeatedly(Return(MakeFuture(MakeEmptyLookupActiveRowsResult(1))));
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _))
        .WillRepeatedly(Return(MakeQueryResult<TUnversionedLookupRowsResult, TFinishedQueryDescriptor>(records)));

    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_user_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, DeleteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_meta"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    Proxy->AlterQuery(
        queryId,
        TAlterQueryOptions {
            .Annotations = ConvertToNode(ConvertToYsonString(std::map<std::string, std::string>{{"qwe", "asd"}}))->AsMap(),
        },
        "user");
}

TEST_F(TQueryTrackerProxyTest, AlterAcoInFinishedQuery)
{
    auto queryId = TQueryId::Create();
    std::vector<TFinishedQuery> records{
        CreateSimpleQuery<TFinishedQuery>(queryId, 0, {"aco1", "aco2"}, "qwe asd"),
    };

    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/active_queries"), _, _, _))
        .WillRepeatedly(Return(MakeFuture(MakeEmptyLookupActiveRowsResult(1))));
    EXPECT_CALL(*MockClient, LookupRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _))
        .WillRepeatedly(Return(MakeQueryResult<TUnversionedLookupRowsResult, TFinishedQueryDescriptor>(records)));

    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, DeleteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _));
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/finished_queries_by_aco_and_start_time"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, DeleteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _)).Times(2);
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_inverted_index"), _, _, _, _)).Times(2);
    EXPECT_CALL(*MockTransaction, WriteRows(TYPath("//sys/query_tracker/search_meta"), _, _, _, _));
    EXPECT_CALL(*MockTransaction, Commit(_)).WillOnce(Return(MakeFuture(TTransactionCommitResult{})));

    ExpectUserExists();
    ExpectAcosExist({"aco2", "aco3"});

    Proxy->AlterQuery(
        queryId,
        TAlterQueryOptions {
            .AccessControlObjects = std::vector<std::string>{"aco2", "aco3"},
        },
        "user");
}

////////////////////////////////////////////////////////////////////////////////

class TListQueryTrackerProxyTest
    : public ::testing::Test
{
public:
    void SetUp() override
    {
        MockClient = New<TStrictMockClient>();
        MockClient->SetTimestampProvider(CreateNoopTimestampProvider());
        Proxy = CreateQueryTrackerProxy(
            MockClient,
            StateRoot,
            Config,
            EmptyEngineProviders,
            /*expectedTablesVersion*/ 0,
            /*adminsGroup*/ std::nullopt);
        ActionQueue = New<TActionQueue>("ListQueriesThread");
        Invoker = ActionQueue->GetInvoker();
    }

    void ExpectListQueriesGetAcoCalls(
        bool everyoneAcoExists,
        const std::string& adminGroup = {})
    {
        if (adminGroup.empty()) {
            auto existAcos = TYsonString(TStringBuf("[]"));
            if (everyoneAcoExists) {
                existAcos = BuildYsonStringFluently()
                    .BeginList()
                        .Item()
                        .BeginAttributes()
                            .Item("principal_acl")
                                .BeginList()
                                    .Item().BeginMap()
                                        .Item("action").Value("allow")
                                        .Item("subjects").BeginList().Item().Value("everyone").EndList()
                                        .Item("permissions").BeginList().Item().Value("use").EndList()
                                    .EndMap()
                                .EndList()
                        .EndAttributes()
                        .Value("aco")
                    .EndList();
            }

            EXPECT_CALL(*MockClient, ListNode(TYPath("//sys/access_control_object_namespaces/queries"), _))
                .WillOnce(Return(MakeFuture(existAcos)));
        }

        std::vector<std::string> memberOfClosure({"users", "everyone"});
        if (!adminGroup.empty()) {
            memberOfClosure.push_back(adminGroup);
        }
        EXPECT_CALL(*MockClient, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
            .WillOnce(Return(MakeFuture(ConvertToYsonString(memberOfClosure))));
    }

public:
    TIntrusivePtr<TStrictMockClient> MockClient;
    TQueryTrackerProxyPtr Proxy;
    TActionQueuePtr ActionQueue;
    IInvokerPtr Invoker;
};

TEST_F(TListQueryTrackerProxyTest, ListQueries)
{
    ExpectListQueriesGetAcoCalls(/*everyoneAcoExists*/ true);

    TQueryId queryId[6];
    i64 startTime[6];
    for (int i = 0; i < 6; i++) {
        queryId[i] = TQueryId::Create();
        startTime[i] = i;
    }
    std::vector<TFinishedQueryByUserAndStartTimePartial> finishedQueryByUserAndStartTimeRecords = {
        { .Key = { .MinusStartTime = -startTime[4], .QueryId = queryId[4] } },
        { .Key = { .MinusStartTime = -startTime[1], .QueryId = queryId[1] } },
    };
    std::vector<TFinishedQueryByAcoAndStartTimePartial> finishedQueryByAcoAndStartTimeRecords = {
        { .Key = { .MinusStartTime = -startTime[5], .QueryId = queryId[5] } },
        { .Key = { .MinusStartTime = -startTime[2], .QueryId = queryId[2] } },
    };
    std::vector<TFinishedQuery> finishedQueryRecords{
        CreateSimpleQuery<TFinishedQuery>(queryId[2], startTime[2]),
        CreateSimpleQuery<TFinishedQuery>(queryId[4], startTime[4]),
        CreateSimpleQuery<TFinishedQuery>(queryId[5], startTime[5]),
    };
    std::vector<TActiveQuery> activeQueryRecords{
        CreateSimpleQuery<TActiveQuery>(queryId[0], startTime[0]),
        CreateSimpleQuery<TActiveQuery>(queryId[3], startTime[3]),
    };

    EXPECT_CALL(*MockClient, SelectRows("([minus_start_time]), ([query_id]) FROM [//sys/query_tracker/finished_queries_by_user_and_start_time] WHERE ([is_tutorial] = {TutorialFilter}) AND (user = {User}) ORDER BY (minus_start_time) ASC LIMIT 4", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryByUserAndStartTimeDescriptor>(finishedQueryByUserAndStartTimeRecords, /*isPartialRecord*/ true)));
    EXPECT_CALL(*MockClient, SelectRows("([minus_start_time]), ([query_id]) FROM [//sys/query_tracker/finished_queries_by_aco_and_start_time] WHERE ([is_tutorial] = {TutorialFilter}) AND (access_control_object IN {acosForUser}) GROUP BY (minus_start_time), (query_id) ORDER BY (minus_start_time) ASC LIMIT 4", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryByAcoAndStartTimeDescriptor>(finishedQueryByAcoAndStartTimeRecords, /*isPartialRecord*/ true)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/finished_queries] WHERE [query_id] in {QueryIds}", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryDescriptor>(finishedQueryRecords)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE [query_id] in {QueryIds}", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>({})));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE ([is_tutorial] = {TutorialFilter}) AND (([is_indexed] = TRUE) AND (user = {User} OR list_contains(access_control_objects, \"aco\")))", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>(activeQueryRecords)));

    auto result = WaitFor(BIND([&] {
        return Proxy->ListQueries(
            TListQueriesOptions{ .Limit = 3 },
            "user");
    }).AsyncVia(Invoker).Run())
        .ValueOrThrow();

    ASSERT_EQ(result.Queries.size(), 3ul);
    ASSERT_EQ(result.Queries[0].Id, queryId[5]);
    ASSERT_EQ(result.Queries[1].Id, queryId[4]);
    ASSERT_EQ(result.Queries[2].Id, queryId[3]);
    ASSERT_TRUE(result.Incomplete);
}

TEST_F(TListQueryTrackerProxyTest, ListQueriesWithoutUser)
{
    EXPECT_CALL(*MockClient, GetNode(TYPath("//sys/users/user/@member_of_closure"), _))
        .WillOnce(Return(MakeFuture<TYsonString>(TError(NYTree::EErrorCode::ResolveError, "No such user"))));

    TQueryId queryId[4];
    i64 startTime[4];
    for (int i = 0; i < 4; i++) {
        queryId[i] = TQueryId::Create();
        startTime[i] = i;
    }
    std::vector<TFinishedQueryByUserAndStartTimePartial> finishedQueryByUserAndStartTimeRecords = {
        { .Key = { .MinusStartTime = -startTime[3], .QueryId = queryId[3] } },
        { .Key = { .MinusStartTime = -startTime[1], .QueryId = queryId[1] } },
    };
    std::vector<TFinishedQuery> finishedQueryRecords{
        CreateSimpleQuery<TFinishedQuery>(queryId[1], startTime[1]),
        CreateSimpleQuery<TFinishedQuery>(queryId[3], startTime[3]),
    };
    std::vector<TActiveQuery> activeQueryRecords{
        CreateSimpleQuery<TActiveQuery>(queryId[0], startTime[0]),
        CreateSimpleQuery<TActiveQuery>(queryId[2], startTime[2]),
    };

    EXPECT_CALL(*MockClient, SelectRows("([minus_start_time]), ([query_id]) FROM [//sys/query_tracker/finished_queries_by_user_and_start_time] WHERE ([is_tutorial] = {TutorialFilter}) AND (user = {User}) ORDER BY (minus_start_time) ASC LIMIT 4", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryByUserAndStartTimeDescriptor>(finishedQueryByUserAndStartTimeRecords, /*isPartialRecord*/ true)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/finished_queries] WHERE [query_id] in {QueryIds}", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryDescriptor>(finishedQueryRecords)));
    EXPECT_CALL(*MockClient, SelectRows(std::string(Format("* FROM [//sys/query_tracker/active_queries] WHERE [query_id] in {QueryIds}")), _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>({})));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE ([is_tutorial] = {TutorialFilter}) AND (([is_indexed] = TRUE) AND (user = {User}))", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>(activeQueryRecords)));

    auto result = WaitFor(BIND([&] {
        return Proxy->ListQueries(
            TListQueriesOptions{ .Limit = 3 },
            "user");
    }).AsyncVia(Invoker).Run())
        .ValueOrThrow();

    ASSERT_EQ(result.Queries.size(), 3ul);
    ASSERT_EQ(result.Queries[0].Id, queryId[3]);
    ASSERT_EQ(result.Queries[1].Id, queryId[2]);
    ASSERT_EQ(result.Queries[2].Id, queryId[1]);
    ASSERT_TRUE(result.Incomplete);
}

TEST_F(TListQueryTrackerProxyTest, ListQueriesOnOnlyActive)
{
    ExpectListQueriesGetAcoCalls(/*everyoneAcoExists*/ false);

    std::vector<TFinishedQueryByUserAndStartTimePartial> finishedQueryByUserAndStartTimeRecords{};
    TQueryId queryId = TQueryId::Create();
    std::vector<TActiveQuery> activeQueryRecords{
        CreateSimpleQuery<TActiveQuery>(queryId),
    };

    EXPECT_CALL(*MockClient, SelectRows("([minus_start_time]), ([query_id]) FROM [//sys/query_tracker/finished_queries_by_user_and_start_time] WHERE ([is_tutorial] = {TutorialFilter}) AND (user = {User}) ORDER BY (minus_start_time) ASC LIMIT 101", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryByUserAndStartTimeDescriptor>(finishedQueryByUserAndStartTimeRecords, /*isPartialRecord*/ true)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE ([is_tutorial] = {TutorialFilter}) AND (([is_indexed] = TRUE) AND (user = {User}))", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>(activeQueryRecords)));

    auto result = WaitFor(BIND([&] {
        return Proxy->ListQueries(TListQueriesOptions{}, "user");
    }).AsyncVia(Invoker).Run())
        .ValueOrThrow();
    ASSERT_EQ(result.Queries.size(), 1ul);
    ASSERT_EQ(result.Queries[0].Id, queryId);
    ASSERT_FALSE(result.Incomplete);
}

class TListQueriesForAdminTest
    : public TListQueryTrackerProxyTest
    , public ::testing::WithParamInterface<std::string>
{ };

TEST_P(TListQueriesForAdminTest, ListQueries)
{
    Proxy = CreateQueryTrackerProxy(
        MockClient,
        StateRoot,
        Config,
        EmptyEngineProviders,
        /*expectedTablesVersion*/ 0,
        AdminsGroup);
    ExpectListQueriesGetAcoCalls(
        /*everyoneAcoExists*/ false,
        GetParam());

    auto startTime = 1;
    auto queryId = TQueryId::Create();
    std::vector<TFinishedQueryByStartTimePartial> finishedQueryByStartTimeRecords = {
        { .Key = { .MinusStartTime = -startTime, .QueryId = queryId } },
    };
    std::vector<TFinishedQuery> finishedQueryRecords{
        CreateSimpleQuery<TFinishedQuery>(queryId, startTime),
    };
    std::vector<TActiveQuery> activeQueryRecords;

    EXPECT_CALL(*MockClient, SelectRows("([minus_start_time]), ([query_id]) FROM [//sys/query_tracker/finished_queries_by_start_time] WHERE [is_tutorial] = {TutorialFilter} ORDER BY (minus_start_time) ASC LIMIT 101", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryByStartTimeDescriptor>(finishedQueryByStartTimeRecords, /*isPartialRecord*/ true)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/finished_queries] WHERE [query_id] in {QueryIds}", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TFinishedQueryDescriptor>(finishedQueryRecords)));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE [query_id] in {QueryIds}", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>({})));
    EXPECT_CALL(*MockClient, SelectRows("* FROM [//sys/query_tracker/active_queries] WHERE ([is_tutorial] = {TutorialFilter}) AND ([is_indexed] = TRUE)", _))
        .WillOnce(Return(MakeQueryResult<TSelectRowsResult, TActiveQueryDescriptor, TActiveQuery>(activeQueryRecords)));

    auto result = WaitFor(BIND([&] {
        return Proxy->ListQueries(
            TListQueriesOptions{},
            "user");
    }).AsyncVia(Invoker).Run())
        .ValueOrThrow();

    ASSERT_EQ(result.Queries.size(), 1ul);
    ASSERT_FALSE(result.Incomplete);
}

INSTANTIATE_TEST_SUITE_P(
    PrivilegedGroups,
    TListQueriesForAdminTest,
    ::testing::Values(
        NSecurityClient::SuperusersGroupName,
        AdminsGroup));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NQueryTracker
