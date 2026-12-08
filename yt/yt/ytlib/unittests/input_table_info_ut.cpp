#include <yt/yt/ytlib/test_framework/test_connection.h>

#include <yt/yt/ytlib/table_client/helpers.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>
#include <yt/yt/ytlib/object_client/proto/object_ypath.pb.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/client/chunk_client/config.h>
#include <yt/yt/client/object_client/helpers.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/rpc/message.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_proxy_service.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NTableClient {
namespace {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NRpc;
using namespace NYTree;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

const NLogging::TLogger TestLogger("InputTableInfoTest");
const TCellTag CellTag(0xf001);

class TMetadataService
    : public TServiceBase
{
public:
    explicit TMetadataService(IInvokerPtr invoker)
        : TServiceBase(std::move(invoker), TObjectServiceProxy::GetDescriptor(), TestLogger)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Execute));
    }

    int GetPendingCount() const
    {
        auto guard = Guard(Lock_);
        return Pending_.size();
    }

    int GetRequestCount() const
    {
        return RequestCount_.load();
    }

    void ReplyLast(const TError& error = {})
    {
        TCtxExecutePtr context;
        {
            auto guard = Guard(Lock_);
            context = std::move(Pending_.back());
            Pending_.pop_back();
        }
        if (!error.IsOK()) {
            context->Reply(error);
            return;
        }

        const auto& header = GetInnerHeader(context);
        auto path = std::string(GetRequestTargetYPath(header));
        auto objectId = MakeRandomId(EObjectType::Table, CellTag);
        {
            auto guard = Guard(Lock_);
            ColumnNames_[Format("#%v/@", objectId)] = path.substr(path.rfind('/') + 1);
            Transactions_[path] = NCypressClient::GetTransactionId(header);
        }

        NObjectClient::NProto::TRspGetBasicAttributes response;
        ToProto(response.mutable_object_id(), objectId);
        response.set_external_cell_tag(ToProto(CellTag));
        // Check that subsequent metadata requests use the external transaction.
        ToProto(response.mutable_external_transaction_id(), ExternalTransactionId);
        Reply(context, response);
    }

    NTransactionClient::TTransactionId GetTransaction(const std::string& path) const
    {
        auto guard = Guard(Lock_);
        return Transactions_.at(path);
    }

    const NTransactionClient::TTransactionId ExternalTransactionId = TGuid::Create();

private:
    DECLARE_RPC_SERVICE_METHOD(NObjectClient::NProto, Execute)
    {
        ASSERT_EQ(request->part_counts_size(), 1);
        auto header = GetInnerHeader(context);
        if (header.method() == "GetBasicAttributes") {
            auto guard = Guard(Lock_);
            Pending_.push_back(context);
            ++RequestCount_;
            return;
        }

        ASSERT_EQ(header.method(), "Get");
        EXPECT_EQ(NCypressClient::GetTransactionId(header), ExternalTransactionId);
        std::string columnName;
        {
            auto guard = Guard(Lock_);
            columnName = ColumnNames_.at(std::string(GetRequestTargetYPath(header)));
        }
        NYTree::NProto::TRspGet innerResponse;
        innerResponse.set_value(BuildYsonStringFluently()
            .BeginMap()
                .Item("chunk_count").Value(0)
                .Item("dynamic").Value(false)
                .Item("schema").Value(New<TTableSchema>(std::vector{
                    TColumnSchema(columnName, EValueType::Int64),
                }))
            .EndMap().ToString());
        Reply(context, innerResponse);
    }

    mutable YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    std::vector<TCtxExecutePtr> Pending_;
    THashMap<std::string, std::string> ColumnNames_;
    THashMap<std::string, NTransactionClient::TTransactionId> Transactions_;
    std::atomic<int> RequestCount_ = 0;

    static NRpc::NProto::TRequestHeader GetInnerHeader(const TCtxExecutePtr& context)
    {
        NRpc::NProto::TRequestHeader header;
        YT_VERIFY(TryParseRequestHeader(TSharedRefArray(context->RequestAttachments(), TSharedRefArray::TCopyParts{}), &header));
        return header;
    }

    static void Reply(const TCtxExecutePtr& context, const google::protobuf::MessageLite& response)
    {
        auto message = CreateResponseMessage(response);
        auto* subresponse = context->Response().add_subresponses();
        subresponse->set_index(0);
        subresponse->set_part_count(message.Size());
        subresponse->set_revision(1);
        for (const auto& part : message) {
            context->Response().Attachments().push_back(part);
        }
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TInputTableInfoTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr Queue_ = New<TActionQueue>("InputTableInfo");
    const TActionQueuePtr ServiceQueue_ = New<TActionQueue>("MetadataService");
    const TIntrusivePtr<TMetadataService> Service_ = New<TMetadataService>(ServiceQueue_->GetInvoker());
    NNative::IClientPtr Client_;

    void SetUp() override
    {
        auto connection = New<testing::NiceMock<TTestConnection>>(
            CreateTestChannelFactoryWithDefaultServices(IServicePtr(Service_)),
            NNodeTrackerClient::TNetworkPreferenceList{"default"},
            New<NNodeTrackerClient::TNodeDirectory>(),
            /*nodeStatusDirectory*/ nullptr,
            Queue_->GetInvoker(),
            /*nodeMemoryTracker*/ nullptr);
        ON_CALL(*connection, GetPrimaryMasterCellTag()).WillByDefault(testing::Return(CellTag));
        Client_ = New<NNative::TClient>(connection, NNative::TClientOptions::FromUser("root"), nullptr);
    }

    void TearDown() override
    {
        while (Service_->GetPendingCount() > 0) {
            Service_->ReplyLast(TError("Test finished"));
        }
        Client_.Reset();
        ServiceQueue_->Shutdown(/*graceful*/ true);
        Queue_->Shutdown(/*graceful*/ true);
    }

    TFuture<std::vector<TInputTableInfo>> Collect(
        std::vector<NYPath::TRichYPath> paths,
        int concurrency,
        NTransactionClient::TTransactionId transactionId = {})
    {
        auto config = New<TFetchChunkSpecConfig>();
        config->MaxConcurrentTableFetches = concurrency;
        return BIND(
            &CollectInputTablesInfo,
            std::move(paths),
            Client_,
            NNodeTrackerClient::TNodeDirectoryPtr{},
            config,
            transactionId,
            std::vector<i32>{},
            TGetUserObjectBasicAttributesOptions{},
            TestLogger)
            .AsyncVia(Queue_->GetInvoker())
            .Run();
    }
};

TEST_F(TInputTableInfoTest, BoundedConcurrencyAndInputOrder)
{
    std::vector<NYPath::TRichYPath> paths;
    for (int index = 0; index < 7; ++index) {
        paths.emplace_back(Format("//tmp/t%v", index));
    }
    auto transactionId = TGuid::Create();
    auto pathTransactionId = TGuid::Create();
    paths[1].Attributes().Set("transaction_id", pathTransactionId);
    auto future = Collect(paths, 3, transactionId);

    for (int count : {3, 3, 1}) {
        WaitForPredicate([&] { return Service_->GetPendingCount() == count; });
        EXPECT_FALSE(future.IsSet());
        // Reply in reverse order to exercise result ordering independently
        // of the order in which requests complete.
        for (int index = 0; index < count; ++index) {
            Service_->ReplyLast();
        }
    }

    auto results = WaitFor(future.WithTimeout(TDuration::Seconds(10))).ValueOrThrow();
    ASSERT_EQ(results.size(), paths.size());
    for (int index = 0; index < std::ssize(results); ++index) {
        EXPECT_EQ(results[index].Schema->Columns()[0].Name(), Format("t%v", index));
        EXPECT_TRUE(results[index].Chunks.empty());
        EXPECT_EQ(Service_->GetTransaction(paths[index].GetPath()), index == 1 ? pathTransactionId : transactionId);
    }
    EXPECT_EQ(Service_->GetRequestCount(), 7);
}

TEST_F(TInputTableInfoTest, FailureStopsQueuedTables)
{
    auto future = Collect({"//tmp/a", "//tmp/b", "//tmp/c", "//tmp/d"}, 2);
    WaitForPredicate([&] { return Service_->GetPendingCount() == 2; });
    Service_->ReplyLast(TError("Injected metadata failure"));
    auto result = WaitFor(future.WithTimeout(TDuration::Seconds(10)));
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching([] (const TError& error) {
        return error.GetMessage() == "Injected metadata failure";
    }));
    EXPECT_EQ(Service_->GetRequestCount(), 2);
}

TEST_F(TInputTableInfoTest, EmptyInput)
{
    EXPECT_TRUE(WaitFor(Collect({}, 2).WithTimeout(TDuration::Seconds(10))).ValueOrThrow().empty());
    EXPECT_EQ(Service_->GetRequestCount(), 0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
