#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/plugin/plugin_node_descriptor.h>
#include <yt/yt/library/plugin/plugin_service_proxy.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/grpc/channel.h>
#include <yt/yt/core/rpc/grpc/config.h>
#include <yt/yt/core/rpc/grpc/server.h>

#include <yt/yt/core/rpc/authentication_identity.h>
#include <yt/yt/core/rpc/config.h>
#include <yt/yt/core/rpc/retrying_channel.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt_proto/yt/core/ytree/proto/ypath.pb.h>

#include <library/cpp/testing/common/network.h>

namespace NYT::NPlugin {
namespace {

using NYT::FromProto;
using NYT::ToProto;

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TTestService
    : public NRpc::TServiceBase
{
public:
    // Accessed only on the service's single worker invoker.
    bool FailFirstSet = false;
    std::vector<NProto::TReqSet> SetRequests;
    std::string LastRequest;
    NRpc::NProto::TRequestHeader LastHeader;
    TGuid LastPluginId;
    std::string LastPath;

    explicit TTestService(IInvokerPtr invoker)
        : TServiceBase(std::move(invoker), TPluginServiceProxy::GetDescriptor(), NLogging::TLogger("PluginProtocolTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Get));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(List));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Exists));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Set));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Create));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Remove));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Copy));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Move));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Execute));
    }

private:
    template <class TRequest>
    void RecordEnvelope(const TRequest& request, const NRpc::IServiceContextPtr& context)
    {
        LastRequest = request.SerializeAsString();
        LastHeader = context->RequestHeader();
    }

    template <class TRequest>
    void RecordRequest(const TRequest& request, const NRpc::IServiceContextPtr& context)
    {
        RecordEnvelope(request, context);
        LastPluginId = FromProto<TGuid>(request.plugin_id());
        LastPath = request.path();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Get)
    {
        RecordRequest(*request, context);
        response->set_value("{value=42;}");
        response->Attachments() = request->Attachments();
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, List)
    {
        RecordRequest(*request, context);
        response->set_value("[value;]");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Exists)
    {
        RecordRequest(*request, context);
        response->set_value(request->path() == "/present");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Set)
    {
        RecordRequest(*request, context);
        SetRequests.push_back(*request);
        if (FailFirstSet && SetRequests.size() == 1) {
            context->Reply(TError(NRpc::EErrorCode::Unavailable, "Retry this request"));
            return;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Create)
    {
        RecordEnvelope(*request, context);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Remove)
    {
        RecordEnvelope(*request, context);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Copy)
    {
        RecordEnvelope(*request, context);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Move)
    {
        RecordEnvelope(*request, context);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Execute)
    {
        RecordRequest(*request, context);
        response->set_payload(request->payload());
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPluginProtocolTest
    : public ::testing::TestWithParam<bool>
{
public:
    void SetUp() override
    {
        WorkerPool_ = CreateThreadPool(/*threadCount*/ 1, "PluginTest");
        Port_ = ::NTesting::GetFreePort();
        auto address = Format("localhost:%v", static_cast<ui16>(Port_));
        if (GetParam()) {
            auto serverConfig = New<NRpc::NGrpc::TServerConfig>();
            auto addressConfig = New<NRpc::NGrpc::TServerAddressConfig>();
            addressConfig->Address = address;
            serverConfig->Addresses.push_back(addressConfig);
            Server_ = NRpc::NGrpc::CreateServer(serverConfig);
            auto channelConfig = New<NRpc::NGrpc::TChannelConfig>();
            channelConfig->Address = address;
            Channel_ = NRpc::NGrpc::CreateGrpcChannel(channelConfig);
        } else {
            Server_ = NRpc::NBus::CreateBusServer(NBus::NTcp::CreateBusServer(
                NBus::NTcp::TBusServerConfig::CreateTcp(Port_)));
            Channel_ = NRpc::NBus::CreateBusChannel(NBus::NTcp::CreateBusClient(
                NBus::NTcp::TBusClientConfig::CreateTcp(address)));
        }
        Service_ = New<TTestService>(WorkerPool_->GetInvoker());
        Server_->RegisterService(Service_);
        Server_->Start();
    }

    void TearDown() override
    {
        WaitFor(Server_->Stop())
            .ThrowOnError();
    }

protected:
    NRpc::IChannelPtr Channel_;
    TIntrusivePtr<TTestService> Service_;

    void RunOnWorker(TClosure callback)
    {
        WaitFor(BIND(std::move(callback)).AsyncVia(WorkerPool_->GetInvoker()).Run())
            .ThrowOnError();
    }

    template <class TRequest>
    auto InvokeAndCheckRequest(const TIntrusivePtr<TRequest>& request)
    {
        NRpc::SetAuthenticationIdentity(request, NRpc::TAuthenticationIdentity("tester"));
        request->SetTimeout(TDuration::Seconds(10));
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();
        RunOnWorker(BIND([&] {
            EXPECT_EQ(request->SerializeAsString(), Service_->LastRequest);
            EXPECT_EQ("tester", Service_->LastHeader.user());
            EXPECT_EQ(request->GetMethod(), Service_->LastHeader.method());
            EXPECT_FALSE(Service_->LastHeader.HasExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext));
        }));
        return response;
    }

    template <class TRequest>
    auto InvokeRequest(const TIntrusivePtr<TRequest>& request, const std::string& path = "/a/b")
    {
        auto pluginId = TGuid::Create();
        ToProto(request->mutable_plugin_id(), pluginId);
        request->set_path(path);
        auto response = InvokeAndCheckRequest(request);
        RunOnWorker(BIND([&] {
            EXPECT_EQ(pluginId, Service_->LastPluginId);
            EXPECT_EQ(path, Service_->LastPath);
        }));
        return response;
    }

    NProto::TPluginNodeDescriptor MakeDescriptor(TGuid pluginId, const NYPath::TYPath& path)
    {
        NProto::TPluginNodeDescriptor descriptor;
        ToProto(&descriptor, TPluginNodeDescriptor{
            .NodeId = TGuid::Create(),
            .PluginId = pluginId,
            .PathToPlugin = path,
        });
        return descriptor;
    }

private:
    IThreadPoolPtr WorkerPool_;
    ::NTesting::TPortHolder Port_;
    NRpc::IServerPtr Server_;
};

TEST_P(TPluginProtocolTest, Get)
{
    auto request = TPluginServiceProxy(Channel_).Get();
    request->mutable_attributes()->add_keys("custom");
    request->mutable_attributes()->add_paths("nested/value");
    request->set_limit(10);
    auto* option = request->mutable_options()->add_attributes();
    option->set_key("custom_option");
    option->set_value("42");
    request->mutable_read_complexity_limits()->set_node_count(100);
    request->mutable_read_complexity_limits()->set_result_size(1000);
    request->Attachments().push_back(TSharedRef::FromString(std::string("data\0", 5)));
    auto response = InvokeRequest(request);
    EXPECT_EQ("{value=42;}", response->value());
    ASSERT_EQ(1u, response->Attachments().size());
    EXPECT_EQ(std::string("data\0", 5), ToString(response->Attachments()[0]));
}

TEST_P(TPluginProtocolTest, List)
{
    auto request = TPluginServiceProxy(Channel_).List();
    request->mutable_attributes()->add_keys("custom");
    request->mutable_attributes()->add_paths("nested/value");
    request->set_limit(10);
    request->mutable_read_complexity_limits()->set_node_count(100);
    request->mutable_read_complexity_limits()->set_result_size(1000);
    EXPECT_EQ("[value;]", InvokeRequest(request)->value());
}

TEST_P(TPluginProtocolTest, Exists)
{
    TPluginServiceProxy proxy(Channel_);
    EXPECT_TRUE(InvokeRequest(proxy.Exists(), "/present")->value());
    EXPECT_FALSE(InvokeRequest(proxy.Exists(), "/missing")->value());
}

TEST_P(TPluginProtocolTest, Set)
{
    auto request = TPluginServiceProxy(Channel_).Set();
    request->set_value(std::string("hello\0world", 11));
    request->set_recursive(true);
    request->set_force(true);
    auto mutationId = TGuid::Create();
    ToProto(request->mutable_mutation_id(), mutationId);
    InvokeRequest(request);
    RunOnWorker(BIND([&] {
        ASSERT_EQ(1u, Service_->SetRequests.size());
        EXPECT_EQ(mutationId, FromProto<TGuid>(Service_->SetRequests[0].mutation_id()));
    }));
}

TEST_P(TPluginProtocolTest, RetryPreservesSetBody)
{
    auto config = New<NRpc::TRetryingChannelConfig>();
    config->RetryAttempts = 2;
    auto channel = NRpc::CreateRetryingChannel(config, Channel_);
    RunOnWorker(BIND([&] {
        Service_->FailFirstSet = true;
    }));
    auto request = TPluginServiceProxy(channel).Set();
    request->set_value("42");
    ToProto(request->mutable_mutation_id(), TGuid::Create());
    InvokeRequest(request);
    RunOnWorker(BIND([&] {
        ASSERT_EQ(2u, Service_->SetRequests.size());
        EXPECT_EQ(request->SerializeAsString(), Service_->SetRequests[0].SerializeAsString());
        EXPECT_EQ(request->SerializeAsString(), Service_->SetRequests[1].SerializeAsString());
    }));
}

TEST_P(TPluginProtocolTest, CreateAndRemove)
{
    TPluginServiceProxy proxy(Channel_);
    auto descriptor = MakeDescriptor(TGuid::Create(), "//tmp/plugin");
    auto create = proxy.Create();
    *create->mutable_plugin_descriptor() = descriptor;
    InvokeAndCheckRequest(create);

    auto remove = proxy.Remove();
    *remove->mutable_plugin_descriptor() = descriptor;
    InvokeAndCheckRequest(remove);
}

TEST_P(TPluginProtocolTest, Copy)
{
    auto request = TPluginServiceProxy(Channel_).Copy();
    *request->mutable_src_plugin_descriptor() = MakeDescriptor(TGuid::Create(), "//tmp/source");
    *request->mutable_dst_plugin_descriptor() = MakeDescriptor(TGuid::Create(), "//tmp/copy");
    InvokeAndCheckRequest(request);
}

TEST_P(TPluginProtocolTest, Move)
{
    auto request = TPluginServiceProxy(Channel_).Move();
    auto pluginId = TGuid::Create();
    *request->mutable_src_plugin_descriptor() = MakeDescriptor(pluginId, "//tmp/source");
    *request->mutable_dst_plugin_descriptor() = MakeDescriptor(pluginId, "//tmp/moved");
    InvokeAndCheckRequest(request);
}

TEST_P(TPluginProtocolTest, Execute)
{
    auto execute = TPluginServiceProxy(Channel_).Execute();
    ToProto(execute->mutable_node_id(), TGuid::Create());
    ToProto(execute->mutable_mutation_id(), TGuid::Create());
    execute->set_payload(std::string("payload\0", 8));
    auto response = InvokeRequest(execute, "a/b");
    EXPECT_EQ(execute->payload(), response->payload());
}

INSTANTIATE_TEST_SUITE_P(Transports, TPluginProtocolTest, ::testing::Bool(), [] (const auto& info) {
    return info.param ? "Grpc" : "Bus";
});

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NPlugin
