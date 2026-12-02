#include <yt/yt/flow/library/cpp/worker/controller_connector.h>
#include <yt/yt/flow/library/cpp/worker/job_tracker.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor.h>

#include <yt/yt/flow/library/cpp/common/controller/worker_tracker_service_proxy.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/yt_connector.h>

#include <yt/yt/flow/library/cpp/misc/node_info.h>
#include <yt/yt/flow/library/cpp/misc/status_profiler.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/test_framework/framework.h>

#include <atomic>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NConcurrency;
using namespace NController;
using namespace NRpc;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TFakeWorkerTrackerService
    : public TServiceBase
{
public:
    std::atomic<int> HandshakeCount = 0;
    std::atomic<int> HeartbeatCount = 0;

    TFakeWorkerTrackerService(IInvokerPtr invoker, bool sendValidSpecUpdates)
        : TServiceBase(
            std::move(invoker),
            TWorkerTrackerServiceProxy::GetDescriptor(),
            NLogging::TLogger("Test"))
        , SendValidSpecUpdates_(sendValidSpecUpdates)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Handshake));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Heartbeat));
    }

private:
    const bool SendValidSpecUpdates_;

    DECLARE_RPC_SERVICE_METHOD(NController::NProto, Handshake)
    {
        ++HandshakeCount;
        ToProto(response->mutable_connection_incarnation_id(), TGuid::Create());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NController::NProto, Heartbeat)
    {
        auto heartbeatCount = ++HeartbeatCount;
        if (SendValidSpecUpdates_) {
            // An empty update still makes the worker apply the spec.
            response->set_execution_spec(NYson::ConvertToYsonString(New<TExecutionSpec>()).ToString());
        } else if (heartbeatCount == 1) {
            response->set_execution_spec(NYson::ConvertToYsonString(42).ToString());
        }

        context->Reply();
    }
};

class TFakeChannelFactory
    : public IChannelFactory
{
public:
    explicit TFakeChannelFactory(IServerPtr server)
        : Server_(std::move(server))
    { }

    IChannelPtr CreateChannel(const std::string& /*address*/) override
    {
        return CreateLocalChannel(Server_);
    }

private:
    const IServerPtr Server_;
};

class TFakeYTConnector
    : public ICommonYTConnector
{
public:
    TFuture<TPipelineAttributes> GetPipelineAttributes() override
    {
        return MakeFuture(TPipelineAttributes{.LeaderControllerAddress = "controller"});
    }

    TFuture<TFlowTablesBundleInfo> GetFlowTablesBundle() override
    {
        YT_ABORT();
    }

    NYPath::TRichYPath GetPipelinePath() override
    {
        YT_ABORT();
    }

    NApi::IClientPtr GetClient() override
    {
        YT_ABORT();
    }

    NClient::NCache::IClientsCachePtr GetClientsCache() override
    {
        YT_ABORT();
    }
};

class TFakeMessageDistributor
    : public IMessageDistributor
{
public:
    std::atomic<int> ReconfigureCount = 0;

    void DistributeOutputMessages(TJobId /*fromJobId*/, std::deque<TDistributorOutputMessage>&& /*messages*/) override
    {
        YT_ABORT();
    }

    void Reconfigure(TPipelineSpecPtr /*pipelineSpec*/, TDynamicPipelineSpecPtr /*dynamicPipelineSpec*/) override
    {
        if (++ReconfigureCount == 1) {
            THROW_ERROR_EXCEPTION("Test reconfiguration failure");
        }
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr /*messageTransferingInfo*/) override
    {
        YT_ABORT();
    }

    TMessageDistributorStatusPtr GetStatus() const override
    {
        return New<TMessageDistributorStatus>();
    }
};

class TFakeJobTracker
    : public IJobTracker
{
public:
    std::atomic<int> ReconfigureCount = 0;

    void CancelAllJobs(TError /*error*/) override
    { }

    TFuture<std::vector<TJobStatusPtr>> GetStatuses() override
    {
        return MakeFuture(std::vector<TJobStatusPtr>());
    }

    void FillRuntimeStatus(const TWorkerStatusPtr& /*status*/) override
    { }

    TLineageRatios GetLineageRatios(TInstant /*now*/) override
    {
        return {};
    }

    void Reconfigure(
        TExecutionSpecPtr /*executionSpec*/,
        const THashMap<TJobId, TDynamicPartitionSpecPtr>& /*dynamicComputationPartitionSpecs*/,
        const THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr>& /*resourceDynamicSpecs*/) override
    {
        ++ReconfigureCount;
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr /*messageTransferingInfo*/) override
    {
        YT_ABORT();
    }

    IYPathServicePtr CreateOrchidService() override
    {
        YT_ABORT();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TControllerConnectorTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr ControlQueue_ = New<TActionQueue>("Control");
    const TActionQueuePtr ServiceQueue_ = New<TActionQueue>("Service");
    const TIntrusivePtr<TFakeMessageDistributor> MessageDistributor_ = New<TFakeMessageDistributor>();
    const TIntrusivePtr<TFakeJobTracker> JobTracker_ = New<TFakeJobTracker>();
    const IServerPtr Server_ = CreateLocalServer();

    TIntrusivePtr<TFakeWorkerTrackerService> Service_;
    IControllerConnectorPtr Connector_;

    void Start(bool sendValidSpecUpdates)
    {
        Service_ = New<TFakeWorkerTrackerService>(ServiceQueue_->GetInvoker(), sendValidSpecUpdates);
        Server_->RegisterService(Service_);
        Server_->Start();

        auto connectorSpec = New<TDynamicControllerConnectorSpec>();
        connectorSpec->ControllerHeartbeatPeriod = TDuration::MilliSeconds(10);
        connectorSpec->ControllerDiscoverPeriod = TDuration::Hours(1);

        Connector_ = CreateControllerConnector(
            New<TNodeInfo>(),
            /*groups*/ {},
            /*capabilities*/ {},
            New<TFakeYTConnector>(),
            ControlQueue_->GetInvoker(),
            New<TFakeChannelFactory>(Server_),
            MessageDistributor_,
            CreateJobDirectory(/*converterCache*/ nullptr, NLogging::TLogger("Test")),
            New<TStreamSpecStorage>(/*converterCache*/ nullptr),
            /*ignoreSingletonsDynamicConfig*/ true,
            CreateSyncStatusProfiler(),
            connectorSpec);
        Connector_->CreateOrchidService();

        WaitFor(BIND(&IControllerConnector::Initialize, Connector_, IJobTrackerPtr(JobTracker_))
                .AsyncVia(ControlQueue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void TearDown() override
    {
        ControlQueue_->Shutdown();
        YT_UNUSED_FUTURE(Server_->Stop());
    }
};

TEST_F(TControllerConnectorTest, ReconnectsAfterHeartbeatResponseHandlingError)
{
    Start(/*sendValidSpecUpdates*/ false);

    WaitForPredicate([&] {
        return Service_->HandshakeCount.load() >= 2 && Service_->HeartbeatCount.load() >= 3;
    });
}

TEST_F(TControllerConnectorTest, RetriesFailedEpochReconfigurationAfterReconnect)
{
    Start(/*sendValidSpecUpdates*/ true);

    WaitForPredicate([&] {
        return Service_->HandshakeCount.load() >= 2 && JobTracker_->ReconfigureCount.load() >= 2;
    });
    EXPECT_EQ(MessageDistributor_->ReconfigureCount.load(), 2);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
