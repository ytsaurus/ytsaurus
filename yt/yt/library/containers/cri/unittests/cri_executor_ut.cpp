#include <yt/yt/library/containers/cri/cri_executor.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>
#include <yt/yt/core/rpc/static_channel_factory.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NContainers::NCri {
namespace {

using namespace NConcurrency;
using namespace NRpc;

////////////////////////////////////////////////////////////////////////////////

class TFakeCriRuntimeService
    : public TServiceBase
{
public:
    struct TContainerEntry
    {
        std::string Id;
        std::string Name;
        std::function<TError(int stopCount, int removeAttempt)> OnRemove;
    };

    explicit TFakeCriRuntimeService(IInvokerPtr invoker)
        : TServiceBase(
            std::move(invoker),
            TCriRuntimeApi::GetDescriptor(),
            NLogging::TLogger("CriExecutorTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ListContainers));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StopContainer));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveContainer));
    }

    void AddContainer(TContainerEntry entry)
    {
        Containers_.push_back(std::move(entry));
    }

    int GetStopCount(const std::string& containerId) const
    {
        auto it = StopCounts_.find(containerId);
        return it == StopCounts_.end() ? 0 : it->second;
    }

    int GetRemoveCount(const std::string& containerId) const
    {
        auto it = RemoveCounts_.find(containerId);
        return it == RemoveCounts_.end() ? 0 : it->second;
    }

private:
    std::vector<TContainerEntry> Containers_;
    THashMap<std::string, int> StopCounts_;
    THashMap<std::string, int> RemoveCounts_;

    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::ListContainersRequest,
        NProto::ListContainersResponse,
        ListContainers)
    {
        for (const auto& entry : Containers_) {
            auto* container = response->add_containers();
            container->set_id(entry.Id);
            container->mutable_metadata()->set_name(entry.Name);
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::StopContainerRequest,
        NProto::StopContainerResponse,
        StopContainer)
    {
        ++StopCounts_[request->container_id()];
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::RemoveContainerRequest,
        NProto::RemoveContainerResponse,
        RemoveContainer)
    {
        const auto& containerId = request->container_id();
        auto removeAttempt = ++RemoveCounts_[containerId];
        auto stopCount = GetStopCount(containerId);

        for (const auto& entry : Containers_) {
            if (entry.Id == containerId && entry.OnRemove) {
                auto error = entry.OnRemove(stopCount, removeAttempt);
                if (!error.IsOK()) {
                    context->Reply(std::move(error));
                    return;
                }
                break;
            }
        }
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCriExecutorCleanPodSandboxTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        ActionQueue_ = New<TActionQueue>("CriExecutorTest");
        Service_ = New<TFakeCriRuntimeService>(ActionQueue_->GetInvoker());
        Server_ = CreateLocalServer();
        Server_->RegisterService(Service_);
        Server_->Start();

        Config_ = New<TCriExecutorConfig>();
        Config_->Namespace = "test";
        Config_->BaseCgroup = "/test";
        Config_->RetryAttempts = 3;
        Config_->RetryBackoffTime = TDuration::Zero();

        auto channelFactory = New<TStaticChannelFactory>();
        auto channel = CreateLocalChannel(Server_);
        channelFactory->Add(Config_->RuntimeEndpoint, channel);
        if (Config_->ImageEndpoint != Config_->RuntimeEndpoint) {
            channelFactory->Add(Config_->ImageEndpoint, channel);
        }

        Executor_ = CreateCriExecutor(Config_, std::move(channelFactory));
        Pod_ = TCriPodDescriptor::Create("yt_slot_0", "pod-0");
    }

    void TearDown() override
    {
        WaitFor(Server_->Stop())
            .ThrowOnError();
        ActionQueue_->Shutdown();
    }

    TActionQueuePtr ActionQueue_;
    TIntrusivePtr<TFakeCriRuntimeService> Service_;
    IServerPtr Server_;
    TCriExecutorConfigPtr Config_;
    ICriExecutorPtr Executor_;
    TCriPodDescriptorPtr Pod_;
};

TEST_F(TCriExecutorCleanPodSandboxTest, RetriesStopAndRemoveOnStillRunning)
{
    // Simulates containerd startup race: the first StopContainer saw CREATED and
    // returned nil, StartContainer transitioned the container to RUNNING before
    // RemoveContainer, so RemoveContainer succeeds only after a second StopContainer.
    Service_->AddContainer({
        .Id = "cid-sidecar",
        .Name = "sidecar",
        .OnRemove = [] (int stopCount, int /*removeAttempt*/) -> TError {
            if (stopCount < 2) {
                return TError(
                    "failed to set removing state for container \"cid-sidecar\": "
                    "container is still running, to stop first");
            }
            return TError();
        },
    });

    Executor_->CleanPodSandbox(Pod_);

    EXPECT_EQ(Service_->GetStopCount("cid-sidecar"), 2);
    EXPECT_EQ(Service_->GetRemoveCount("cid-sidecar"), 2);
}

TEST_F(TCriExecutorCleanPodSandboxTest, RetriesStopAndRemoveOnUnknownState)
{
    Service_->AddContainer({
        .Id = "cid-unknown",
        .Name = "sidecar",
        .OnRemove = [] (int stopCount, int /*removeAttempt*/) -> TError {
            if (stopCount < 2) {
                return TError(
                    "failed to set removing state for container \"cid-unknown\": "
                    "container state is unknown, to stop first");
            }
            return TError();
        },
    });

    Executor_->CleanPodSandbox(Pod_);

    EXPECT_EQ(Service_->GetStopCount("cid-unknown"), 2);
    EXPECT_EQ(Service_->GetRemoveCount("cid-unknown"), 2);
}

TEST_F(TCriExecutorCleanPodSandboxTest, RetriesOnlyRemainingContainers)
{
    Service_->AddContainer({
        .Id = "cid-main",
        .Name = "main",
        .OnRemove = nullptr,
    });
    Service_->AddContainer({
        .Id = "cid-sidecar",
        .Name = "sidecar",
        .OnRemove = [] (int stopCount, int /*removeAttempt*/) -> TError {
            if (stopCount < 2) {
                return TError(
                    "failed to set removing state for container \"cid-sidecar\": "
                    "container is still running, to stop first");
            }
            return TError();
        },
    });

    Executor_->CleanPodSandbox(Pod_);

    EXPECT_EQ(Service_->GetStopCount("cid-main"), 1);
    EXPECT_EQ(Service_->GetRemoveCount("cid-main"), 1);
    EXPECT_EQ(Service_->GetStopCount("cid-sidecar"), 2);
    EXPECT_EQ(Service_->GetRemoveCount("cid-sidecar"), 2);
}

TEST_F(TCriExecutorCleanPodSandboxTest, FailsImmediatelyOnNonRetryableError)
{
    Service_->AddContainer({
        .Id = "cid-broken",
        .Name = "sidecar",
        .OnRemove = [] (int /*stopCount*/, int /*removeAttempt*/) -> TError {
            return TError("permission denied");
        },
    });

    EXPECT_THROW_WITH_SUBSTRING(Executor_->CleanPodSandbox(Pod_), "permission denied");

    EXPECT_EQ(Service_->GetStopCount("cid-broken"), 1);
    EXPECT_EQ(Service_->GetRemoveCount("cid-broken"), 1);
}

TEST_F(TCriExecutorCleanPodSandboxTest, ExhaustsRetriesOnPersistentRunningError)
{
    Service_->AddContainer({
        .Id = "cid-stuck",
        .Name = "sidecar",
        .OnRemove = [] (int /*stopCount*/, int /*removeAttempt*/) -> TError {
            return TError(
                "failed to set removing state for container \"cid-stuck\": "
                "container is still running, to stop first");
        },
    });

    EXPECT_THROW_WITH_SUBSTRING(
        Executor_->CleanPodSandbox(Pod_),
        "container is still running, to stop first");

    EXPECT_EQ(Service_->GetStopCount("cid-stuck"), 3);
    EXPECT_EQ(Service_->GetRemoveCount("cid-stuck"), 3);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NContainers::NCri
