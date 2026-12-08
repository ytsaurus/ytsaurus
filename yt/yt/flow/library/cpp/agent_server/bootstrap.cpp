#include "bootstrap.h"

#include "config.h"

#include <yt/yt/flow/library/cpp/agent/poller.h>
#include <yt/yt/flow/library/cpp/agent/snapshot_reconciler.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/connection.h>
#include <yt/yt/client/api/options.h>

#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>

#include <yt/yt/library/cypress_election/election_manager.h>

#include <yt/yt/library/fusion/service_locator.h>

#include <yt/yt/library/monitoring/http_integration.h>

#include <yt/yt/library/profiling/solomon/public.h>

#include <yt/yt/library/program/build_attributes.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/net/local_address.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NFlow::NAgentServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressElection;
using namespace NHttp;
using namespace NFusion;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("FlowAgent");

DECLARE_REFCOUNTED_CLASS(TClusterContext)

class TClusterContext
    : public TRefCounted
{
public:
    TClusterContext(
        std::string clusterName,
        TFlowAgentClusterConfigPtr config,
        std::string localAddress,
        TDuration initializationRetryPeriod,
        NApi::IClientPtr stateClient)
        : ClusterName_(std::move(clusterName))
        , Config_(std::move(config))
        , LocalAddress_(std::move(localAddress))
        , StateClient_(std::move(stateClient))
        , ControlQueue_(New<TActionQueue>("FlowAgentCluster"))
        , ControlInvoker_(ControlQueue_->GetInvoker())
        , InitializationExecutor_(New<TPeriodicExecutor>(
            ControlInvoker_,
            BIND(&TClusterContext::TryInitialize, MakeWeak(this)),
            initializationRetryPeriod))
    { }

    void StartInitializing()
    {
        InitializationExecutor_->Start();
        InitializationExecutor_->ScheduleOutOfBand();
    }

    void StartElection()
    {
        GetComponent(ElectionManager_)->Start();
    }

    void BuildStatusOrchid(NYson::IYsonConsumer* consumer) const
    {
        bool ready;
        bool leading;
        TError initializationError;
        {
            auto guard = Guard(Lock_);
            ready = Ready_;
            leading = ElectionManager_ && ElectionManager_->IsLeader();
            initializationError = InitializationError_;
        }
        // clang-format off
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("ready").Value(ready)
                .Item("leading").Value(leading)
                .Item("initialization_error").Value(initializationError)
            .EndMap();
        // clang-format on
    }

    void BuildPollingOrchid(NYson::IYsonConsumer* consumer) const
    {
        auto poller = GetComponent(Poller_);
        if (poller) {
            poller->BuildOrchid(consumer);
        } else {
            BuildEmptyOrchid(consumer);
        }
    }

    void BuildSnapshotOrchid(NYson::IYsonConsumer* consumer) const
    {
        auto reconciler = GetComponent(SnapshotReconciler_);
        if (reconciler) {
            reconciler->BuildOrchid(consumer);
        } else {
            BuildEmptyOrchid(consumer);
        }
    }

private:
    const std::string ClusterName_;
    const TFlowAgentClusterConfigPtr Config_;
    const std::string LocalAddress_;
    const NApi::IClientPtr StateClient_;
    const TActionQueuePtr ControlQueue_;
    const IInvokerPtr ControlInvoker_;
    const TPeriodicExecutorPtr InitializationExecutor_;

    mutable YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool Ready_ = false;
    TError InitializationError_;
    ICypressElectionManagerPtr ElectionManager_;
    NAgent::TFlowAgentSnapshotReconcilerPtr SnapshotReconciler_;
    IThreadPoolPtr PollThreadPool_;
    NAgent::TFlowAgentPollerPtr Poller_;
    TFuture<void> BackgroundStopped_ = MakeFuture(TError());

    static void BuildEmptyOrchid(NYson::IYsonConsumer* consumer)
    {
        BuildYsonFluently(consumer).BeginMap().EndMap();
    }

    template <class T>
    T GetComponent(const T& component) const
    {
        auto guard = Guard(Lock_);
        return component;
    }

    void TryInitialize()
    {
        {
            auto guard = Guard(Lock_);
            if (Ready_) {
                return;
            }
        }
        try {
            InitializeOnce();
            StartElection();
            YT_UNUSED_FUTURE(InitializationExecutor_->Stop());
        } catch (const std::exception& ex) {
            auto error = TError(ex).Truncate();
            {
                auto guard = Guard(Lock_);
                InitializationError_ = error;
            }

            YT_TLOG_WARNING("Failed to initialize Flow agent cluster context")
                .With("ClusterName", ClusterName_)
                .With(error);
        }
    }

    void InitializeOnce()
    {
        auto connection = NRpcProxy::CreateConnection(Config_->RpcProxy);
        auto targetClient = connection->CreateClient(GetClientOptionsFromEnv());
        TGetNodeOptions getOptions;
        getOptions.Timeout = Config_->RpcProxy->RpcTimeout;
        auto clusterConnection = ConvertTo<IMapNodePtr>(WaitFor(
            targetClient->GetNode("//sys/@cluster_connection", getOptions))
                .ValueOrThrow());
        auto discoveredClusterName = clusterConnection->FindChildValue<std::string>("cluster_name");
        THROW_ERROR_EXCEPTION_UNLESS(
            discoveredClusterName == ClusterName_,
            "Configured Flow agent cluster name %Qv does not match discovered cluster name %Qv",
            ClusterName_,
            discoveredClusterName.value_or("<missing>"));

        auto snapshotReconciler = New<NAgent::TFlowAgentSnapshotReconciler>(
            ControlInvoker_,
            StateClient_,
            targetClient,
            Config_->Agent);
        auto pollThreadPool = CreateThreadPool(Config_->Agent->PollConcurrency, "FlowPoll");
        auto poller = New<NAgent::TFlowAgentPoller>(
            ControlInvoker_,
            pollThreadPool->GetInvoker(),
            StateClient_,
            targetClient,
            Config_->Agent);

        auto electionOptions = New<TCypressElectionManagerOptions>();
        electionOptions->GroupName = "FlowAgent";
        electionOptions->MemberName = LocalAddress_;
        electionOptions->TransactionAttributes = CreateEphemeralAttributes();
        electionOptions->TransactionAttributes->Set("host", LocalAddress_);
        electionOptions->TransactionAttributes->Set("cluster", ClusterName_);
        // The leader transaction must live on the cluster of the fenced inventory writes.
        auto electionManager = CreateCypressElectionManager(
            StateClient_,
            ControlInvoker_,
            Config_->ElectionManager,
            std::move(electionOptions));
        electionManager->SubscribeLeadingStarted(BIND_NO_PROPAGATE(
            &TClusterContext::OnLeadingStarted,
            MakeStrong(this)));
        electionManager->SubscribeLeadingEnded(BIND_NO_PROPAGATE(
            &TClusterContext::OnLeadingEnded,
            MakeStrong(this)));

        {
            auto guard = Guard(Lock_);
            SnapshotReconciler_ = std::move(snapshotReconciler);
            PollThreadPool_ = std::move(pollThreadPool);
            Poller_ = std::move(poller);
            ElectionManager_ = electionManager;
            InitializationError_ = TError();
            Ready_ = true;
        }

        YT_TLOG_INFO("Flow agent cluster context is ready")
            .With("ClusterName", ClusterName_)
            .With("Address", LocalAddress_);
    }

    void OnLeadingStarted()
    {
        auto electionManager = GetComponent(ElectionManager_);
        auto leaderTransactionId = electionManager->GetPrerequisiteTransactionId();
        YT_VERIFY(leaderTransactionId != NTransactionClient::NullTransactionId);
        BackgroundStopped_.Subscribe(BIND(
            &TClusterContext::StartBackground,
            MakeStrong(this),
            leaderTransactionId)
                .Via(ControlInvoker_));
    }

    void StartBackground(NTransactionClient::TTransactionId leaderTransactionId, const TError& error)
    {
        error.ThrowOnError();
        auto electionManager = GetComponent(ElectionManager_);
        if (electionManager->GetPrerequisiteTransactionId() != leaderTransactionId) {
            return;
        }
        GetComponent(SnapshotReconciler_)->Start(leaderTransactionId);
        GetComponent(Poller_)->Start(leaderTransactionId);
        YT_TLOG_INFO("Flow agent leader started discovery and polling")
            .With("ClusterName", ClusterName_)
            .With("LeaderTransactionId", leaderTransactionId);
    }

    void OnLeadingEnded()
    {
        auto snapshotStopped = GetComponent(SnapshotReconciler_)->Stop();
        auto pollerStopped = GetComponent(Poller_)->Stop();
        BackgroundStopped_ = AllSucceeded(std::vector{snapshotStopped, pollerStopped});
        BackgroundStopped_.Subscribe(BIND([clusterName = ClusterName_] (const TError& error) {
            YT_TLOG_INFO("Flow agent leader stopped discovery and polling")
                .With("ClusterName", clusterName)
                .With(error);
        }).Via(ControlInvoker_));
    }
};

DEFINE_REFCOUNTED_TYPE(TClusterContext)

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
    : public IBootstrap
{
public:
    TBootstrap(
        TFlowAgentBootstrapConfigPtr config,
        INodePtr configNode,
        IServiceLocatorPtr serviceLocator)
        : Config_(std::move(config))
        , ConfigNode_(std::move(configNode))
        , ServiceLocator_(std::move(serviceLocator))
        , ControlQueue_(New<TActionQueue>("FlowAgent"))
        , ControlInvoker_(ControlQueue_->GetInvoker())
    { }

    TFuture<void> Run() override
    {
        return BIND(&TBootstrap::DoRun, MakeStrong(this))
            .AsyncVia(ControlInvoker_)
            .Run();
    }

private:
    const TFlowAgentBootstrapConfigPtr Config_;
    const INodePtr ConfigNode_;
    const IServiceLocatorPtr ServiceLocator_;
    const TActionQueuePtr ControlQueue_;
    const IInvokerPtr ControlInvoker_;

    std::string LocalAddress_;
    THashMap<std::string, TClusterContextPtr> Contexts_;

    NHttp::IServerPtr HttpServer_;
    NMonitoring::IMonitoringManagerPtr MonitoringManager_;
    IMapNodePtr OrchidRoot_;
    IConnectionPtr StateConnection_;
    NApi::IClientPtr StateClient_;

    void DoRun()
    {
        LocalAddress_ = NNet::BuildServiceAddress(NNet::GetLocalHostName(), Config_->MonitoringPort);
        StateConnection_ = NRpcProxy::CreateConnection(Config_->State->RpcProxy);
        StateClient_ = StateConnection_->CreateClient(GetClientOptionsFromEnv());

        for (const auto& [clusterName, clusterConfig] : Config_->Clusters) {
            auto context = New<TClusterContext>(
                clusterName,
                clusterConfig,
                LocalAddress_,
                Config_->ClusterInitializationRetryPeriod,
                StateClient_);
            Contexts_.emplace(clusterName, std::move(context));
        }

        InitializeServers();
        RegisterOrchids();
        StartServers();

        for (const auto& [clusterName, context] : Contexts_) {
            context->StartInitializing();
        }
    }

    void InitializeServers()
    {
        auto httpServerConfig = New<NHttp::TServerConfig>();
        httpServerConfig->Port = Config_->MonitoringPort;
        httpServerConfig->ServerName = "HttpMon";
        HttpServer_ = NHttp::CreateServer(std::move(httpServerConfig));

        NMonitoring::Initialize(
            HttpServer_,
            /*httpsServer*/ nullptr,
            ServiceLocator_->GetServiceOrThrow<NProfiling::TSolomonExporterPtr>(),
            &MonitoringManager_,
            &OrchidRoot_);

        if (Config_->ExposeConfigInOrchid) {
            auto orchidConfig = CloneNode(ConfigNode_);
            SetNodeByYPath(OrchidRoot_, "/config", CreateVirtualNode(orchidConfig));
        }
        SetBuildAttributes(OrchidRoot_, "flow_agent");
    }

    void RegisterOrchids()
    {
        auto setOrchid = [&] (const NYPath::TYPath& path, NYson::TYsonProducer producer) {
            SetNodeByYPath(
                OrchidRoot_,
                path,
                CreateVirtualNode(IYPathService::FromProducer(std::move(producer))),
                /*force*/ true);
        };
        for (const auto& [clusterName, context] : Contexts_) {
            auto clusterPath = Format("/clusters/%v", NYPath::ToYPathLiteral(clusterName));
            setOrchid(clusterPath + "/status", BIND(&TClusterContext::BuildStatusOrchid, context));
            setOrchid(clusterPath + "/polling", BIND(&TClusterContext::BuildPollingOrchid, context));
            setOrchid(clusterPath + "/snapshot_reconciliation", BIND(&TClusterContext::BuildSnapshotOrchid, context));
        }
    }

    void StartServers()
    {
        HttpServer_->Start();
        YT_TLOG_INFO("Flow agent server is ready")
            .With("Address", LocalAddress_)
            .With("MonitoringPort", Config_->MonitoringPort);
    }
};

IBootstrapPtr CreateFlowAgentBootstrap(
    TFlowAgentBootstrapConfigPtr config,
    INodePtr configNode,
    IServiceLocatorPtr serviceLocator)
{
    return New<TBootstrap>(
        std::move(config),
        std::move(configNode),
        std::move(serviceLocator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
