#include "node_directory_synchronizer.h"
#include "config.h"

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/node_tracker_client/private.h>
#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/rpc/dispatcher.h>

namespace NYT::NNodeTrackerClient {

using namespace NConcurrency;
using namespace NApi;
using namespace NYTree;
using namespace NObjectClient;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = NodeTrackerClientLogger;

////////////////////////////////////////////////////////////////////////////////

class TNodeDirectorySynchronizer
    : public INodeDirectorySynchronizer
{
public:
    TNodeDirectorySynchronizer(
        const NApi::NNative::IConnectionPtr& directoryConnection,
        TNodeDirectoryPtr nodeDirectory)
        : Config_(directoryConnection->GetConfig()->NodeDirectorySynchronizer)
        , Connection_(directoryConnection)
        , NodeDirectory_(nodeDirectory)
        , SyncExecutor_(New<TPeriodicExecutor>(
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            BIND(&TNodeDirectorySynchronizer::OnSync, MakeWeak(this)),
            Config_->SyncPeriod))
    { }

    void Start() const override
    {
        SyncExecutor_->Start();
    }

    bool IsStarted() const override
    {
        return SyncExecutor_->IsStarted();
    }

    TFuture<void> Stop() const override
    {
        return SyncExecutor_->Stop();
    }

    TFuture<void> SyncOnce(TDuration stalenessThreshold) override
    {
        auto guard = Guard(SyncOnceLock_);

        if (SyncOnceFuture_ && !SyncOnceFuture_.IsSet()) {
            return SyncOnceFuture_;
        }

        if (LastSuccessfulSyncTime_ != TInstant::Zero() && TInstant::Now() - LastSuccessfulSyncTime_ < stalenessThreshold) {
            return OKFuture;
        }

        SyncOnceFuture_ = BIND(&TNodeDirectorySynchronizer::DoSyncOnce, MakeStrong(this))
            .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
            .Run();
        return SyncOnceFuture_;
    }

private:
    const TNodeDirectorySynchronizerConfigPtr Config_;
    const TWeakPtr<NApi::IConnection> Connection_;
    const TNodeDirectoryPtr NodeDirectory_;

    const TPeriodicExecutorPtr SyncExecutor_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SyncOnceLock_);
    TFuture<void> SyncOnceFuture_;
    TInstant LastSuccessfulSyncTime_ = TInstant::Zero();

    void DoSync()
    {
        try {
            NTracing::TNullTraceContextGuard nullTraceContext;

            auto connection = Connection_.Lock();
            if (!connection) {
                return;
            }

            YT_TLOG_DEBUG("Started synchronizing node directory");

            auto client = connection->CreateClient(TClientOptions::FromUser(NSecurityClient::RootUserName));

            TGetClusterMetaOptions options;
            options.ReadFrom = EMasterChannelKind::Cache;
            options.PopulateNodeDirectory = true;
            options.ExpireAfterSuccessfulUpdateTime = Config_->ExpireAfterSuccessfulUpdateTime;
            options.ExpireAfterFailedUpdateTime = Config_->ExpireAfterFailedUpdateTime;
            options.CacheStickyGroupSize = Config_->CacheStickyGroupSize;

            // Request may block for prolonged periods of time;
            // handle cancelation requests (induced by stopping the executor) immediately.
            auto meta = WaitFor(client->GetClusterMeta(options).ToImmediatelyCancelable())
                .ValueOrThrow();

            NodeDirectory_->MergeFrom(*meta.NodeDirectory);

            {
                auto guard = Guard(SyncOnceLock_);
                LastSuccessfulSyncTime_ = TInstant::Now();
            }

            YT_TLOG_DEBUG("Finished synchronizing node directory");
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error synchronizing node directory")
                .With(ex);
        }
    }

    void OnSync()
    {
        try {
            DoSync();
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Error synchronizing node directory")
                .With(ex);
        }
    }

    void DoSyncOnce()
    {
        try {
            DoSync();
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Error synchronizing node directory")
                .With(ex);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeDirectorySynchronizerPtr CreateNodeDirectorySynchronizer(
    const NApi::NNative::IConnectionPtr& directoryConnection,
    TNodeDirectoryPtr nodeDirectory)
{
    return New<TNodeDirectorySynchronizer>(
        directoryConnection,
        std::move(nodeDirectory));
}

bool HasActiveNodeDirectorySynchronizer(const NApi::NNative::IConnectionPtr& connection)
{
    const auto& nodeDirectorySynchronizer = connection->GetNodeDirectorySynchronizer();
    return nodeDirectorySynchronizer && nodeDirectorySynchronizer->IsStarted();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerClient
