#include "materialized_view_coordinator.h"

#include "config.h"
#include "cypress_object_repository.h"
#include "host.h"
#include "materialized_view_refresh_handler.h"
#include "storage_yt_materialized_view.h"

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <memory>
#include <optional>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

constinit const auto Logger = ClickHouseYtLogger;

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TMaterializedViewCoordinator::TImpl
    : public TRefCounted
{
public:
    TImpl(
        THost* host,
        TCypressObjectRepositoryPtr repository,
        TMaterializedViewsConfigPtr config,
        NRpc::IChannelFactoryPtr channelFactory)
        : Host_(host)
        , Repository_(std::move(repository))
        , RefreshHandlerFactory_(host, config, std::move(channelFactory))
        , ActionQueue_(New<TActionQueue>("MaterializedViews"))
        , Invoker_(ActionQueue_->GetInvoker())
        , PeriodicExecutor_(New<TPeriodicExecutor>(
            Invoker_,
            BIND(&TImpl::ScanNonThrowing, MakeWeak(this)),
            config->ScanPeriod))
    { }

    void Start()
    {
        RefreshHandlerFactory_.Initialize();
        PeriodicExecutor_->Start();
    }

    void InitializeView(
        const NNative::IClientPtr& client,
        const NApi::ITransactionPtr& transaction,
        TObjectId viewId,
        const TMaterializedViewConfiguration& config)
    {
        auto handler = RefreshHandlerFactory_.Create(config.SourceType);
        handler->Initialize(client, transaction, viewId, config);
    }

private:
    struct TRefreshHandlerEntry
    {
        EMaterializedViewSourceType SourceType = {};
        std::unique_ptr<NMaterializedView::IMaterializedViewRefreshHandler> Handler;
    };

    THost* const Host_;
    const TCypressObjectRepositoryPtr Repository_;
    const NMaterializedView::TMaterializedViewRefreshHandlerFactory RefreshHandlerFactory_;
    const TActionQueuePtr ActionQueue_;
    const IInvokerPtr Invoker_;
    const TPeriodicExecutorPtr PeriodicExecutor_;

    std::optional<TTransactionId> LeadershipTransactionId_;
    THashMap<TObjectId, TRefreshHandlerEntry> RefreshHandlers_;

    void ScanNonThrowing()
    {
        try {
            Scan();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Materialized view coordinator scan failed")
                .With(ex);
        }
    }

    void Scan()
    {
        auto leadershipTransactionId = Host_->GetLeadershipTransactionId();
        if (leadershipTransactionId != LeadershipTransactionId_) {
            RefreshHandlers_.clear();
            LeadershipTransactionId_ = leadershipTransactionId;
        }
        if (!leadershipTransactionId) {
            return;
        }

        auto views = Repository_->GetAllMaterializedViews();
        THashSet<TObjectId> viewIds;
        for (const auto& view : views) {
            if (Host_->GetLeadershipTransactionId() != leadershipTransactionId) {
                RefreshHandlers_.clear();
                LeadershipTransactionId_.reset();
                return;
            }
            if (view.SourceType == EMaterializedViewSourceType::BrokerTopic) {
                continue;
            }
            viewIds.insert(view.ObjectId);

            auto& entry = RefreshHandlers_[view.ObjectId];
            if (!entry.Handler || entry.SourceType != view.SourceType) {
                entry = {
                    .SourceType = view.SourceType,
                    .Handler = RefreshHandlerFactory_.Create(view.SourceType),
                };
            }
            entry.Handler->Execute(view, *leadershipTransactionId);
        }

        DropMissingKeys(RefreshHandlers_, viewIds);
    }
};

////////////////////////////////////////////////////////////////////////////////

TMaterializedViewCoordinator::TMaterializedViewCoordinator(
    THost* host,
    TCypressObjectRepositoryPtr repository,
    TMaterializedViewsConfigPtr config,
    NRpc::IChannelFactoryPtr channelFactory)
    : Impl_(New<TImpl>(
        host,
        std::move(repository),
        std::move(config),
        std::move(channelFactory)))
{ }

TMaterializedViewCoordinator::~TMaterializedViewCoordinator() = default;

void TMaterializedViewCoordinator::Start()
{
    Impl_->Start();
}

void TMaterializedViewCoordinator::InitializeView(
    const NNative::IClientPtr& client,
    const NApi::ITransactionPtr& transaction,
    TObjectId viewId,
    const TMaterializedViewConfiguration& config)
{
    Impl_->InitializeView(client, transaction, viewId, config);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
