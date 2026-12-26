#pragma once

#include <yt/yt/server/http_proxy/public.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/scheduler/public.h>

#include <yt/yt/core/http/server.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/library/syncmap/map.h>

#include "private.h"

#include <yt/yt/core/misc/async_expiring_cache.h>

namespace NYT::NHttpProxy::NClickHouse {

////////////////////////////////////////////////////////////////////////////////

class TClickHouseHandler
    : public NHttp::IHttpHandler
{
public:
    explicit TClickHouseHandler(TBootstrap* bootstrap);

    void Start();

    void HandleRequest(
        const NHttp::IRequestPtr& req,
        const NHttp::IResponseWriterPtr& rsp) override;

    NScheduler::TOperationId GetOperationId(const std::string& alias) const;

    TFuture<std::string> GetClusterSecret(const std::string& alias, NScheduler::TOperationId operationId);

private:
    TBootstrap* const Bootstrap_;
    const TCoordinatorPtr Coordinator_;
    const TStaticClickHouseConfigPtr Config_;
    const NHttp::IClientPtr HttpClient_;
    const NApi::IClientPtr Client_;

    IInvokerPtr ControlInvoker_;

    NConcurrency::TSyncMap<std::string, std::pair<int, NProfiling::TGauge>> UserToRunningQueryCount_;

    //! Used for alias resolving and ACL fetching.
    NScheduler::TOperationCachePtr OperationCache_;
    //! Used for validating user access against operation ACL.
    NSecurityClient::TPermissionCachePtr PermissionCache_;
    //! Used for instance discovery.
    TDiscoveryCachePtr DiscoveryCache_;
    TIntrusivePtr<TAsyncExpiringCache<std::pair<std::string, NScheduler::TOperationId>, std::string>> ClusterSecretCache_;

    NProfiling::TCounter QueryCount_;
    NProfiling::TCounter ForceUpdateCount_;
    NProfiling::TCounter BannedCount_;

    NConcurrency::TPeriodicExecutorPtr OperationIdUpdateExecutor_;
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, OperationIdLock_);
    THashMap<std::string, NScheduler::TOperationId> AliasToOperationId_;
    std::atomic<bool> AliasToOperationIdInitialized_ = false;

    void AdjustQueryCount(const std::string& user, int delta);

    void UpdateOperationIds();
};

DEFINE_REFCOUNTED_TYPE(TClickHouseHandler)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy::NClickHouse
