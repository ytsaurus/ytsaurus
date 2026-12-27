#include "chaos_cache_part_bootstrap.h"

#include "config.h"
#include "dynamic_config_manager.h"
#include "part_bootstrap_detail.h"
#include "private.h"

#include <yt/yt/server/lib/chaos_cache/chaos_cache.h>
#include <yt/yt/server/lib/chaos_cache/chaos_cache_service.h>
#include <yt/yt/server/lib/chaos_cache/config.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/chaos_client/config.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/rpc/server.h>

namespace NYT::NMasterCache {

using namespace NApi;
using namespace NChaosCache;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TChaosCachePartBootstrap
    : public TPartBootstrapBase
{
public:
    explicit TChaosCachePartBootstrap(IBootstrap* bootstrap)
        : TPartBootstrapBase(bootstrap)
        , WorkerPool_(CreateThreadPool(
            GetConfig()->ChaosCache->WorkerThreadCount,
            "ChaosCache"))
    { }

    void Initialize() override
    {
        auto client = GetConnection()->CreateNativeClient(
            NNative::TClientOptions::FromUser(NSecurityClient::RootUserName));

        ChaosCache_ = New<TChaosCache>(
            GetConfig()->ChaosCache,
            MasterCacheProfiler().WithPrefix("/chaos_cache"),
            MasterCacheLogger());

        ChaosCacheService_ = CreateChaosCacheService(
            GetConfig()->ChaosCache,
            WorkerPool_->GetInvoker(),
            client,
            ChaosCache_,
            GetNativeAuthenticator(),
            MasterCacheProfiler().WithPrefix("/chaos_cache"),
            MasterCacheLogger());

        GetRpcServer()->RegisterService(ChaosCacheService_);

        GetDynamicConfigManger()->SubscribeBeforeConfigChanged(
            BIND_NO_PROPAGATE(&TChaosCachePartBootstrap::OnDynamicConfigChanged, Unretained(this)));
    }

private:
    const NConcurrency::IThreadPoolPtr WorkerPool_;

    TChaosCachePtr ChaosCache_;
    IChaosCacheServicePtr ChaosCacheService_;

    void OnDynamicConfigChanged(
        const TMasterCacheDynamicConfigPtr& /*oldConfig*/,
        const TMasterCacheDynamicConfigPtr& newConfig)
    {
        ChaosCacheService_->Reconfigure(
            GetConfig()->ChaosCache->ChaosLeasePingsBatcher->ApplyDynamic(
                newConfig->ChaosCache->ChaosLeasePingsBatcher));
    }
};

////////////////////////////////////////////////////////////////////////////////

IPartBootstrapPtr CreateChaosCachePartBootstrap(IBootstrap* bootstrap)
{
    return New<TChaosCachePartBootstrap>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NMasterCache
