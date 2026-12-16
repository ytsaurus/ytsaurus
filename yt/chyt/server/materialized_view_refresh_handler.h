#pragma once

#include "cypress_object_repository.h"

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/rpc/public.h>

#include <memory>

namespace NYT::NClickHouseServer::NMaterializedView {

////////////////////////////////////////////////////////////////////////////////

struct IMaterializedViewRefreshHandler
{
    virtual ~IMaterializedViewRefreshHandler() = default;

    virtual void Initialize(
        const NApi::NNative::IClientPtr& client,
        const NApi::ITransactionPtr& transaction,
        NObjectClient::TObjectId viewId,
        const TMaterializedViewConfiguration& config) const = 0;

    virtual void Execute(
        const TCypressObjectRepository::TMaterializedView& view,
        NObjectClient::TTransactionId leadershipTransactionId) = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TMaterializedViewRefreshHandlerFactory
{
public:
    TMaterializedViewRefreshHandlerFactory(
        THost* host,
        TMaterializedViewsConfigPtr config,
        NRpc::IChannelFactoryPtr channelFactory);
    ~TMaterializedViewRefreshHandlerFactory();

    void Initialize() const;

    std::unique_ptr<IMaterializedViewRefreshHandler> Create(EMaterializedViewSourceType sourceType) const;

private:
    struct TImpl;
    const std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer::NMaterializedView
