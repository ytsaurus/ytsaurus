#include "client_cache.h"

#include "client.h"
#include "connection.h"

#include <yt/yt/core/misc/sync_cache.h>

#include <yt/yt/core/rpc/authentication_identity.h>

namespace NYT::NSequoiaClient {

////////////////////////////////////////////////////////////////////////////////

namespace {

class TCachedSequoiaClient
    : public TSyncCacheValueBase<NRpc::TAuthenticationIdentity, TCachedSequoiaClient>
{
public:
    TCachedSequoiaClient(
        const NRpc::TAuthenticationIdentity& identity,
        ISequoiaClientPtr client)
        : TSyncCacheValueBase(identity)
        , Client_(std::move(client))
    { }

    ~TCachedSequoiaClient()
    {
        if (InvalidatedCallback_) {
            Client_->UnsubscribeInvalidated(InvalidatedCallback_);
        }
    }

    const ISequoiaClientPtr& GetClient() const
    {
        return Client_;
    }

    void SubscribeInvalidated(TCallback<void()> callback)
    {
        InvalidatedCallback_ = std::move(callback);
        Client_->SubscribeInvalidated(InvalidatedCallback_);
    }

private:
    const ISequoiaClientPtr Client_;
    TCallback<void()> InvalidatedCallback_;
};

////////////////////////////////////////////////////////////////////////////////

class TSequoiaClientCache
    : public ISequoiaClientCache
    , public TSyncSlruCacheBase<NRpc::TAuthenticationIdentity, TCachedSequoiaClient>
{
public:
    TSequoiaClientCache(
        TSlruCacheConfigPtr config,
        ISequoiaConnectionPtr connection)
        : TSyncSlruCacheBase(std::move(config))
        , Connection_(std::move(connection))
    { }

    ISequoiaClientPtr Get(const NRpc::TAuthenticationIdentity& identity) override
    {
        if (auto entry = Find(identity)) {
            return entry->GetClient();
        }

        auto cachedClient = New<TCachedSequoiaClient>(identity, Connection_->CreateClient(identity));
        TIntrusivePtr<TCachedSequoiaClient> existingValue;
        if (!TryInsert(cachedClient, &existingValue)) {
            return existingValue->GetClient();
        }

        cachedClient->SubscribeInvalidated(BIND_NO_PROPAGATE([
            weakCache = MakeWeak(this),
            weakEntry = MakeWeak(cachedClient)
        ] {
            auto cache = weakCache.Lock();
            auto entry = weakEntry.Lock();
            if (cache && entry) {
                cache->TryRemove(entry);
            }
        }));

        return cachedClient->GetClient();
    }

private:
    const ISequoiaConnectionPtr Connection_;
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ISequoiaClientCachePtr CreateSequoiaClientCache(
    TSlruCacheConfigPtr config,
    ISequoiaConnectionPtr connection)
{
    return New<TSequoiaClientCache>(std::move(config), std::move(connection));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaClient
