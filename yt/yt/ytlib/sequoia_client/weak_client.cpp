#include "weak_client.h"

#include "client.h"
#include "connection.h"
#include "private.h"

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/rpc/authentication_identity.h>

#include <library/cpp/yt/system/atomic_object.h>

namespace NYT::NSequoiaClient {

////////////////////////////////////////////////////////////////////////////////

namespace {

class TWeakSequoiaClient
    : public ISequoiaClient
{
public:
    TWeakSequoiaClient(
        ISequoiaConnectionPtr connection,
        NRpc::TAuthenticationIdentity authenticationIdentity,
        TDuration expirationTimeout)
        : Connection_(std::move(connection))
        , AuthenticationIdentity_(std::move(authenticationIdentity))
        , ExpirationTimeout_(expirationTimeout)
        , ReconfiguredCallback_(BIND_NO_PROPAGATE(&TWeakSequoiaClient::OnReconfigured, MakeWeak(this)))
    { }

    void InitializeRefCounted()
    {
        Connection_->SubscribeOnReconfigured(ReconfiguredCallback_);
    }

    ~TWeakSequoiaClient()
    {
        Connection_->UnsubscribeOnReconfigured(ReconfiguredCallback_);
    }

    #define DELEGATE_ASYNC_METHOD(resultType, method, signature, args) \
        TFuture<resultType> method signature override \
        { \
            try { \
                return GetImpl()->method args; \
            } catch (const std::exception& ex) { \
                return MakeFuture<resultType>(TError(ex)); \
            } \
        }

    DELEGATE_ASYNC_METHOD(NApi::TUnversionedLookupRowsResult, LookupRows, (
        ESequoiaTable table,
        TSharedRange<NTableClient::TLegacyKey> keys,
        const NTableClient::TColumnFilter& columnFilter,
        NTransactionClient::TTimestamp timestamp),
        (table, std::move(keys), columnFilter, timestamp))

    DELEGATE_ASYNC_METHOD(NApi::TSelectRowsResult, SelectRows, (
        ESequoiaTable table,
        const TSelectRowsQuery& query,
        NTransactionClient::TTimestamp timestamp),
        (table, query, timestamp))

    DELEGATE_ASYNC_METHOD(NApi::TSelectRowsResult, SelectRows, (
        const TSequoiaTablePathDescriptor& descriptor,
        const TSelectRowsQuery& query,
        NTransactionClient::TTimestamp timestamp),
        (descriptor, query, timestamp))

    DELEGATE_ASYNC_METHOD(void, TrimTable, (
        const TSequoiaTablePathDescriptor& descriptor,
        int tabletIndex,
        i64 trimmedRowCount),
        (descriptor, tabletIndex, trimmedRowCount))

    DELEGATE_ASYNC_METHOD(ISequoiaTransactionPtr, StartTransaction, (
        ESequoiaTransactionType type,
        const NApi::TTransactionStartOptions& options,
        const TSequoiaTransactionOptions& sequoiaTransactionOptions),
        (type, options, sequoiaTransactionOptions))

    #undef DELEGATE_ASYNC_METHOD

    NApi::NNative::IClientPtr GetAuthenticatedLocalClient() const override
    {
        return GetImpl()->GetAuthenticatedLocalClient();
    }

    NRpc::TAuthenticationIdentity GetAuthenticationIdentity() const override
    {
        return AuthenticationIdentity_;
    }

    const NLogging::TLogger& GetLogger() const override
    {
        return SequoiaClientLogger();
    }

    DEFINE_SIGNAL_OVERRIDE(void(), Invalidated);

private:
    const ISequoiaConnectionPtr Connection_;
    const NRpc::TAuthenticationIdentity AuthenticationIdentity_;
    const TDuration ExpirationTimeout_;
    const TCallback<void(const NApi::NNative::TSequoiaConnectionConfigPtr&)> ReconfiguredCallback_;

    struct TState
    {
        ISequoiaClientPtr Impl;
        TInstant Deadline;
        ui64 Generation = 0;

        bool operator==(const TState&) const = default;
    };

    mutable TAtomicObject<TState> State_;

    ISequoiaClientPtr GetImpl() const
    {
        auto oldState = State_.Load();
        while (!oldState.Impl || TInstant::Now() >= oldState.Deadline) {
            TState newState{
                .Impl = Connection_->CreateClient(AuthenticationIdentity_),
                .Deadline = TInstant::Now() + ExpirationTimeout_,
                .Generation = oldState.Generation + 1,
            };
            if (!State_.CompareExchange(oldState, newState)) {
                continue;
            }

            newState.Impl->SubscribeInvalidated(BIND_NO_PROPAGATE(
                &TWeakSequoiaClient::OnInvalidated,
                MakeWeak(this),
                newState.Generation));
            NConcurrency::TDelayedExecutor::Submit(
                BIND_NO_PROPAGATE(&TWeakSequoiaClient::OnExpired, MakeWeak(this), newState.Generation),
                newState.Deadline);
            return newState.Impl;
        }
        return oldState.Impl;
    }

    void OnReconfigured(const NApi::NNative::TSequoiaConnectionConfigPtr& /*config*/)
    {
        State_.Transform([] (TState& state) {
            ++state.Generation;
            return std::exchange(state.Impl, {});
        });
    }

    void OnExpired(ui64 generation) const
    {
        Expire(generation);
    }

    void OnInvalidated(ui64 generation) const
    {
        if (Expire(generation)) {
            Invalidated_.Fire();
        }
    }

    bool Expire(ui64 generation) const
    {
        auto oldState = State_.Load();
        TState newState{.Generation = generation + 1};
        return oldState.Generation == generation &&
            oldState.Impl &&
            State_.CompareExchange(oldState, newState);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ISequoiaClientPtr CreateWeakSequoiaClient(
    ISequoiaConnectionPtr connection,
    NRpc::TAuthenticationIdentity authenticationIdentity,
    TDuration expirationTimeout)
{
    return New<TWeakSequoiaClient>(
        std::move(connection),
        std::move(authenticationIdentity),
        expirationTimeout);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaClient
