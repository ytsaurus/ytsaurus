#pragma once

#include "key.h"
#include "public.h"
#include "state_provider.h"

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/ytree/public.h>

#include <util/generic/noncopyable.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class T>
class TStateHolder;

struct TExtractKeysOptions;

////////////////////////////////////////////////////////////////////////////////

//! Read-only, move-only, epoch-scoped view of a state. Returned by
//! #TJoinedStateKeyClient::GetState. Must not be stored past the current epoch:
//! the referenced state may be evicted at the epoch boundary.
template <class T>
class TConstStateAccessor
    : public TMoveOnly
{
public:
    TConstStateAccessor() = default;
    explicit TConstStateAccessor(TIntrusivePtr<TStateHolder<T>> state) noexcept;

    //! Dereferencing an uninitialized accessor throws via #EnsureState. An unreadable joiner key
    //! surfaces as such an accessor.
    const T& operator*() const;
    const T* operator->() const;
    const T* Get() const noexcept;

    bool IsEmpty() const;
    bool IsInitialized() const noexcept;
    TSystemTimestamp GetTimestamp() const;

protected:
    TIntrusivePtr<TStateHolder<T>> State_;

    TStateHolder<T>* EnsureState() const;
};

////////////////////////////////////////////////////////////////////////////////

//! Mutable counterpart of #TConstStateAccessor. Returned by #TMutableStateKeyClient
//! and #TMutableStateClient::GetAccessor. A #TStateAccessor is-a #TConstStateAccessor,
//! so it can be passed wherever a read-only accessor is expected.
template <class T>
class TStateAccessor
    : public TConstStateAccessor<T>
{
public:
    using TConstStateAccessor<T>::TConstStateAccessor;

    //! Not noexcept: see #TConstStateAccessor::operator*.
    T& operator*() const;
    T* operator->() const;
    T* Get() const noexcept;

    //! Writes Unix seconds in the state's configured timestamp format.
    void SetTimestamp(TSystemTimestamp timestamp);
    //! Writes |timestamp| only if it is later than #GetTimestamp() in Unix seconds.
    void AdvanceTimestamp(TSystemTimestamp timestamp);
    void Clear();
};

////////////////////////////////////////////////////////////////////////////////

//! Persistent typed handle over an R/W state. Survives epoch boundaries — always
//! resolves (via #IMutableStateProvider) to the current live state.
template <class T>
class TMutableStateClient
{
public:
    TMutableStateClient() = default;
    explicit TMutableStateClient(IMutableStateProviderPtr provider);

    T& operator*() noexcept;
    const T& operator*() const noexcept;
    T* operator->() noexcept;
    const T* operator->() const noexcept;

    T* Get() noexcept;
    const T* Get() const noexcept;

    void Clear();
    bool IsEmpty() const;
    bool IsInitialized() const noexcept;

    //! Epoch-scoped view over the same state, suitable for passing to helpers.
    TStateAccessor<T> GetAccessor() const;

private:
    IMutableStateProviderPtr Provider_;

    TIntrusivePtr<TStateHolder<T>> ResolveState() const;
};

////////////////////////////////////////////////////////////////////////////////

struct TMutableStateKeyClientOptions
{
    //! Preload input keys before processing. If false, await a successful #PreloadKeyStates()
    //! before reading those keys with #GetState().
    bool AutoPreload = true;
};

////////////////////////////////////////////////////////////////////////////////

//! Persistent typed key-indexed handle over an R/W state. Backed (via
//! #IMutableStateKeyProvider) by either the internal job-side store or an
//! external state manager. #GetState() hands out an epoch-scoped #TStateAccessor.
template <class T>
class TMutableStateKeyClient
{
public:
    TMutableStateKeyClient() = default;
    explicit TMutableStateKeyClient(IMutableStateKeyProviderPtr provider);

    TStateAccessor<T> GetState(const TKey& key) const;
    TStateAccessor<T> GetState(const TInputMessageConstPtr& message) const;
    TStateAccessor<T> GetState(const TInputTimerConstPtr& timer) const;
    //! Preloads the keys of |inputContext|, optionally only those of the selected entity kinds
    //! (e.g. ``{.Visits = false}``). Preloading is incremental within an epoch.
    //! Wait for each preload to finish before starting another on this client.
    TFuture<void> PreloadKeyStates(const THashSet<TKey>& keys) const;
    TFuture<void> PreloadKeyStates(const IInputContextPtr& inputContext) const;
    TFuture<void> PreloadKeyStates(const IInputContextPtr& inputContext, const TExtractKeysOptions& options) const;
    //! Stages the deletion of |key|'s state without loading it; see
    //! #IMutableStateKeyProvider::EraseKeyState().
    void EraseState(const TKey& key) const;
    NTableClient::TTableSchemaPtr GetKeySchema() const;
    bool IsInitialized() const noexcept;

private:
    IMutableStateKeyProviderPtr Provider_;

    void EnsureProvider() const;
};

////////////////////////////////////////////////////////////////////////////////

//! Persistent typed key-indexed handle over an R/O state. Backed (via
//! #IJoinedStateKeyProvider) by an external state joiner; resolves a key from a
//! message/timer here in the client. #GetState() hands out a #TConstStateAccessor.
template <class T>
class TJoinedStateKeyClient
{
public:
    TJoinedStateKeyClient() = default;

    //! Direct construction with |T| = void supports #ExtractKeys() and #ResolveKey()
    //! without binding a payload type. #InitExternalStateClient() requires the actual type.
    explicit TJoinedStateKeyClient(IJoinedStateKeyProviderPtr provider);

    TConstStateAccessor<T> GetState(const TKey& key) const;
    TConstStateAccessor<T> GetState(const TInputMessageConstPtr& message) const;
    TConstStateAccessor<T> GetState(const TInputTimerConstPtr& timer) const;

    //! Resolves the joined-state lookup key using the provider's key schema override.
    TKey ResolveKey(const TInputMessageConstPtr& message) const;
    TKey ResolveKey(const TInputTimerConstPtr& timer) const;

    //! The lookup keys |inputContext| implies for this joiner; #PreloadKeyStates() loads exactly
    //! these. For visitor-driven joiners the framework preloads visit keys only.
    THashSet<TKey> ExtractKeys(const IInputContextPtr& inputContext) const;

    TFuture<void> PreloadKeyStates(const THashSet<TKey>& keys) const;
    TFuture<void> PreloadKeyStates(const IInputContextPtr& inputContext) const;
    NTableClient::TTableSchemaPtr GetKeySchema() const;
    bool IsInitialized() const noexcept;

private:
    IJoinedStateKeyProviderPtr Provider_;

    void EnsureProvider() const;
    void EnsureKeyProviderStream(const TStreamId& streamId) const;
};

////////////////////////////////////////////////////////////////////////////////

template <class T>
void Serialize(const TMutableStateClient<T>& client, NYson::IYsonConsumer* consumer);

template <class T>
void Serialize(const TMutableStateClient<T>& client, NYTree::INodePtr node);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

#define STATE_CLIENT_INL_H_
#include "state_client-inl.h"
#undef STATE_CLIENT_INL_H_
