#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/init_context.h>
#include <yt/yt/flow/library/cpp/common/state.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TStateManagerMock
    : public TRefCounted
{
public:
    TStateManagerMock() = default;

    bool Contains(const TStateName& name) const;
    NYson::TYsonString Get(const TStateName& name) const;

    std::optional<NYson::TYsonString> TryGet(const TStateName& name) const;

    void Set(const TStateName& name, const NYson::TYsonString& value);
    void Erase(const TStateName& name);

    THashMap<TStateName, NYson::TYsonString> GetStorage() const;
    void SetStorage(THashMap<TStateName, NYson::TYsonString>&& storage);

    IInitContextPtr CreateContext(TStateName prefix = "");

    void Sync();

    IStateHolderPtr CreateState(const TStateName& name, std::function<IStateHolderPtr()> ctor);

private:
    THashMap<TStateName, NYson::TYsonString> Storage_;
    THashMap<TStateName, TWeakPtr<IStateHolder>> States_;
};

DEFINE_REFCOUNTED_TYPE(TStateManagerMock);

////////////////////////////////////////////////////////////////////////////////

class TMutableStateProviderMock
    : public IMutableStateProvider
{
public:
    TMutableStateProviderMock(
        TStateManagerMockPtr storage,
        TStateName name,
        std::function<IStateHolderPtr()> ctor);
    IStateHolderPtr GetState() override;

private:
    const IStateHolderPtr State_;
};

DEFINE_REFCOUNTED_TYPE(TMutableStateProviderMock);

////////////////////////////////////////////////////////////////////////////////

class TInitContextMock
    : public IInitContext
{
public:
    explicit TInitContextMock(
        TStateManagerMockPtr storage,
        TStateName prefix);

    IInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const TStateName& GetPrefix() const override;

    TFuture<IMutableStateProviderPtr> CreateMutableStateProvider(std::function<IStateHolderPtr()> ctor) const override;

private:
    const TStateManagerMockPtr Storage_;
    const TStateName Prefix_;
};

DEFINE_REFCOUNTED_TYPE(TInitContextMock);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
