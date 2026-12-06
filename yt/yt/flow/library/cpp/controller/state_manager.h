#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/init_context.h>
#include <yt/yt/flow/library/cpp/common/state.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

class TStateManager
    : public TRefCounted
{
public:
    static constexpr TStringBuf PartitioningStateComputationId = "controller:partitioning";

    explicit TStateManager(TJobManagerStatePtr remoteState);

    IInitContextPtr CreateContext(const TComputationId& computationId, std::string prefix = "");

    //! Context for a resource controller. Its states share the computation-state namespace
    //! under a "resource:<id>" key; spec validation forbids colons in computation ids, so the
    //! key cannot collide with one.
    IInitContextPtr CreateResourceContext(const TResourceId& resourceId, std::string prefix = "");

    //! Context for pipeline-wide partitioning state. Its reserved computation id cannot collide
    //! with a user computation because spec validation forbids colons in computation ids.
    IInitContextPtr CreatePartitioningContext(std::string prefix = "");

    THashMap<TComputationId, NYson::TYsonString> GetUnclaimedLegacyPartitioningStates() const;

    TJobManagerStatePtr Sync(const THashMap<TComputationId, NYson::TYsonString>& legacySinkStates = {});

    IStateHolderPtr CreateState(const TComputationId& computationId, const std::string& name, std::function<IStateHolderPtr()> ctor);

private:
    const TJobManagerStatePtr RemoteState_;
    THashMap<TComputationId, THashMap<std::string, TWeakPtr<IStateHolder>>> States_;

    bool HasLegacyPartitioningStateHolder(const TComputationId& computationId) const;
};

using TStateManagerPtr = TIntrusivePtr<TStateManager>;

////////////////////////////////////////////////////////////////////////////////

class TMutableStateProvider
    : public IMutableStateProvider
{
public:
    explicit TMutableStateProvider(IStateHolderPtr state);

    IStateHolderPtr GetState() override;

private:
    const IStateHolderPtr State_;
};

using TMutableStateProviderPtr = TIntrusivePtr<TMutableStateProvider>;

////////////////////////////////////////////////////////////////////////////////

class TInitContext
    : public IInitContext
{
public:
    explicit TInitContext(
        TStateManagerPtr stateManager,
        TComputationId computationId,
        std::string prefix);

    IInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const std::string& GetPrefix() const override;

    TFuture<IMutableStateProviderPtr> CreateMutableStateProvider(std::function<IStateHolderPtr()> ctor) const override;

private:
    const TStateManagerPtr StateManager_;
    const TComputationId ComputationId_;
    const std::string Prefix_;
};

using TInitContextPtr = TIntrusivePtr<TInitContext>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
