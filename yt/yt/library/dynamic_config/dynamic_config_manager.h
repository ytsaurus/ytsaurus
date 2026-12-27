#pragma once

#include "config.h"

#include <yt/yt/core/actions/signal.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <library/cpp/yt/system/atomic_object.h>
#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NDynamicConfig {

////////////////////////////////////////////////////////////////////////////////

//! Manages dynamic configuration of a server component
//! by pulling it periodically from masters.
/*!
 *  \note
 *  Thread affinity: any
 */
template <typename TConfig>
class TDynamicConfigManagerBase
    : public TRefCounted
{
public:
    using TConfigPtr = TIntrusivePtr<TConfig>;

public:
    // TODO(h0pless): Think about refactoring this in the following fashion:
    // 1. Rename BeforeConfigChanged to ValidateConfigChange;
    // 2. Rename AfterConfigChanged to ConfigChanged;
    // 3. Change BeforeConfigChanged signature to void(const TConfigPtr& /*newConfig*/);
    // 4. Split callbacks passed by SubscribeBeforeConfigChanged in two: Validate (with validation)
    //    and Apply (semantically noexcept).
    //! Fired right before the config is changed. Subscribers are expected to throw if the changes are invalid.
    //! However, it is not guaranteed that all subscribers are called in such case, which may lead to a partially applied config.
    DEFINE_SIGNAL(void(const TConfigPtr& /*oldConfig*/, const TConfigPtr& /*newConfig*/), BeforeConfigChanged);

    //! Fired right after the new config is applied. Subscribers must not throw.
    DEFINE_SIGNAL(void(const TConfigPtr& /*oldConfig*/), AfterConfigChanged);

public:
    // NB: Invoker must be serialized.
    TDynamicConfigManagerBase(
        TDynamicConfigManagerOptions options,
        TDynamicConfigManagerConfigPtr config,
        NApi::IClientPtr client,
        IInvokerPtr invoker,
        NYTree::INodePtr baseConfigNode = nullptr);

    explicit TDynamicConfigManagerBase(
        TConfigPtr staticConfig);

    //! Starts the dynamic config manager.
    void Start();

    //! Checks whether last config update contains any errors.
    bool HasErrors() const;

    //! Returns the list of last config update attempt errors.
    std::vector<TError> GetErrors() const;

    //! Returns orchid with config and last config update time.
    NYTree::IYPathServicePtr GetOrchidService() const;

    //! Returns |true| if dynamic config was loaded successfully
    //! at least once.
    bool IsConfigLoaded() const;

    //! Returns the current dynamic config as a node.
    NYTree::IMapNodePtr GetConfigNode() const;

    //! Returns the current dynamic config as a deserialized instance.
    TConfigPtr GetConfig() const;

    //! Returns the initial dynamic config as a deserialized instance.
    TConfigPtr GetInitialConfig() const;

    //! Returns a future that becomes set when dynamic config
    //! is loaded for the first time.
    TFuture<void> GetConfigLoadedFuture() const;

    //! Applies a saved effective config; returns false on failure.
    bool LoadConfigFromSnapshot(const NYTree::IMapNodePtr& configNode);

    //! Schedules dynamic config out of band.
    TFuture<void> ScheduleOutOfBandUpdate() const;

protected:
    //! Returns the list of instance tags.
    virtual std::vector<std::string> GetInstanceTags() const;

private:
    struct TConfigFetch
    {
        //! Null if absent.
        NYson::TYsonString Config;
        std::vector<std::string> InstanceTags;

        bool operator==(const TConfigFetch& other) const = default;
    };

    const TDynamicConfigManagerOptions Options_;
    const TDynamicConfigManagerConfigPtr Config_;

    const NApi::IClientPtr Client_;

    const IInvokerPtr Invoker_;
    const NYTree::INodePtr BaseConfigNode_;
    const NConcurrency::TPeriodicExecutorPtr UpdateExecutor_;

    const NLogging::TLogger Logger;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    TError UpdateError_;
    TError UnrecognizedOptionError_;
    NYTree::IMapNodePtr UnrecognizedOptions_;
    TInstant LastConfigUpdateTime_;
    TInstant LastConfigChangeTime_;
    NYTree::IMapNodePtr AppliedConfigNode_;
    TConfigPtr AppliedConfig_;
    TConfigPtr InitialConfig_;
    NYTree::IMapNodePtr LastAppliedConfigPatchNode_;

    std::vector<std::string> InstanceTags_;

    //! The fetch behind #AppliedConfigNode_.
    std::optional<TConfigFetch> LastProcessedFetch_;

    //! This promise becomes set when dynamic config was loaded
    //! for the first time.
    const TPromise<void> ConfigLoadedPromise_ = NewPromise<void>();

    void DoUpdateConfig();

    //! Returns |true| if config was actually updated.
    //! Throws on error.
    bool TryUpdateConfig();

    bool ApplyConfigNode(NYTree::IMapNodePtr configNode, NYTree::IMapNodePtr sourceConfigNode);

    void DoBuildOrchid(NYson::IYsonConsumer* consumer) const;

    //! Returns the list of last config update attempt errors when spinlock is already guarded.
    std::vector<TError> LockedGetErrors(const TGuard<TSpinLock>& guard) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicConfig

#define DYNAMIC_CONFIG_MANAGER_INL_H_
#include "dynamic_config_manager-inl.h"
#undef DYNAMIC_CONFIG_MANAGER_INL_H_
