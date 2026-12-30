#ifndef DYNAMIC_CONFIG_MANAGER_INL_H_
#error "Direct inclusion of this file is not allowed, include dynamic_config_manager.h"
// For the sake of sane code completion.
#include "dynamic_config_manager.h"
#endif

#include "config.h"
#include "private.h"

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/arithmetic_formula.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_service.h>

namespace NYT::NDynamicConfig {

////////////////////////////////////////////////////////////////////////////////

template <typename TConfig>
TDynamicConfigManagerBase<TConfig>::TDynamicConfigManagerBase(
    TDynamicConfigManagerOptions options,
    TDynamicConfigManagerConfigPtr config,
    NApi::IClientPtr client,
    IInvokerPtr invoker,
    NYTree::INodePtr baseConfigNode)
    : Options_(std::move(options))
    , Config_(std::move(config))
    , Client_(std::move(client))
    , Invoker_(std::move(invoker))
    , BaseConfigNode_(baseConfigNode
        ? baseConfigNode
        : NYTree::GetEphemeralNodeFactory()->CreateMap())
    , UpdateExecutor_(New<NConcurrency::TPeriodicExecutor>(
        Invoker_,
        BIND(&TDynamicConfigManagerBase<TConfig>::DoUpdateConfig, MakeWeak(this)),
        Config_->UpdatePeriod))
    , Logger(DynamicConfigLogger().WithTag("DynamicConfigManagerName", Options_.Name))
    , AppliedConfigNode_(BaseConfigNode_->AsMap())
{
    AppliedConfig_ = New<TConfig>();
    AppliedConfig_->Load(BaseConfigNode_);
    AppliedConfig_->Postprocess();

    InitialConfig_ = AppliedConfig_;

    auto now = TInstant::Now();
    LastConfigUpdateTime_ = now;
    LastConfigChangeTime_ = now;
}

template <typename TConfig>
TDynamicConfigManagerBase<TConfig>::TDynamicConfigManagerBase(
    TDynamicConfigManagerBase::TConfigPtr staticConfig)
    : AppliedConfigNode_(ConvertTo<NYTree::IMapNodePtr>(staticConfig))
    , AppliedConfig_(staticConfig)
{
    ConfigLoadedPromise_.TrySet();
}

template <typename TConfig>
void TDynamicConfigManagerBase<TConfig>::Start()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_TLOG_DEBUG("Starting dynamic config manager")
        .With("ConfigPath", Options_.ConfigPath)
        .With("UpdatePeriod", Config_->UpdatePeriod);

    UpdateExecutor_->Start();
}

template <typename TConfig>
bool TDynamicConfigManagerBase<TConfig>::HasErrors() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return !UpdateError_.IsOK() || !UnrecognizedOptionError_.IsOK();
}

template <typename TConfig>
std::vector<TError> TDynamicConfigManagerBase<TConfig>::GetErrors() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return LockedGetErrors(guard);
}

template <typename TConfig>
std::vector<TError> TDynamicConfigManagerBase<TConfig>::LockedGetErrors(const TGuard<TSpinLock>& /*guard*/) const
{
    std::vector<TError> errors;
    if (!UpdateError_.IsOK()) {
        errors.push_back(UpdateError_);
    }
    if (!UnrecognizedOptionError_.IsOK()) {
        errors.push_back(UnrecognizedOptionError_);
    }

    return errors;
}

template <typename TConfig>
NYTree::IYPathServicePtr TDynamicConfigManagerBase<TConfig>::GetOrchidService() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto producer = BIND_NO_PROPAGATE(&TDynamicConfigManagerBase<TConfig>::DoBuildOrchid, MakeStrong(this));
    return NYTree::IYPathService::FromProducer(producer);
}

template <typename TConfig>
bool TDynamicConfigManagerBase<TConfig>::IsConfigLoaded() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ConfigLoadedPromise_.IsSet();
}

template <typename TConfig>
NYTree::IMapNodePtr TDynamicConfigManagerBase<TConfig>::GetConfigNode() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return AppliedConfigNode_;
}

template <typename TConfig>
auto TDynamicConfigManagerBase<TConfig>::GetConfig() const -> TConfigPtr
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);
    return AppliedConfig_;
}

template <typename TConfig>
auto TDynamicConfigManagerBase<TConfig>::GetInitialConfig() const -> TConfigPtr
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return InitialConfig_;
}

template <typename TConfig>
TFuture<void> TDynamicConfigManagerBase<TConfig>::GetConfigLoadedFuture() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ConfigLoadedPromise_.ToFuture();
}

template <typename TConfig>
bool TDynamicConfigManagerBase<TConfig>::LoadConfigFromSnapshot(const NYTree::IMapNodePtr& configNode)
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    try {
        LastProcessedFetch_.reset();
        ApplyConfigNode(configNode, configNode);
        ConfigLoadedPromise_.TrySet();
        return true;
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to apply dynamic config from snapshot")
            .With(ex);
        return false;
    }
}

template <typename TConfig>
std::vector<std::string> TDynamicConfigManagerBase<TConfig>::GetInstanceTags() const
{
    YT_UNIMPLEMENTED();
}

template <typename TConfig>
void TDynamicConfigManagerBase<TConfig>::DoUpdateConfig()
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    YT_TLOG_DEBUG("Updating dynamic config");

    TError error;
    try {
        if (TryUpdateConfig()) {
            YT_TLOG_INFO("Successfully updated dynamic config");
        } else {
            YT_TLOG_DEBUG("Dynamic config was not updated");
        }
        ConfigLoadedPromise_.TrySet();
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to update dynamic config")
            .With(ex);
        error = ex;
    }

    {
        auto guard = Guard(SpinLock_);
        std::swap(UpdateError_, error);
        LastConfigUpdateTime_ = TInstant::Now();
    }
}

template <typename TConfig>
bool TDynamicConfigManagerBase<TConfig>::TryUpdateConfig()
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    YT_TLOG_DEBUG("Trying to update dynamic config");

    NApi::TGetNodeOptions getOptions;
    getOptions.ReadFrom = Options_.ReadFrom;
    getOptions.SuppressTransactionCoordinatorSync = Options_.SuppressTransactionCoordinatorSync;
    auto configOrError = NConcurrency::WaitFor(Client_->GetNode(Options_.ConfigPath, getOptions));

    auto fetch = TConfigFetch{
        .Config = configOrError.IsOK() ? configOrError.Value() : NYson::TYsonString(),
        .InstanceTags = Options_.ConfigIsTagged ? GetInstanceTags() : std::vector<std::string>(),
    };
    // The applied config depends only on the fetched config and tags.
    if (configOrError.IsOK() && LastProcessedFetch_ == fetch) {
        return false;
    }

    NYTree::IMapNodePtr matchedConfigNode;
    NYTree::IMapNodePtr configNode;
    if (configOrError.IsOK()) {
        configNode = NYTree::ConvertTo<NYTree::IMapNodePtr>(configOrError.Value());

        if (Options_.ConfigIsTagged) {
            const auto& instanceTags = fetch.InstanceTags;
            if (instanceTags != InstanceTags_) {
                YT_TLOG_INFO("Instance tags list has changed")
                    .With("OldTagList", InstanceTags_)
                    .With("NewTagList", instanceTags);
                InstanceTags_ = instanceTags;
            }

            auto configs = configNode->GetChildren();

            std::string matchingConfigFilter;
            for (const auto& [configFilter, configNode] : configs) {
                if (configNode->GetType() != NYTree::ENodeType::Map) {
                    THROW_ERROR_EXCEPTION(
                        NDynamicConfig::EErrorCode::InvalidDynamicConfig,
                        "Dynamic config child %Qv has invalid type: expected %Qlv, actual %Qlv",
                        configFilter,
                        NYTree::ENodeType::Map,
                        configNode->GetType())
                        .With("dynamic_config_name", Options_.Name);
                }

                auto configMapNode = configNode->AsMap();

                if (MakeBooleanFormula(configFilter).IsSatisfiedBy(InstanceTags_)) {
                    if (matchedConfigNode) {
                        THROW_ERROR_EXCEPTION(NDynamicConfig::EErrorCode::DuplicateMatchingDynamicConfigs,
                            "Found duplicate matching dynamic config")
                            .With("dynamic_config_name", Options_.Name)
                            .With("first_config_filter", matchingConfigFilter)
                            .With("second_config_filter", configFilter);
                    }

                    YT_TLOG_DEBUG("Found matching dynamic config")
                        .With("ConfigFilter", configFilter);

                    matchedConfigNode = configMapNode;
                    matchingConfigFilter = configFilter;
                }
            }
        } else {
            matchedConfigNode = configNode;
        }
    } else {
        if (configOrError.FindMatching(NYTree::EErrorCode::ResolveError) && Config_->IgnoreConfigAbsence) {
            YT_TLOG_INFO("Dynamic config node does not exist")
                .With("ConfigPath", Options_.ConfigPath);
        } else {
            THROW_ERROR_EXCEPTION(
                NDynamicConfig::EErrorCode::FailedToFetchDynamicConfig,
                "Failed to fetch dynamic config from Cypress")
                .With("config_name", Options_.Name)
                .With(configOrError);
        }
    }

    if (!matchedConfigNode) {
        if (Config_->IgnoreConfigAbsence) {
            YT_TLOG_DEBUG("No suitable dynamic config was found, using empty one");
            matchedConfigNode = NYTree::GetEphemeralNodeFactory()->CreateMap();
        } else {
            THROW_ERROR_EXCEPTION(NDynamicConfig::EErrorCode::NoSuitableDynamicConfig,
                "No suitable dynamic config was found")
                .With("dynamic_config_name", Options_.Name);
        }
    }

    matchedConfigNode = PatchNode(BaseConfigNode_, matchedConfigNode)->AsMap();
    auto changed = ApplyConfigNode(matchedConfigNode, configNode);
    LastProcessedFetch_ = std::move(fetch);
    return changed;
}

template <typename TConfig>
bool TDynamicConfigManagerBase<TConfig>::ApplyConfigNode(
    NYTree::IMapNodePtr configNode,
    NYTree::IMapNodePtr sourceConfigNode)
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    if (AreNodesEqual(configNode, AppliedConfigNode_)) {
        auto guard = Guard(SpinLock_);
        std::swap(LastAppliedConfigPatchNode_, sourceConfigNode);
        return false;
    }

    auto newConfig = New<TConfig>();
    newConfig->SetUnrecognizedStrategy(NYTree::EUnrecognizedStrategy::KeepRecursive);
    try {
        newConfig->Load(configNode);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION(
            NDynamicConfig::EErrorCode::InvalidDynamicConfig,
            "Invalid dynamic config")
            .With("dynamic_config_name", Options_.Name)
            .With(ex);
    }

    auto unrecognizedOptions = newConfig->GetRecursiveUnrecognized();

    TError unrecognizedOptionsError;
    if (unrecognizedOptions && unrecognizedOptions->GetChildCount() > 0 && Config_->EnableUnrecognizedOptionsAlert) {
        unrecognizedOptionsError = TError(NDynamicConfig::EErrorCode::UnrecognizedDynamicConfigOption,
            "Found unrecognized options in dynamic config %Qv",
            Options_.Name)
            .With("unrecognized_options", ConvertToYsonString(unrecognizedOptions, NYson::EYsonFormat::Text));
        YT_TLOG_WARNING("Found unrecognized options in dynamic config")
            .With(unrecognizedOptionsError);
    }

    {
        auto guard = Guard(SpinLock_);
        std::swap(UnrecognizedOptions_, unrecognizedOptions);
        std::swap(UnrecognizedOptionError_, unrecognizedOptionsError);
    }

    // NB: The handler could raise an exception.
    // The config must only be considered applied _after_ a successful call.
    BeforeConfigChanged_.Fire(AppliedConfig_, newConfig);

    {
        auto guard = Guard(SpinLock_);
        std::swap(AppliedConfigNode_, configNode);
        std::swap(AppliedConfig_, newConfig);
        std::swap(LastAppliedConfigPatchNode_, sourceConfigNode);
        LastConfigChangeTime_ = TInstant::Now();
    }

    try {
        AfterConfigChanged_.Fire(newConfig);
    } catch (const std::exception& ex) {
        YT_TLOG_ALERT_AND_THROW("An exception was thrown during dynamic config application")
            .With(ex);
    }

    return true;
}

template <typename TConfig>
void TDynamicConfigManagerBase<TConfig>::DoBuildOrchid(NYson::IYsonConsumer* consumer) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    NYTree::INodePtr configNode;
    TConfigPtr config;
    NYTree::IMapNodePtr cypressConfig;
    TInstant lastConfigUpdateTime;
    TInstant lastConfigChangeTime;
    std::vector<TError> errors;
    NYTree::IMapNodePtr unrecognizedOptions;

    {
        auto guard = Guard(SpinLock_);
        configNode = AppliedConfigNode_;
        config = AppliedConfig_;
        cypressConfig = LastAppliedConfigPatchNode_;
        lastConfigUpdateTime = LastConfigUpdateTime_;
        lastConfigChangeTime = LastConfigChangeTime_;
        unrecognizedOptions = UnrecognizedOptions_;
        errors = LockedGetErrors(guard);
    }

    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .DoIf(static_cast<bool>(configNode), [&] (auto fluent) {
                fluent.Item("applied_config").Value(configNode);
            })
            .DoIf(static_cast<bool>(config), [&] (auto fluent) {
                fluent.Item("effective_config").Value(config);
            })
            .DoIf(static_cast<bool>(cypressConfig), [&] (auto fluent) {
                fluent.Item("raw_config_patch").Value(cypressConfig);
            })
            .Item("last_config_update_time").Value(lastConfigUpdateTime)
            .Item("last_config_change_time").Value(lastConfigChangeTime)
            .Item("errors").Value(errors)
            .OptionalItem("unrecognized_options", unrecognizedOptions)
        .EndMap();
}

template <typename TConfig>
TFuture<void> TDynamicConfigManagerBase<TConfig>::ScheduleOutOfBandUpdate() const
{
    auto event = UpdateExecutor_->GetExecutedEvent();
    UpdateExecutor_->ScheduleOutOfBand();

    YT_TLOG_INFO("Scheduled dynamic config update out of band");

    return event;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicConfig
