#pragma once

#include "public.h"

#include <yt/yql/plugin/plugin.h>

#include <yt/yt/ytlib/yql_plugin/yql_plugin_proxy.h>

#include <library/cpp/retry/retry.h>

#include <atomic>


namespace NYT::NYqlPlugin::NProcess {

////////////////////////////////////////////////////////////////////////////////

class TYqlExecutorProcess
    : public TRefCounted
    , public IYqlPlugin
{
public:
    TYqlExecutorProcess(
        int slotIndex,
        int dynamicConfigVersion,
        TYqlPluginProxy pluginProxy,
        TString unixSocketPath,
        TProcessBasePtr yqlPluginProcess,
        TFuture<void> processFinishFuture,
        TDuration runRequestTimeout);


    void Start() override;

    TClustersResult GetUsedClusters(
        TQueryId queryId,
        TUserContext userContext,
        TString queryText,
        NYson::TYsonString settings,
        std::vector<TQueryFile> files) override;

    TClustersResult GetClustersInfo(TQueryId queryId) override;

    TQueryResult Run(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        NYson::TYsonString credentials,
        TString queryText,
        NYson::TYsonString settings,
        std::vector<TQueryFile> files,
        int executeMode,
        NYqlClient::EQueryType queryType) override;

    TGetDeclaredParametersInfoResult GetDeclaredParametersInfo(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TString queryText,
        NYson::TYsonString settings,
        NYson::TYsonString credentials) override;

    TQueryResult GetProgress(TQueryId queryId, TProgressOptions progressOptions) override;

    TAbortResult Abort(TQueryId queryId) override;

    void OnDynamicConfigChanged(TYqlPluginDynamicConfigPtr config) override;

    void OnUdfMetaChanged(TUdfMetaPtr udfMeta) override;

    void RegisterQuery(TQueryId queryId, NYson::TYsonString settings) override;
    void UnregisterQuery(TQueryId queryId) override;

    //! Terminates the subprocess without waiting for graceful query cancellation.
    void Stop();
    void SubscribeOnFinish(TCallback<void (const TErrorOr<void>&)> callback);

    bool WaitReady();

    int DynamicConfigVersion() const;

    int SlotIndex() const;
    std::optional<TQueryId> ActiveQueryId() const;

private:
    int SlotIndex_;
    int DynamicConfigVersion_;
    TYqlPluginProxy PluginProxy_;
    TString UnixSocketPath_;
    TProcessBasePtr YqlPluginProcess_;
    TFuture<void> ProcessFinishFuture_;
    std::optional<TQueryId> ActiveQueryId_;
    TDuration RunRequestTimeout_;
    std::atomic<bool> StopRequested_ = false;
    YT_DECLARE_SPIN_LOCK(TSpinLock, ActiveQueryIdLock_);

    std::shared_ptr<IRetryPolicy<const std::exception&>> StartPluginRetryPolicy_ = IRetryPolicy<const std::exception&>::GetExponentialBackoffPolicy(
        /*retryClassFunction*/ [](const std::exception&) {
            return ERetryErrorClass::LongRetry;
        },
        /*minDelay*/ TDuration::Seconds(30),
        /*minLongRetryDelay*/ TDuration::Seconds(30),
        /*maxDelay*/ TDuration::Minutes(30),
        /*maxRetries*/ 10);

    template<typename T, typename R>
    T ToErrorResponse(const TFormatString<>& errorMessage, const TErrorOr<R>& response) const;

    void CheckReady();
    TAbortResult DoAbort(TQueryId queryId);
};

DECLARE_REFCOUNTED_CLASS(TYqlExecutorProcess)
DEFINE_REFCOUNTED_TYPE(TYqlExecutorProcess)

////////////////////////////////////////////////////////////////////////////////

} // NYT::NYqlPlugin::NProcess
