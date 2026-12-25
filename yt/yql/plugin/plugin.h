#pragma once

#include "public.h"

#include <yt/yt/ytlib/yql_client/public.h>

#include <yt/yt/core/ytree/helpers.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/logger/log.h>

#include <library/cpp/yt/string/guid.h>

#include <library/cpp/yt/yson_string/string.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

namespace NYT::NYqlPlugin {

////////////////////////////////////////////////////////////////////////////////

using TQueryId = TGuid;

//! Applicable for native and process plugins.
struct TYqlNativePluginOptions
{
    NYson::TYsonString SingletonsConfig;
    NYson::TYsonString GatewayConfig;
    NYson::TYsonString DqGatewayConfig;
    NYson::TYsonString YtflowGatewayConfig;
    NYson::TYsonString PqGatewayConfig;
    NYson::TYsonString SolomonGatewayConfig;
    NYson::TYsonString DqManagerConfig;
    NYson::TYsonString FileStorageConfig;
    NYson::TYsonString TvmConfig;
    NYson::TYsonString YtAccessProviderConfig;
    NYson::TYsonString YtTokenResolverConfig;
    NYson::TYsonString OperationAttributes;
    NYson::TYsonString Libraries;

    NYson::TYsonString InitialDynamicConfig;

    TString YTTokenPath;

    THolder<TLogBackend> LogBackend;

    NProfiling::TProfiler DqProfiler;

    bool StartDqManager;
    bool EnableClique = false;
};

//! Applicable only for qtworker plugin.
struct TYqlQTWorkerPluginOptions
    : public TYqlNativePluginOptions
{
    THolder<TLogBackend> QtWorkerLogBackend;
    int QtWorkerInspectorPort = 32391;
    TString GatewaysConfigPath;
    bool EnableGetUsedClusters = true;
};

struct TQueryResult
{
    std::optional<TString> YsonResult;
    std::optional<TString> Plan;
    std::optional<TString> Statistics;
    std::optional<TString> Progress;
    std::optional<bool> ProgressTruncated;
    std::optional<TString> TaskInfo;
    std::optional<TString> Ast;

    std::optional<ui32> MainRevision;
    std::optional<ui32> ProgressRevision;

    //! YSON representation of a YT error.
    std::optional<TString> YsonError;

    //! YSON representation of a YT error containing all query issues, including all warnings.
    std::optional<TString> YsonIssues;
};

struct TClustersResult
{
    std::vector<std::pair<TString, TString>> Clusters;
    std::optional<TString> DefaultCluster;

    //! YSON representation of a YT error.
    std::optional<TString> YsonError;
};

enum EQueryFileContentType
{
    RawInlineData,
    Url,
};

struct TQueryFile
{
    TStringBuf Name;
    TStringBuf Content;
    EQueryFileContentType Type;
};

struct TAbortResult
{
    //! YSON representation of a YT error.
    std::optional<TString> YsonError;
};

struct TGetDeclaredParametersInfoResult
{
    std::optional<TString> YsonParameters;
};

struct TProgressOptions
{
    std::optional<ui32> MainRevision;
    std::optional<ui32> ProgressRevision;
};

struct TUserContext
{
    TString User;
    std::vector<TString> Groups;
    std::vector<TString> Tags;
    NYTree::IAttributeDictionaryPtr Attributes = NYTree::CreateEphemeralAttributes();

    bool IsExternal() const;
    bool IsRobot() const;
    bool IsAgent() const;
    std::optional<TString> GetAgentOwner() const;
};

//! This interface encapsulates YT <-> YQL integration.
/*!
*  \note Thread affinity: any
*/
struct IYqlPlugin
{
    virtual void Start() = 0;

    virtual TClustersResult GetUsedClusters(
        TQueryId queryId,
        TUserContext userContext,
        TString queryText,
        NYson::TYsonString settings,
        std::vector<TQueryFile> files) = 0;

    //! Returns all clusters configured for the query, and the query's default cluster.
    virtual TClustersResult GetClustersInfo(TQueryId queryId) = 0;

    virtual TQueryResult Run(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        NYson::TYsonString credentials,
        TString queryText,
        NYson::TYsonString settings,
        std::vector<TQueryFile> files,
        int executeMode,
        NYqlClient::EQueryType queryType) = 0;

    virtual TQueryResult GetProgress(TQueryId queryId, TProgressOptions progressOptions) = 0;

    virtual TAbortResult Abort(TQueryId queryId) = 0;

    virtual void OnDynamicConfigChanged(TYqlPluginDynamicConfigPtr config) = 0;

    virtual void OnUdfMetaChanged(TUdfMetaPtr udfMeta) = 0;

    virtual TGetDeclaredParametersInfoResult GetDeclaredParametersInfo(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TString queryText,
        NYson::TYsonString settings,
        NYson::TYsonString credentials) = 0;

    virtual NYTree::IMapNodePtr GetOrchidNode() const;

    //! Returns false if the plugin cannot execute queries right now,
    //! e.g. there are no healthy workers to offload queries to.
    virtual bool IsReady() const;

    virtual void RegisterQuery(TQueryId queryId, NYson::TYsonString settings) = 0;
    virtual void UnregisterQuery(TQueryId queryId) = 0;

    virtual ~IYqlPlugin() = default;
};

////////////////////////////////////////////////////////////////////////////////

TYqlNativePluginOptions ConvertToNativePluginOptions(
    TYqlPluginConfigPtr config,
    TYqlPluginDynamicConfigPtr initialDynamicConfig,
    NYson::TYsonString singletonsConfigString,
    THolder<TLogBackend> logBackend,
    bool startDqManager = false,
    bool enableClique = false,
    bool useTokenResolver = false,
    const std::string& tokenServiceSocketPath = {});

TYqlQTWorkerPluginOptions ConvertToQtWorkerPluginOptions(
    TYqlNativePluginOptions nativeOptions,
    THolder<TLogBackend> qtWorkerLogBackend,
    int qtWorkerInspectorPort,
    TString gatewaysConfigPath,
    bool enableGetUsedClusters);

////////////////////////////////////////////////////////////////////////////////

inline constexpr TStringBuf DefaultFlavor = "default";

TString DetectFlavorFromSettings(const NYson::TYsonString& settings);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin
