#include "yql_ytflow_utils.h"
#include "yql_ytflow_config_clusters.h"

#include <contrib/ydb/library/yql/providers/pq/provider/yql_pq_helpers.h>

#include <library/cpp/yt/string/format.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/utils/yql_panic.h>

#include <yt/yql/providers/ytflow/provider/yql_ytflow_configuration.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

#include <utility>
#include <vector>


namespace NYql::NYtflow::NPrivate {

using namespace NNodes;

std::pair<TString, TString> GetLogbrokerRuntimePaths(
    const TString& database,
    const TString& topicPath)
{
    auto physicalDatabase = database;
    if (physicalDatabase == "/logbroker-federation/") {
        // YT Flow topic clients require the physical database prefix, including /Root.
        physicalDatabase = "/Root" + physicalDatabase;
    }
    return AdjustDatabaseAndTopicPaths(physicalDatabase, topicPath, {physicalDatabase});
}

void ThrowIfCanceled(const NYT::TCancelableContextPtr& context)
{
    if (context->IsCanceled()) {
        THROW_ERROR_EXCEPTION(NYT::EErrorCode::Canceled, "Preparation canceled")
            .With(context->GetCancelationError());
    }
}

NYT::TFuture<void> AwaitCompletion(
    TVector<NYT::TFuture<void>> futures,
    NYT::TCancelableContextPtr context)
{
    auto succeeded = NYT::AllSucceeded(futures, {.CancelInputOnShortcut = false});
    return succeeded.Apply(BIND([
        futures = std::move(futures),
        context = std::move(context)
    ] (const NYT::TError& error) mutable -> NYT::TFuture<void> {
        if (error.IsOK()) {
            return NYT::OKFuture;
        }
        context->Cancel(error);
        return NYT::AllSet(std::move(futures)).Apply(BIND([error] (const std::vector<NYT::TError>&) {
            return NYT::MakeFuture<void>(error);
        }));
    })).ToUncancelable();
}

void VisitExprCurrentEpoch(
    const TExprNode::TPtr& root, const TExprVisitPtrFunc& func)
{
    VisitExpr(root, [&](const TExprNode::TPtr& child) {
        return !TMaybeNode<TCoCommit>(child);
    }, func);
}

namespace {

static const TString YT_ROOT_PATH_PREFIX = "//";

TString MakeAbsolutePath(TString path, TString prefix)
{
    if (!path.StartsWith(YT_ROOT_PATH_PREFIX)) {
        if (!prefix) {
            prefix = YT_ROOT_PATH_PREFIX;
        }

        return TString(prefix).append(path);
    }

    return path;
}

} // namespace

TString CanonizeYtPath(
    TString path,
    const TYtflowSettings& config)
{
    return MakeAbsolutePath(
        std::move(path),
        config.PathPrefix.Get().GetOrElse(""));
}

NYT::NYPath::TRichYPath CanonizeYtRichPath(
    TString path,
    const TYtflowSettings& config)
{
    // TRichYPath rejects relative paths, while consumer and producer paths may be relative.
    if (!path.StartsWith('<')) {
        return NYT::NYPath::TRichYPath(
            CanonizeYtPath(std::move(path), config));
    }

    auto richPath = NYT::NYPath::TRichYPath(std::move(path));
    richPath.SetPath(CanonizeYtPath(richPath.GetPath(), config));
    return richPath;
}

TString GetCanonicalPipelinePath(const TYtflowSettings& config)
{
    return CanonizeYtPath(config.GetPipelinePath(), config);
}

TString ResolveLogbrokerConsumerPath(const TYtflowSettings& config, TString path)
{
    if (!path.empty()) {
        return path;
    }

    auto consumerPath = config.LogbrokerConsumerPath.Get();
    YQL_ENSURE(consumerPath, "Ytflow.LogbrokerConsumerPath pragma is not set and CONSUMER hint is not specified");
    return *consumerPath;
}

NYT::NYPath::TRichYPath MakeYtProducerRichPath(
    TString path,
    const TString& queueCluster,
    const TYtflowSettings& config)
{
    YQL_ENSURE(!path.empty(),
        "Writing to a YT queue outside the pipeline cluster requires "
        "an explicit 'producer' hint");

    auto producerPath = CanonizeYtRichPath(std::move(path), config);
    producerPath.SetCluster(queueCluster);

    return producerPath;
}

TString ResolvePipelineClusterName(
    const TYtflowSettings& config,
    const TConfigClusters& configClusters)
{
    auto cluster = config.Cluster.Get();
    YQL_ENSURE(cluster, "Pipeline cluster is not set");

    return configClusters.GetRealName(*cluster);
}

NYT::NYPath::TRichYPath MakeYtConsumerRichPath(
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    TString path)
{
    bool explicitHint = !path.empty();
    auto consumerPath = CanonizeYtRichPath(
        explicitHint
            ? std::move(path)
            : config.GetYtConsumerPath(),
        config);

    if (auto cluster = consumerPath.GetCluster()) {
        YQL_ENSURE(explicitHint,
            "Consumer cluster cannot be set via pragmas; "
            "use an explicit 'consumer' hint instead");

    } else {
        consumerPath.SetCluster(
            ResolvePipelineClusterName(config, configClusters));
    }

    return consumerPath;
}

TString GetAuth(
    TString cluster,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    const IYtTokenResolver::TPtr& ytTokenResolver,
    const TCredentials& credentials)
{
    if (auto auth = config.Auth.Get(); auth && !auth->empty()) {
        return *auth;
    }

    if (auto token = configClusters.GetAuth(cluster)) {
        return token;
    }

    if (ytTokenResolver) {
        auto ytName = configClusters.GetRealName(cluster);
        if (auto token = ytTokenResolver->ResolveClusterToken(ytName, credentials)) {
            return *token;
        }
    }

    YQL_ENSURE(false, "No valid ytflow token provided");
}

TString MakeOperationTitle(const TYqlOperationOptions& operationOptions)
{
    if (auto operationTitle = operationOptions.Title) {
        return *operationTitle;
    }

    TStringBuilder titleBuilder;
    titleBuilder << "YQL streaming operation (";

    if (operationOptions.QueryName) {
        titleBuilder << *operationOptions.QueryName;
    }

    if (operationOptions.Id) {
        if (operationOptions.QueryName) {
            titleBuilder << ", ";
        }

        titleBuilder << *operationOptions.Id;
    }

    titleBuilder
        << " by " << operationOptions.AuthenticatedUser.GetOrElse("unknown")
        << ')';

    return titleBuilder;
}

NYT::TNode MakeOperationDescription(
    const TYqlOperationOptions& operationOptions,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    TMaybe<TString> pipelinePath,
    bool isResultRun)
{
    auto clusterRealName = ResolvePipelineClusterName(config, configClusters);
    auto absolutePipelinePath = pipelinePath
        ? CanonizeYtPath(*pipelinePath, config)
        : GetCanonicalPipelinePath(config);

    NYT::TNode description = NYT::TNode::CreateMap();

    description["yql_runner"] = operationOptions.Runner;

    if (auto id = operationOptions.Id) {
        description["yql_op_id"] = *id;
    }

    description["yql_pipeline_path"] = absolutePipelinePath;
    description["yql_pipeline_cluster"] = clusterRealName;

    // TODO(ngc224): rewrite into pure Url option, for now it's not supported by UI
    if (auto url = operationOptions.Url;
        url && operationOptions.Id
    ) {
        NYT::TNode& urlNode = description["yql_op_url"];
        urlNode = NYT::Format(
            "/%v/queries/%v",
            *url,
            *operationOptions.Id);

        urlNode.Attributes()["_type_tag"] = "url";
    }

    if (auto title = operationOptions.Title) {
        description["yql_op_title"] = *title;
    }

    if (auto name = operationOptions.QueryName) {
        description["yql_query_name"] = *name;
    }

    if (auto attrsYson = operationOptions.AttrsYson) {
        NYT::TNode userAttributes = NYT::NodeFromYsonString(*attrsYson);
        for (const auto& [key, value] : userAttributes.AsMap()) {
            auto keyBuf = TStringBuf(key);

            // patch common yql-agent attribute to avoid double yql prefix
            if (keyBuf == TStringBuf("yql_version")) {
                keyBuf = TStringBuf("version");
            }

            if (keyBuf != TStringBuf("runner") &&
                keyBuf != TStringBuf("op_id") &&
                keyBuf != TStringBuf("op_url") &&
                keyBuf != TStringBuf("op_title") &&
                keyBuf != TStringBuf("query_name") &&
                keyBuf != TStringBuf("op_code"))
            {
                // do not allow to override specific attrs
                description[TString("yql_") + keyBuf] = value;
            }
        }
    }

    if (isResultRun) {
        description["yql_is_result_run"] = true;
    }

    return description;
}

bool DoesOperationDescriptionMatchPipeline(
    const NYT::NYTree::IMapNodePtr& description,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters)
{
    auto providedPipelineCluster = description->FindChildValue<TString>(
        "yql_pipeline_cluster");
    if (providedPipelineCluster != ResolvePipelineClusterName(config, configClusters)) {
        return false;
    }

    auto providedPipelinePath = description->FindChildValue<TString>(
        "yql_pipeline_path");
    if (!providedPipelinePath) {
        return false;
    }

    return CanonizeYtPath(*providedPipelinePath, config) ==
        GetCanonicalPipelinePath(config);
}

} // namespace NYql::NYtflow::NPrivate
