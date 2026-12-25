#pragma once

#include "yql_ytflow_config_clusters.h"
#include "yql_ytflow_logbroker_cm_clients_cache.h"
#include "yql_ytflow_monium_clients_cache.h"
#include "yql_ytflow_yt_clients_cache.h"

#include <library/cpp/yt/memory/ref_counted.h>

#include <yql/essentials/ast/yql_expr.h>

#include <yt/yql/providers/ytflow/provider/yql_ytflow_gateway.h>

#include <yt/yql/providers/yt/lib/yt_token_resolver/yt_token_resolver.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker.h>


namespace NYql::NYtflow::NPrepare {

struct TContext
{
    TExprContext& ExprContext;
    const IYtflowGateway::TRunOptions& RunOptions;
    TConfigClusters::TPtr ConfigClusters;
    IYtTokenResolver::TPtr YtTokenResolver;
    TCredentials::TPtr Credentials;
    NYT::TCancelableContextPtr CancelationContext = {};
};

DECLARE_REFCOUNTED_CLASS(IAction);

class IAction: virtual public NYT::TRefCounted
{
public:
    virtual void Init(TExprNode::TPtr node, TContext& prepareCtx) = 0;
    virtual NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) = 0;
};

DECLARE_REFCOUNTED_CLASS(IResultPrepareAction);

class IResultPrepareAction
    : public virtual IAction
{
public:
    virtual NYT::TFuture<void> Cleanup(NYT::IInvokerPtr invoker) = 0;
};

IResultPrepareActionPtr CreateResultPrepareAction(
    IYtClientsCachePtr ytClientsCache,
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);

IActionPtr CreateYtPrepareAction(IYtClientsCachePtr clientsCache);
IResultPrepareActionPtr CreateResultYtPrepareAction(IYtClientsCachePtr clientsCache);

IActionPtr CreatePipelineNodeAction(IYtClientsCachePtr clientsCache);
IActionPtr CreateResultPipelineNodeAction(IYtClientsCachePtr clientsCache);

IActionPtr CreateYtConsumersAction(IYtClientsCachePtr clientsCache);
IActionPtr CreateResultYtConsumersAction(IYtClientsCachePtr clientsCache);

IActionPtr CreateYtProducersAction(IYtClientsCachePtr clientsCache);

IActionPtr CreateOutputTablesAction(IYtClientsCachePtr clientsCache);
IActionPtr CreateResultOutputTablesAction(IYtClientsCachePtr clientsCache);

IResultPrepareActionPtr CreateResultLogbrokerPrepareAction(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);

IActionPtr CreateLogbrokerDirectories(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);
IActionPtr CreateLogbrokerConsumers(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);
IActionPtr CreateOutputLogbrokerTopics(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);
IActionPtr CreateLogbrokerReadRules(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);
IActionPtr CreateInputTopicPermissions(
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken);

IActionPtr CheckMoniumProjects(
    IMoniumClientsCachePtr clientsCache,
    TString moniumToken);
IActionPtr CheckMoniumPermissions(
    IMoniumClientsCachePtr clientsCache,
    TString moniumToken);
IActionPtr CreateMoniumResources(
    IMoniumClientsCachePtr clientsCache,
    TString moniumToken);

} // namespace NYql::NYtflow::NPrepare
