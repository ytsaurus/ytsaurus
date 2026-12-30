#include "yql_ytflow.h"
#include "yql_ytflow_config_clusters.h"
#include "yql_ytflow_logbroker_cm_clients_cache.h"
#include "yql_ytflow_pipeline_ownership.h"
#include "yql_ytflow_pipeline_runtime.h"
#include "yql_ytflow_pipeline_spec.h"
#include "yql_ytflow_prepare.h"
#include "yql_ytflow_prepare_common.h"
#include "yql_ytflow_result_execution.h"
#include "yql_ytflow_result_reader.h"
#include "yql_ytflow_utils.h"
#include "yql_ytflow_worker_config.h"
#include "yql_ytflow_yt_clients_cache.h"

#include <library/cpp/yson/node/node.h>
#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>
#include <library/cpp/yt/misc/guid.h>

#include <yql/essentials/core/yql_data_provider.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/yql_panic.h>
#include <yql/essentials/providers/common/gateway/yql_provider_gateway.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/proto/static_gateways_config.pb.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

#include <yt/yql/providers/ytflow/common/yql_ytflow_environment.h>
#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>
#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>
#include <yt/yt/client/scheduler/public.h>
#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/library/arcadia_future_interop/interop.h>

#include <yt/yt/flow/library/cpp/common/pipeline_ui_link.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/pipeline_helpers/pipeline.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/generic/hash.h>
#include <util/generic/ptr.h>
#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>
#include <util/system/tempfile.h>


namespace NYql::NYtflow {

using namespace NNodes;

namespace {

// TODO: Read the session close thread count from the gateways config.
constexpr int SessionCloseThreadCount = 2;

} // namespace

DECLARE_REFCOUNTED_STRUCT(TSession);

struct TSession
    : public NYT::TRefCounted
{
    TString Id;
    TOperationProgressWriter OperationProgressWriter;
    TYqlOperationOptions OperationOptions;
    TCredentials::TPtr Credentials;
    IYtTokenResolver::TPtr YtTokenResolver;
    NYT::NConcurrency::IThreadPoolPtr ThreadPool;

    TComputationCounters ComputationCounters;

    NYT::TAtomicIntrusivePtr<NYT::NApi::ITransaction> MasterLockTransaction;
    NYT::TPromise<void> AbortedPromise;

    const NYT::TCancelableContextPtr ResultCancelationContext = NYT::New<NYT::TCancelableContext>();
    NPrivate::TResultExecutionContextPtr ResultExecutionContext;
    NYT::TFuture<void> ResultFinalizationFuture = NYT::OKFuture;

    TSession(const IYtflowGateway::TOpenSessionOptions& options, ui32 threadCount)
        : Id(options.SessionId())
        , OperationProgressWriter(options.OperationProgressWriter())
        , OperationOptions(options.OperationOptions())
        , Credentials(options.Credentials())
        , YtTokenResolver(options.YtTokenResolver())
        , ThreadPool(NYT::NConcurrency::CreateThreadPool(threadCount, "YtflowGat"))
        , AbortedPromise(NYT::NewPromise<void>())
    { }

    struct TSetProgressOptions
    {
        TMaybe<ui32> PublicId;
        TMaybe<TString> RuntimeCluster;
        TMaybe<TString> OperationId;
        TMaybe<ui64> JobCount;
    };

    void SetProgress(TString status, const TSetProgressOptions& options) {
        if (!options.PublicId) {
            return;
        }

        TOperationProgress progress(
            TString(YtflowProviderName), *options.PublicId,
            TOperationProgress::EState::InProgress);

        if (options.RuntimeCluster && options.OperationId) {
            progress.RemoteId = TStringBuilder()
                << *options.RuntimeCluster
                << "/"
                << *options.OperationId;
        }

        progress.Stage = TOperationProgress::TStage(status, TInstant::Now());

        if (options.JobCount) {
            auto& counters = progress.Counters;
            counters.ConstructInPlace();

            counters->Running = *options.JobCount;
            counters->Total = *options.JobCount;
        }

        OperationProgressWriter(progress);
    }
};

DEFINE_REFCOUNTED_TYPE(TSession);


class TYtflowGateway: public IYtflowGateway {
public:
    TYtflowGateway(const TYtflowServices& services)
        : Services_(services)
        , ConfigClusters_(MakeIntrusive<TConfigClusters>(*Services_.Config))
        , YtClientsCache_(services.YtClientsCache
            ? services.YtClientsCache
            : CreateYtClientsCache(ConfigClusters_))
        , WorkerRunner_(services.WorkerRunner
            ? services.WorkerRunner
            : CreateYtflowWorkerRunner(services.StaticConfig))
        , SessionCloseThreadPool_(NYT::NConcurrency::CreateThreadPool(
            SessionCloseThreadCount, "YtflowClose"))
        , LogbrokerCmClientsCache_(CreateLogbrokerCmClientsCache())
        , MoniumClientsCache_(CreateMoniumClientsCache())
    {
    }

    void OpenSession(const TOpenSessionOptions& options) override {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        YQL_CLOG(DEBUG, ProviderYtflow) << "Open session";

        with_lock (SessionsLock_) {
            if (auto iterator = Sessions_.find(options.SessionId());
                iterator == Sessions_.end()
            ) {
                Sessions_.emplace(std::pair(
                    options.SessionId(),
                    NYT::New<TSession>(options, Services_.Config->GetGatewayThreads())));

                return;
            }

            YQL_ENSURE(false, "Session already exists: " << options.SessionId());
        }
    }

    NThreading::TFuture<void> CloseSession(const TCloseSessionOptions& options) override {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        YQL_CLOG(DEBUG, ProviderYtflow) << "Close session";

        TSessionPtr session;
        NPrivate::TResultExecutionContextPtr resultExecutionContext;
        NYT::TFuture<void> resultFinalizationFuture;

        with_lock (SessionsLock_) {
            // TODO(ngc224): add assertion after GetUsedClusters elimination
            // (it lacks call to OpenSession)
            if (auto iterator = Sessions_.find(options.SessionId());
                iterator != Sessions_.end()
            ) {
                session = iterator->second;
                resultExecutionContext = session->ResultExecutionContext;
                resultFinalizationFuture = session->ResultFinalizationFuture;
                Sessions_.erase(iterator);
            }
        }

        if (!session) {
            return NThreading::MakeFuture();
        }

        session->ResultCancelationContext->Cancel(
            NYT::TError(NYT::EErrorCode::Canceled, "Query session closed"));

        if (resultExecutionContext) {
            resultExecutionContext->Shutdown();
        }

        // The caller can wait synchronously, and finalization can run on the session pool we stop here.
        auto sessionCloseFuture = resultFinalizationFuture.Apply(BIND([
            session,
            sessionCloseThreadPool = SessionCloseThreadPool_
        ] (const NYT::TError& error) {
            // Keep the pool alive even if the gateway is released before finalization completes.
            Y_UNUSED(sessionCloseThreadPool);
            session->ThreadPool->Shutdown();

            auto masterLockAbortFuture = NYT::OKFuture;
            if (auto tx = session->MasterLockTransaction.Acquire()) {
                masterLockAbortFuture = tx->Abort();
            }

            return masterLockAbortFuture.Apply(BIND([session, error] (const NYT::TError& abortError) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(session->Id);
                return NYT::MakeFuture<void>(error.IsOK()
                    ? abortError
                    : error);
            }));
        }).AsyncVia(SessionCloseThreadPool_->GetInvoker()));

        return NYT::ToArcadiaFuture(sessionCloseFuture.ToUncancelable());
    }

    NThreading::TFuture<TPublishResult> Publish(
        const TExprNode::TPtr& node, const TRunOptions& options, TExprContext& ctx
    ) override {
        return ExecuteOperation<TPublishResult>(node, ctx, [&] {
            YQL_ENSURE(TYtflowPublish::Match(node.Get()));
            YQL_ENSURE(!options.IsResultRun());
            return DoPublish(node, options, ctx);
        });
    }

    NThreading::TFuture<TResultRunOperationResult> ResultRun(
        const TExprNode::TPtr& node, const TRunOptions& options, TExprContext& ctx
    ) override {
        return ExecuteOperation<TResultRunOperationResult>(node, ctx, [&] {
            YQL_ENSURE(TYtflowResultRun::Match(node.Get()));
            YQL_ENSURE(options.IsResultRun());
            return DoResultRun(node, options, ctx);
        });
    }

private:
    template <class TResult, class TOperation>
    static NThreading::TFuture<TResult> ExecuteOperation(
        const TExprNode::TPtr& node,
        TExprContext& ctx,
        TOperation&& operation
    ) {
        try {
            return operation();
        } catch (const std::exception& ex) {
            auto operationResult = TResult();
            operationResult.SetException(ex, ctx.GetPosition(node->Pos()));
            return NThreading::MakeFuture(std::move(operationResult));
        } catch(...) {
            auto operationResult = TResult();
            operationResult.SetStatus(EYqlIssueCode::TIssuesIds_EIssueCode_UNEXPECTED);
            operationResult.AddIssue(TIssue({}, CurrentExceptionMessage()));
            return NThreading::MakeFuture(std::move(operationResult));
        }
    }

    TSessionPtr GetSession(const TString& sessionId) {
        with_lock (SessionsLock_) {
            auto iterator = Sessions_.find(sessionId);
            YQL_ENSURE(iterator != Sessions_.end(), "Unknown session: " << sessionId);
            return iterator->second;
        }
    }

    NYT::NApi::IClientPtr GetClient(const TString& cluster, const TString& token) {
        return YtClientsCache_->GetClient(cluster, token);
    }

    TString GetAuth(
        const TString& cluster,
        const TYtflowSettings& config,
        const TSession& session) const
    {
        return NPrivate::GetAuth(
            cluster,
            config,
            *ConfigClusters_,
            session.YtTokenResolver,
            *session.Credentials);
    }

    TBuildPipelineSpecResult BuildRunSpec(
        const TExprNode::TPtr& node,
        const TRunOptions& options,
        NPrepare::TContext& prepareCtx,
        const TSessionPtr& session,
        THashMap<TString, TString>& secureParams)
    {
        NCommon::FillSecureParams(node, *options.Types(), secureParams);

        auto buildCtx = TBuildPipelineSpecContext(
            prepareCtx,
            session->ComputationCounters,
            Services_.FunctionRegistry,
            options.UserDataBlocks(),
            secureParams);

        return BuildPipelineSpec(node, buildCtx);
    }

    NThreading::TFuture<TResultRunOperationResult> DoResultRun(
        const TExprNode::TPtr& node, const TRunOptions& options, TExprContext& ctx
    ) {
        YQL_ENSURE(options.IsResultRun());

        auto descriptors = BuildResultReadDescriptors(node, options);

        auto session = GetSession(options.SessionId());
        auto resultCancelationContext = session->ResultCancelationContext;
        auto invoker = session->ThreadPool->GetInvoker();

        auto prepareCtx = NPrepare::TContext{
            .ExprContext = ctx,
            .RunOptions = options,
            .ConfigClusters = ConfigClusters_,
            .YtTokenResolver = session->YtTokenResolver,
            .Credentials = session->Credentials,
            .CancelationContext = resultCancelationContext,
        };

        THashMap<TString, TString> secureParams;
        auto [pipelineSpec, requestedCredentials, files] =
            BuildRunSpec(node, options, prepareCtx, session, secureParams);

        auto resultPrepareAction = NPrepare::CreateResultPrepareAction(
            YtClientsCache_, LogbrokerCmClientsCache_, requestedCredentials.YdbToken);
        resultPrepareAction->Init(node, prepareCtx);

        const auto& config = *options.Config();
        const auto resultTimeout = config.ResultTimeout.Get();
        YQL_ENSURE(resultTimeout, "Ytflow.ResultTimeout setting is not set");

        const auto transactionTimeout = config._ResultTransactionTimeout.Get();
        YQL_ENSURE(transactionTimeout, "Ytflow._ResultTransactionTimeout system setting is not set");

        const auto transactionPingPeriod = config._ResultTransactionPingPeriod.Get();
        YQL_ENSURE(transactionPingPeriod, "Ytflow._ResultTransactionPingPeriod system setting is not set");

        auto resultExecutionContext = NYT::New<NPrivate::TResultExecutionContext>(resultCancelationContext);
        auto finalizationPromise = NYT::NewPromise<void>();
        with_lock (SessionsLock_) {
            const auto iterator = Sessions_.find(session->Id);
            if (iterator == Sessions_.end()) {
                return NYT::ToArcadiaFuture(NYT::MakeFuture<TResultRunOperationResult>(
                    NYT::TError(NYT::EErrorCode::Canceled, "Query session closed")));
            }

            NPrivate::ThrowIfCanceled(resultCancelationContext);

            YQL_ENSURE(!session->ResultExecutionContext, "Result execution already started");
            session->ResultExecutionContext = resultExecutionContext;
            session->ResultFinalizationFuture = finalizationPromise.ToFuture().ToUncancelable();
        }

        auto timeoutFuture = NYT::NConcurrency::TDelayedExecutor::MakeDelayed(*resultTimeout);
        auto resultRunPromise = NYT::NewPromise<TResultRunOperationResult>();
        auto resultFuture = resultRunPromise.ToFuture().Apply(BIND([
            resultExecutionContext,
            resultCancelationContext,
            timeoutFuture
        ] (const NYT::TErrorOr<TResultRunOperationResult>& result) {
            timeoutFuture.Cancel(NYT::TError(NYT::EErrorCode::Canceled, "Ytflow result execution finished"));
            if (result.IsOK()) {
                return NYT::MakeFuture(result);
            }

            const NYT::TError& error = result;
            // Cancel preserves the first error if the context was already canceled.
            resultCancelationContext->Cancel(error);
            resultExecutionContext->Shutdown();

            const auto& cancelationError = resultCancelationContext->GetCancelationError();
            if (error.GetCode() == NYT::EErrorCode::Canceled || error == cancelationError) {
                return NYT::MakeFuture<TResultRunOperationResult>(cancelationError);
            }
            return NYT::MakeFuture<TResultRunOperationResult>(
                cancelationError.With(error));
        })).ToUncancelable();

        finalizationPromise.SetFrom(NYT::AllSet(std::vector{resultFuture.AsVoid(), resultExecutionContext->GetShutdownFuture()})
            .Apply(BIND([resultPrepareAction, invoker] (const std::vector<NYT::TError>& results) {
                return resultPrepareAction->Cleanup(invoker).Apply(BIND([results] (const NYT::TError& cleanupError) {
                    auto errors = results;
                    errors.push_back(cleanupError);
                    if (AllOf(errors, [] (const NYT::TError& error) {
                        return error.IsOK();
                    })) {
                        return NYT::OKFuture;
                    }

                    return NYT::MakeFuture<void>(NYT::TError("Failed to finalize result execution")
                        .With(std::move(errors)));
                }));
            })));

        timeoutFuture.Subscribe(BIND([
            resultCancelationContext,
            resultExecutionContext,
            timeout = *resultTimeout
        ] (const NYT::TError& error) {
            if (error.IsOK()) {
                resultCancelationContext->Cancel(
                    NYT::TError(NYT::EErrorCode::Timeout, "Ytflow result execution timed out after %v", timeout));
                resultExecutionContext->Shutdown();
            }
        }));

        auto runtimeCluster = config.GetRuntimeCluster();
        auto runtimeClient = GetClient(runtimeCluster, GetAuth(runtimeCluster, config, *session));

        auto pipelineCluster = config.Cluster.Get();
        YQL_ENSURE(pipelineCluster, "Ytflow.Cluster pragma is not set");

        auto resultClient = GetClient(*pipelineCluster, GetAuth(*pipelineCluster, config, *session));
        auto rpcTimeout = config._RpcTimeout.Get();
        YQL_ENSURE(rpcTimeout, "Ytflow._RpcTimeout system setting is not set");

        NYT::NApi::TTransactionStartOptions transactionOptions;
        transactionOptions.Timeout = *transactionTimeout;
        transactionOptions.PingPeriod = *transactionPingPeriod;
        transactionOptions.Ping = true;
        transactionOptions.AutoAbort = true;
        transactionOptions.Attributes = NYT::NYTree::CreateEphemeralAttributes();
        transactionOptions.Attributes->Set("title", NPrivate::MakeOperationTitle(session->OperationOptions));

        resultRunPromise.SetFrom(resultExecutionContext->StartTransaction(runtimeClient, transactionOptions, invoker)
            .Apply(NPrivate::WrapCancelableAction(resultCancelationContext, BIND([
                resultPrepareAction,
                invoker
            ] {
                return resultPrepareAction->Run(invoker);
            })).AsyncVia(invoker))
            .Apply(NPrivate::WrapCancelableAction(resultCancelationContext, BIND([
                =,
                this,
                this_ = TIntrusivePtr<IYtflowGateway>(this),
                pipelineSpec = std::move(pipelineSpec),
                files = std::move(files),
                secureParams = std::move(secureParams),
                requestedCredentials = std::move(requestedCredentials)
            ]() mutable {
                return StartPreparedPipeline(
                    resultClient,
                    *rpcTimeout,
                    std::move(pipelineSpec),
                    options,
                    secureParams,
                    std::move(requestedCredentials),
                    std::move(files),
                    session,
                    resultCancelationContext,
                    resultExecutionContext->GetTransactionId());
            })).AsyncVia(invoker))
            .Apply(NPrivate::WrapCancelableAction(resultCancelationContext, BIND([
                descriptors = std::move(descriptors),
                resultClient,
                invoker,
                resultCancelationContext
            ] (const TPublishResult&) {
                return ReadResultOutputs(descriptors, resultClient, invoker, resultCancelationContext);
            })).AsyncVia(invoker)));

        return NYT::ToArcadiaFuture(resultFuture);
    }

    NThreading::TFuture<TPublishResult> DoPublish(
        const TExprNode::TPtr& node,
        const TRunOptions& options,
        TExprContext& ctx)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        auto session = GetSession(options.SessionId());
        auto invoker = session->ThreadPool->GetInvoker();

        auto setProgressOptions = TSession::TSetProgressOptions{
            .PublicId = options.PublicId(),
            .RuntimeCluster = options.Config()->GetRuntimeCluster(),
        };

        YQL_CLOG(INFO, ProviderYtflow) << "Preparing pipeline...";
        session->SetProgress("Preparing pipeline", setProgressOptions);

        auto prepareCtx = NPrepare::TContext{
            .ExprContext = ctx,
            .RunOptions = options,
            .ConfigClusters = ConfigClusters_,
            .YtTokenResolver = session->YtTokenResolver,
            .Credentials = session->Credentials,
        };

        THashMap<TString, TString> secureParams;
        auto [pipelineSpec, requestedCredentials, files] =
            BuildRunSpec(node, options, prepareCtx, session, secureParams);

        auto ytPrepareAction = NPrepare::CreateYtPrepareAction(YtClientsCache_);
        ytPrepareAction->Init(node, prepareCtx);

        const auto& ydbToken = requestedCredentials.YdbToken;
        auto createLogbrokerDirectoriesAction = NPrepare::CreateLogbrokerDirectories(
            LogbrokerCmClientsCache_, ydbToken);

        createLogbrokerDirectoriesAction->Init(node, prepareCtx);

        auto logbrokerTopicsAndConsumersActions = TVector{
            NPrepare::CreateInputTopicPermissions(LogbrokerCmClientsCache_, ydbToken),
            NPrepare::CreateOutputLogbrokerTopics(LogbrokerCmClientsCache_, ydbToken),
            NPrepare::CreateLogbrokerConsumers(LogbrokerCmClientsCache_, ydbToken)
        };

        for (auto& action : logbrokerTopicsAndConsumersActions) {
            action->Init(node, prepareCtx);
        }

        auto createLogbrokerReadRulesAction = NPrepare::CreateLogbrokerReadRules(
            LogbrokerCmClientsCache_, ydbToken);

        createLogbrokerReadRulesAction->Init(node, prepareCtx);

        const auto& moniumToken = requestedCredentials.MoniumToken;
        auto checkMoniumProjectsAction = NPrepare::CheckMoniumProjects(
            MoniumClientsCache_, moniumToken);
        auto checkMoniumPermissionsAction = NPrepare::CheckMoniumPermissions(
            MoniumClientsCache_, moniumToken);
        auto createMoniumResourcesAction = NPrepare::CreateMoniumResources(
            MoniumClientsCache_, moniumToken);

        checkMoniumProjectsAction->Init(node, prepareCtx);
        checkMoniumPermissionsAction->Init(node, prepareCtx);
        createMoniumResourcesAction->Init(node, prepareCtx);

        const auto& config = options.Config();
        const auto cluster = config->Cluster.Get();
        YQL_ENSURE(cluster, "Ytflow.Cluster pragma is not set");
        const auto rpcTimeout = config->_RpcTimeout.Get();
        YQL_ENSURE(rpcTimeout, "Ytflow._RpcTimeout system setting is not set");

        auto pipelineClient = GetClient(*cluster, GetAuth(*cluster, *config, *session));
        auto pipelinePath = NPrivate::GetCanonicalPipelinePath(*config);
        auto mode = config->GetPipelineCreateMode();

        auto prepareResources = BIND([=] (const NPrivate::TLockedYqlPipelineRoot& root) {
            auto formatVersionFuture = NPrivate::InitializeYqlPipelineFormatVersion(
                pipelineClient,
                pipelinePath,
                root,
                *rpcTimeout,
                invoker);

            return formatVersionFuture.Apply(BIND([=] {
                auto ytPrepareFuture = ytPrepareAction->Run(invoker);

                auto createLogbrokerDirectoriesFuture =
                    createLogbrokerDirectoriesAction->Run(invoker);

                auto logbrokerPrepareFuture = createLogbrokerDirectoriesFuture
                    .Apply(BIND([
                        logbrokerTopicsAndConsumersActions,
                        invoker
                    ]() mutable {
                        TVector<NYT::TFuture<void>> logbrokerTopicsAndConsumersFutures;

                        for (auto& action : logbrokerTopicsAndConsumersActions) {
                            logbrokerTopicsAndConsumersFutures.push_back(action->Run(invoker));
                        }

                        return NYT::AllSucceeded(std::move(logbrokerTopicsAndConsumersFutures));
                    }).AsyncVia(invoker))
                    .Apply(BIND([
                        createLogbrokerReadRulesAction,
                        invoker
                    ]() {
                        return createLogbrokerReadRulesAction->Run(invoker);
                    }).AsyncVia(invoker));

                auto moniumPrepareFuture = NYT::OKFuture;
                auto prepareMoniumResources = options.Config()->_MoniumPrepareResources.Get();
                if (prepareMoniumResources && *prepareMoniumResources) {
                    moniumPrepareFuture = checkMoniumProjectsAction->Run(invoker)
                        .Apply(BIND([
                            checkMoniumPermissionsAction,
                            invoker
                        ] {
                            return checkMoniumPermissionsAction->Run(invoker);
                        }).AsyncVia(invoker))
                        .Apply(BIND([
                            createMoniumResourcesAction,
                            invoker
                        ] {
                            return createMoniumResourcesAction->Run(invoker);
                        }).AsyncVia(invoker));
                }

                return NYT::AllSucceeded(TVector{
                    std::move(ytPrepareFuture),
                    std::move(logbrokerPrepareFuture),
                    std::move(moniumPrepareFuture)});
            }).AsyncVia(invoker));
        });

        auto publish = BIND([
            =,
            this,
            this_ = TIntrusivePtr<IYtflowGateway>(this),
            pipelineSpec = std::move(pipelineSpec),
            secureParams = std::move(secureParams),
            // TODO(ngc224): refactor to eliminate need for manual lifetime extension
            requestedCredentials = std::move(requestedCredentials),
            files = std::move(files),
            ytPrepareAction = std::move(ytPrepareAction),
            createLogbrokerDirectoriesAction = std::move(createLogbrokerDirectoriesAction),
            createLogbrokerTopicsAndConsumersActions = std::move(logbrokerTopicsAndConsumersActions),
            createLogbrokerReadRulesAction = std::move(createLogbrokerReadRulesAction),
            checkMoniumProjectsAction = std::move(checkMoniumProjectsAction),
            checkMoniumPermissionsAction = std::move(checkMoniumPermissionsAction),
            createMoniumResourcesAction = std::move(createMoniumResourcesAction)
        ] () mutable {
            return StartPreparedPipeline(
                pipelineClient,
                *rpcTimeout,
                std::move(pipelineSpec),
                options,
                std::move(secureParams),
                std::move(requestedCredentials),
                std::move(files),
                session);
        }).AsyncVia(invoker);

        auto publishFuture = StartMasterLockTransaction(session, *config, pipelineClient)
            .Apply(BIND([=] (const NYT::NApi::ITransactionPtr& transaction) {
                return NPrivate::AcquireYqlPipelineMasterLock(
                    pipelineClient,
                    transaction,
                    pipelinePath,
                    mode,
                    *rpcTimeout,
                    invoker);
            }).AsyncVia(invoker))
            .Apply(BIND([=] (const std::optional<NPrivate::TLockedYqlPipelineRoot>& root) {
                const bool shouldDeploy = NPrivate::ShouldDeployPipeline(
                    mode,
                    NPrivate::DidYqlPipelineExistBeforeDeployment(root),
                    pipelinePath)
                    .ValueOrThrow();
                if (!shouldDeploy) {
                    session->SetProgress("Keeping existing pipeline", setProgressOptions);
                    TPublishResult result;
                    result.SetSuccess();
                    return NYT::MakeFuture(std::move(result));
                }

                YQL_ENSURE(root);
                return prepareResources.Run(*root).Apply(publish);
            }).AsyncVia(invoker))
            .Apply(BIND([=] (const TPublishResult& result) {
                return session->MasterLockTransaction.Acquire()->Commit()
                    .Apply(BIND([=] (const NYT::NApi::TTransactionCommitResult&) {
                        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

                        YQL_CLOG(INFO, ProviderYtflow)
                            << "Master lock transaction committed";

                        return result;
                    }).AsyncVia(invoker));
            }).AsyncVia(invoker));

        auto abortedFuture = session->AbortedPromise.ToFuture();

        auto future = NYT::AnySet(
            std::vector{publishFuture.AsVoid(), abortedFuture},
            NYT::TFutureCombinerOptions{
                .CancelInputOnShortcut = false,
            })
            .Apply(BIND([=] (const NYT::TError&) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

                if (abortedFuture.IsSet()) {
                    YQL_CLOG(INFO, ProviderYtflow)
                        << "Master lock transaction externally aborted";

                    auto error = abortedFuture.GetOrCrash();
                    publishFuture.Cancel(error);

                    return NYT::MakeFuture<TPublishResult>(error);
                }

                auto future = publishFuture;
                const auto& publishResult = publishFuture.GetOrCrash();
                if (!publishResult.IsOK()) {
                    YQL_CLOG(ERROR, ProviderYtflow)
                        << "Pipeline publishing failed: "
                        << NYT::ToString(publishResult);
                    if (auto tx = session->MasterLockTransaction.Acquire()) {
                        future = tx->Abort()
                            .Apply(BIND([=] {
                                YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

                                YQL_CLOG(INFO, ProviderYtflow)
                                    << "Master lock transaction aborted";

                                return publishFuture;
                            }).AsyncVia(invoker));
                    }
                }

                return future;
            }).AsyncVia(invoker))
            .Apply(BIND([=] (const NYT::TErrorOr<TPublishResult>& resultOrError) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

                session->MasterLockTransaction.Reset();

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Master lock transaction dropped";

                return NYT::MakeFuture(resultOrError);
            }).AsyncVia(invoker));

        return NYT::ToArcadiaFuture(std::move(future));
    }

    NYT::TFuture<NYT::NApi::ITransactionPtr> StartMasterLockTransaction(
        const TSessionPtr& session,
        const TYtflowSettings& config,
        const NYT::NApi::IClientPtr& pipelineClient
    ) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(session->Id);

        auto masterLockTimeout = config._MasterLockTimeout.Get();
        YQL_ENSURE(masterLockTimeout, "Ytflow._MasterLockTimeout system setting is not set");

        auto masterLockPingPeriod = config._MasterLockPingPeriod.Get();
        YQL_ENSURE(masterLockPingPeriod, "Ytflow._MasterLockPingPeriod system setting is not set");

        YQL_CLOG(INFO, ProviderYtflow) << "Starting master lock transaction...";

        auto invoker = session->ThreadPool->GetInvoker();
        auto attributes = NYT::NYTree::CreateEphemeralAttributes();
        attributes->Set("title", NPrivate::MakeOperationTitle(session->OperationOptions));
        attributes->Set(
            "description",
            NYT::NYTree::ConvertTo<NYT::NYTree::IMapNodePtr>(
                NYT::NYson::TYsonString{
                    NYT::NodeToYsonString(NPrivate::MakeOperationDescription(
                        session->OperationOptions,
                        config,
                        *ConfigClusters_)),
                }));

        NYT::NApi::TTransactionStartOptions transactionStartOptions;
        transactionStartOptions.Attributes = std::move(attributes);
        transactionStartOptions.Timeout = *masterLockTimeout;
        transactionStartOptions.PingPeriod = *masterLockPingPeriod;

        return pipelineClient->StartTransaction(
            NYT::NTransactionClient::ETransactionType::Master,
            transactionStartOptions)
            .Apply(BIND([=] (const NYT::NApi::ITransactionPtr& tx) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(session->Id);
                YQL_CLOG(INFO, ProviderYtflow) << NYT::Format(
                    "Master lock transaction started: %v",
                    tx->GetId());
                session->MasterLockTransaction.Store(tx);
                tx->SubscribeAborted(BIND([session] (const NYT::TError& error) {
                    session->AbortedPromise.TrySet(error);
                }).Via(invoker));

                return tx;
            }).AsyncVia(invoker));
    }

    NYT::TFuture<NPrivate::TPreviousPipelineRun> FindPreviousRun(
        const NYT::NApi::IClientPtr& pipelineClient,
        const TYtflowSettings::TConstPtr& config,
        const TSessionPtr& session,
        TDuration rpcTimeout
    ) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(session->Id);

        auto getRuntimeClient = BIND([
            this,
            this_ = TIntrusivePtr<IYtflowGateway>(this),
            config = config,
            session = session
        ] (const TString& cluster) {
            return GetClient(cluster, GetAuth(cluster, *config, *session));
        });
        return NPrivate::FindPreviousYqlPipelineRun(
            pipelineClient,
            config,
            ConfigClusters_,
            getRuntimeClient,
            rpcTimeout,
            session->ThreadPool->GetInvoker());
    }

    TPublishResult StartPreparedPipeline(
        const NYT::NApi::IClientPtr& pipelineClient,
        TDuration rpcTimeout,
        NYT::NFlow::TPipelineSpecPtr pipelineSpec,
        const TRunOptions& options,
        const THashMap<TString, TString>& secureParams,
        TRequestedCredentials requestedCredentials,
        TVector<TFile> files,
        TSessionPtr session,
        NYT::TCancelableContextPtr cancelationContext = NYT::New<NYT::TCancelableContext>(),
        NYT::NTransactionClient::TTransactionId transactionId = {}
    ) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        const auto& config = options.Config();
        auto runtimeCluster = config->GetRuntimeCluster();
        auto runtimeClusterToken = GetAuth(runtimeCluster, *config, *session);
        NPrivate::ThrowIfCanceled(cancelationContext);

        // Validate the new runtime client's configuration before stopping the previous run.
        Y_UNUSED(GetClient(runtimeCluster, runtimeClusterToken));

        TVector<TTempFileHandle> tempFiles;

        for (auto& file : files) {
            if (file.Disposition == EFileDisposition::InlineData) {
                auto& tempFile = tempFiles.emplace_back();

                auto fileOutput = TFileOutput(tempFile);
                fileOutput.Write(file.Content);

                file.Content = TString(tempFile.Name());
                file.Disposition = EFileDisposition::Path;
            }
        }

        auto workerConfig = MakeWorkerConfig(
            session->OperationOptions,
            *options.Config(),
            *ConfigClusters_,
            options.UserDataBlocks(),
            files,
            pipelineSpec,
            options.IsResultRun(),
            options.SessionId(),
            transactionId);

        const auto& pipelinePath = workerConfig["path"].AsString();

        auto setProgressOptions = TSession::TSetProgressOptions{
            .PublicId = options.PublicId(),
            .RuntimeCluster = runtimeCluster,
        };

        auto logsDirectory = config->_LogsDirectory.Get();
        YQL_ENSURE(logsDirectory, "Ytflow._LogsDirectory system setting is not set");

        NPrivate::InvokeCancelableAction(cancelationContext, BIND([&] {
            if (options.IsResultRun()) {
                return;
            }
            auto stopPreviousRun = BIND([
                this,
                this_ = TIntrusivePtr<IYtflowGateway>(this),
                pipelineClient = pipelineClient,
                pipelinePath,
                config,
                session,
                setProgressOptions,
                rpcTimeout
            ] (const NPrivate::TPreviousPipelineRun& previousRun) {
                return StopPreviousRun(
                    pipelineClient,
                    pipelinePath,
                    previousRun,
                    config,
                    session,
                    setProgressOptions,
                    rpcTimeout);
            }).AsyncVia(session->ThreadPool->GetInvoker());
            auto futureStop = FindPreviousRun(pipelineClient, config, session, rpcTimeout)
                .Apply(stopPreviousRun);
            NYT::NConcurrency::WaitFor(futureStop)
                .ThrowOnError();
        }));

        // TODO: improve scope restoration as it's not intuitive at all
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        auto secureVault = NYT::TNode::CreateMap()
            // TODO(ngc224): pass actual yt token, not ytflow one
            ("YT_TOKEN", runtimeClusterToken)
            (SecureParamsEnvironmentVariable,
                NYT::NYson::ConvertToYsonString(
                    NYT::NYTree::ConvertToNode(secureParams),
                    NYT::NYson::EYsonFormat::Text).ToString())
            ("YDB_TOKEN", requestedCredentials.YdbToken)
            // Surface the monium token under both env-var names so the worker
            // can read either. MONIUM_TOKEN is the primary (what the gRPC
            // monium driver consults first); SOLOMON_TOKEN is the legacy alias
            // kept for any consumer that still hard-codes the old name.
            ("MONIUM_TOKEN", requestedCredentials.MoniumToken)
            ("SOLOMON_TOKEN", requestedCredentials.MoniumToken);

        auto jobEnvironment = NYT::TNode::CreateMap()
            ("YQL_YTFLOW_LOGS_DIRECTORY", *logsDirectory);

        auto environment = THashMap<TString, TString>{
            {"YQL_YTFLOW_SECURE_VAULT", NYT::NodeToYsonString(secureVault)},
            {"YQL_YTFLOW_JOB_ENVIRONMENT", NYT::NodeToYsonString(jobEnvironment)},
            {"YT_PROXY_URL_ALIASING_CONFIG",
                NYT::NYson::ConvertToYsonString(
                    ConfigClusters_->GetProxyUrlAliasingRules()).ToString()},
            // TODO(ngc224): avoid excessive var passing
            {"YT_TOKEN", runtimeClusterToken}
        };

        NPrivate::InvokeCancelableAction(cancelationContext, BIND([&] {
            YQL_CLOG(INFO, ProviderYtflow)
                << "Setting runtime cluster setting on pipeline node...";

            NYT::NConcurrency::WaitFor(
                SetMeta(
                    pipelineClient,
                    workerConfig["path"].AsString(),
                    runtimeCluster,
                    /*operationId*/ {},
                    rpcTimeout))
                .ThrowOnError();
        }));

        // TODO: improve scope restoration as it's not intuitive at all
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        auto startWorkersConfig = PatchWorkerConfig(workerConfig, /*runVanilla*/ true);
        auto setupPipelineSpecConfig = PatchWorkerConfig(workerConfig, /*runVanilla*/ false, pipelineSpec);

        if (auto maybeDumpSpecToDirectory = config->_DumpPipelineSpecToDirectory.Get()) {
            auto configs = TVector{
                std::pair(startWorkersConfig, "start_workers_config.yson"),
                std::pair{setupPipelineSpecConfig, "setup_pipeline_spec_config.yson"},
                std::pair{setupPipelineSpecConfig["pipeline_spec"], "pipeline_spec.yson"}
            };

            for (const auto& [config, filename] : configs) {
                auto fileOutput = TFileOutput(*maybeDumpSpecToDirectory + '/' + filename);

                NYT::NodeToYsonStream(
                    config, &fileOutput, NYson::EYsonFormat::Pretty);
            }
        }

        auto runVanillaOperation = config->_RunVanillaOperation.Get();
        YQL_ENSURE(runVanillaOperation, "Ytflow._RunVanillaOperation system setting is not set");

        if (!*runVanillaOperation) {
            YQL_CLOG(INFO, ProviderYtflow) << "Skipping start of vanilla operation, _RunVanillaOperation pragma set to: "
                << *runVanillaOperation;

            auto operationResult = TPublishResult();
            operationResult.SetSuccess();

            return operationResult;
        }

        auto outputNode = NPrivate::InvokeCancelableAction(cancelationContext, BIND([&] {
            YQL_CLOG(INFO, ProviderYtflow) << "Starting operation...";
            session->SetProgress("Starting operation", setProgressOptions);

            return WorkerRunner_->Run(startWorkersConfig, environment);
        }));

        const auto& operationId = outputNode["operation_id"];
        YQL_ENSURE(operationId.IsString());

        YQL_CLOG(INFO, ProviderYtflow)
            << "Started vanilla operation with id "
            << operationId.AsString()
            << " on cluster " << runtimeCluster;

        setProgressOptions.OperationId = operationId.AsString();
        setProgressOptions.JobCount = workerConfig["controller_count"].AsUint64() +
            workerConfig["worker_count"].AsUint64();

        NPrivate::InvokeCancelableAction(cancelationContext, BIND([&] {
            YQL_CLOG(INFO, ProviderYtflow)
                << "Setting runtime cluster and operation id settings on pipeline node...";

            NYT::NConcurrency::WaitFor(
                SetMeta(
                    pipelineClient,
                    pipelinePath,
                    runtimeCluster,
                    *setProgressOptions.OperationId,
                    rpcTimeout))
                .ThrowOnError();
        }));

        // TODO: improve scope restoration as it's not intuitive at all
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(options.SessionId());

        NPrivate::InvokeCancelableAction(cancelationContext, BIND([&] {
            YQL_CLOG(INFO, ProviderYtflow) << "Starting pipeline...";
            session->SetProgress("Starting pipeline", setProgressOptions);

            WorkerRunner_->Run(setupPipelineSpecConfig, environment);

            YQL_CLOG(INFO, ProviderYtflow) << "Running pipeline...";
            session->SetProgress("Running pipeline", setProgressOptions);
        }));

        NPrivate::ThrowIfCanceled(cancelationContext);
        auto operationResult = TPublishResult();
        operationResult.SetSuccess();

        if (!options.IsResultRun()) {
            const auto& cluster = workerConfig["cluster_url"].AsString();
            operationResult.Task = TPipelineTask{
                .Cluster = cluster,
                .PipelinePath = pipelinePath,
            };
            try {
                if (auto link = NYT::NFlow::BuildPipelineUiGraphLink(std::string(cluster), pipelinePath)) {
                    operationResult.Task->Url = TString(link->Href);
                }
            } catch (const std::exception& ex) {
                YQL_CLOG(WARN, ProviderYtflow) << "Failed to build the Flow UI link: " << ex.what();
            }
        }

        return operationResult;
    }

    NYT::TFuture<void> StopPreviousRun(
        const NYT::NApi::IClientPtr& pipelineClient,
        const NYT::NYPath::TYPath& pipelinePath,
        const NPrivate::TPreviousPipelineRun& previousRun,
        const TYtflowSettings::TConstPtr& config,
        const TSessionPtr& session,
        const TSession::TSetProgressOptions& setProgressOptions,
        TDuration rpcTimeout
    ) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(session->Id);

        auto invoker = session->ThreadPool->GetInvoker();
        auto logCtx = NYql::NLog::CurrentLogContextPath();
        auto gracefulUpdate = config->GracefulUpdate.Get();
        YQL_ENSURE(gracefulUpdate, "Ytflow.GracefulUpdate pragma is not set");
        auto updateTimeout = config->UpdateTimeout.Get();
        YQL_ENSURE(updateTimeout, "Ytflow.UpdateTimeout pragma is not set");

        auto stopFuture = NYT::OKFuture;
        if (!previousRun.OperationIds.empty()) {
            if (*gracefulUpdate) {
                YQL_CLOG(INFO, ProviderYtflow) << "Stopping pipeline...";

                session->SetProgress("Stopping pipeline", setProgressOptions);

                NYT::NApi::TStopPipelineOptions stopPipelineOptions;
                stopPipelineOptions.Timeout = rpcTimeout;

                stopFuture = pipelineClient->StopPipeline(
                    pipelinePath, std::move(stopPipelineOptions));
            } else {
                YQL_CLOG(INFO, ProviderYtflow) << "Pausing pipeline...";

                session->SetProgress("Pausing pipeline", setProgressOptions);

                NYT::NApi::TPausePipelineOptions pausePipelineOptions;
                pausePipelineOptions.Timeout = rpcTimeout;

                stopFuture = pipelineClient->PausePipeline(
                    pipelinePath, std::move(pausePipelineOptions));
            }
            auto expectedStopState = *gracefulUpdate
                ? NYT::NFlow::EPipelineState::Stopped
                : NYT::NFlow::EPipelineState::Paused;
            stopFuture = stopFuture
                .Apply(BIND([=, waitTimeout = *updateTimeout] {
                    NYT::NFlow::WaitPipelineState(
                        pipelineClient,
                        pipelinePath,
                        expectedStopState,
                        waitTimeout,
                        rpcTimeout);
                }).AsyncVia(invoker))
                .Apply(BIND([
                    =,
                    this,
                    this_ = TIntrusivePtr<IYtflowGateway>(this)
                ] {
                    return StopOperations(
                        previousRun.OperationIds,
                        previousRun.RuntimeClient,
                        rpcTimeout,
                        logCtx,
                        invoker,
                        session,
                        setProgressOptions);
                }).AsyncVia(invoker));
        }

        if (!previousRun.MetadataAttribute) {
            return stopFuture;
        }
        return stopFuture.Apply(BIND([=, attribute = *previousRun.MetadataAttribute] {
            NYT::NApi::TRemoveNodeOptions removeNodeOptions;
            removeNodeOptions.Timeout = rpcTimeout;

            return pipelineClient->RemoveNode(
                NYT::Format("%v/@%v", pipelinePath, attribute),
                std::move(removeNodeOptions));
        }).AsyncVia(invoker));
    }

    NYT::TFuture<void> StopOperations(
        const TVector<NYT::NScheduler::TOperationId>& operationIds,
        NYT::NApi::IClientPtr runtimeClient,
        TDuration rpcTimeout,
        const std::pair<TString, TString>& logCtx,
        NYT::IInvokerPtr invoker,
        TSessionPtr session,
        TSession::TSetProgressOptions setProgressOptions
    ) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

        YQL_CLOG(INFO, ProviderYtflow) << "Stopping operations...";
        session->SetProgress("Stopping operation", setProgressOptions);

        TVector<NYT::TFuture<void>> futures;

        NYT::NApi::TAbortOperationOptions abortOperationOptions;
        abortOperationOptions.Timeout = rpcTimeout;

        for (const auto& operationId : operationIds) {
            auto future = runtimeClient->AbortOperation(
                operationId,
                abortOperationOptions)
                .Apply(BIND([=] (const NYT::TError& value) {
                    if (!value.IsOK() &&
                        value.GetNonTrivialCode() != NYT::NScheduler::EErrorCode::NoSuchOperation
                    ) {
                        return NYT::MakeFuture(value);
                    }

                    return NYT::OKFuture;
                }).AsyncVia(invoker));

            futures.push_back(future);
        }

        return NYT::AllSucceeded(std::move(futures))
            .Apply(BIND([=] {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                YQL_CLOG(INFO, ProviderYtflow) << "Stopped operations";
            }).AsyncVia(invoker));
    }

    NYT::TFuture<void> SetMeta(
        NYT::NApi::IClientPtr pipelineClient,
        TString pipelinePath,
        TString runtimeCluster,
        TMaybe<TString> operationId,
        TDuration rpcTimeout
    ) {
        auto ysonBuilder = NYT::NYTree::BuildYsonStringFluently()
            .BeginMap()
                .Item("runtime_cluster").Value(runtimeCluster);

        if (operationId) {
            ysonBuilder.Item("operation_id").Value(*operationId);
        }

        auto ysonString = ysonBuilder.EndMap();

        NYT::NApi::TSetNodeOptions setNodeOptions;
        setNodeOptions.Timeout = rpcTimeout;

        return pipelineClient->SetNode(
            NYT::Format(
                "%v/@%v",
                pipelinePath,
                NPrivate::VanillaInfoAttribute),
            ysonString,
            std::move(setNodeOptions));
    }

    NYT::TNode PatchWorkerConfig(
        const NYT::TNode& workerConfig,
        bool runVanilla,
        std::optional<NYT::NFlow::TPipelineSpecPtr> pipelineSpec = std::nullopt
    ) {
        auto patchedWorkerConfig = workerConfig;
        patchedWorkerConfig
            ("run_vanilla", runVanilla);

        if (pipelineSpec) {
            NYT::TNode pipelineSpecNode;
            NYT::TNodeBuilder nodeBuilder(&pipelineSpecNode);

            (*pipelineSpec)->Save(&nodeBuilder);

            patchedWorkerConfig
                ("pipeline_spec", pipelineSpecNode);
        }

        return patchedWorkerConfig;
    }

private:
    TYtflowServices Services_;
    TConfigClusters::TPtr ConfigClusters_;
    IYtClientsCachePtr YtClientsCache_;
    const IYtflowWorkerRunnerPtr WorkerRunner_;
    const NYT::NConcurrency::IThreadPoolPtr SessionCloseThreadPool_;

    ILogbrokerCmClientsCachePtr LogbrokerCmClientsCache_;
    IMoniumClientsCachePtr MoniumClientsCache_;

    THashMap<TString, TSessionPtr> Sessions_;
    TSpinLock SessionsLock_;
};

} // namespace NYql::NYtflow


namespace NYql {

IYtflowGateway::TPtr CreateYtflowGateway(const TYtflowServices& services)
{
    return MakeIntrusive<NYtflow::TYtflowGateway>(services);
}

} // namespace NYql
