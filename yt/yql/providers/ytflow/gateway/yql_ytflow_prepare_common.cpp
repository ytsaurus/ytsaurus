#include "yql_ytflow_prepare_common.h"
#include "yql_ytflow_utils.h"

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>
#include <yt/yql/providers/ytflow/integration/interface/yql_ytflow_integration.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_utils.h>

#include <util/string/join.h>


namespace NYql::NYtflow::NPrepare::NPrivate {

using namespace NNodes;

NYT::TExponentialBackoffOptions GetResultCleanupBackoffOptions(const TYtflowSettings& config)
{
    const auto invocationCount = config._ResultCleanupBackoffInvocationCount.Get();
    YQL_ENSURE(invocationCount, "Ytflow._ResultCleanupBackoffInvocationCount system setting is not set");

    const auto minBackoff = config._ResultCleanupBackoffMin.Get();
    YQL_ENSURE(minBackoff, "Ytflow._ResultCleanupBackoffMin system setting is not set");

    const auto maxBackoff = config._ResultCleanupBackoffMax.Get();
    YQL_ENSURE(maxBackoff, "Ytflow._ResultCleanupBackoffMax system setting is not set");

    const auto backoffMultiplier = config._ResultCleanupBackoffMultiplier.Get();
    YQL_ENSURE(backoffMultiplier, "Ytflow._ResultCleanupBackoffMultiplier system setting is not set");

    const auto backoffJitter = config._ResultCleanupBackoffJitter.Get();
    YQL_ENSURE(backoffJitter, "Ytflow._ResultCleanupBackoffJitter system setting is not set");

    return {
        .InvocationCount = *invocationCount,
        .MinBackoff = *minBackoff,
        .MaxBackoff = *maxBackoff,
        .BackoffMultiplier = *backoffMultiplier,
        .BackoffJitter = *backoffJitter,
    };
}

void TPrepareAction::BeforeRequest() const
{ }

NYT::TFuture<void> TPrepareAction::AwaitRequests(TVector<NYT::TFuture<void>> futures) const
{
    return NYT::AllSucceeded(std::move(futures));
}

void TCancelableAction::InitCancelationContext(const NYT::TCancelableContextPtr& cancelationContext)
{
    YQL_ENSURE(cancelationContext, "Cancelation context is required for result preparation");
    CancelationContext = cancelationContext;
}

void TCancelableAction::BeforeRequest() const
{
    if (CancelationContext) {
        ::NYql::NYtflow::NPrivate::ThrowIfCanceled(CancelationContext);
    }
}

NYT::TFuture<void> TCancelableAction::AwaitRequests(TVector<NYT::TFuture<void>> futures) const
{
    return CancelationContext
        ? ::NYql::NYtflow::NPrivate::AwaitCompletion(std::move(futures), CancelationContext)
        : TPrepareAction::AwaitRequests(std::move(futures));
}

TString GetTemporaryPipelinePath(const TYtflowSettings& config, TStringBuf sessionId)
{
    return Join('/',
        config.GetPipelinePath(),
        YTFLOW_TEMPORARY_SUBDIRECTORY,
        TString("pipeline_") + sessionId);
}

TString GetResultOutputPath(const IYtflowGateway::TRunOptions& options, TStringBuf outputName)
{
    return Join('/',
        GetTemporaryPipelinePath(*options.Config(), options.SessionId()),
        YTFLOW_SUBDIRECTORY,
        "output_tables",
        outputName);
}

TString GetResultConsumerPath(const IYtflowGateway::TRunOptions& options)
{
    return Join('/',
        GetTemporaryPipelinePath(*options.Config(), options.SessionId()),
        YTFLOW_SUBDIRECTORY,
        YT_CONSUMERS_SUBDIRECTORY,
        DEFAULT_YT_CONSUMER_NAME);
}

TString GetResultLogbrokerConsumerPath(const IYtflowGateway::TRunOptions& options)
{
    TString directory;
    if (auto path = options.Config()->LogbrokerTmpPath.Get()) {
        YQL_ENSURE(!path->empty(), "Ytflow.LogbrokerTmpPath must not be empty");
        directory = *path;
    } else {
        auto consumer = options.Config()->LogbrokerConsumerPath.Get();
        YQL_ENSURE(consumer && !consumer->empty(),
            "Set Ytflow.LogbrokerTmpPath or Ytflow.LogbrokerConsumerPath for Logbroker results");

        auto lastSlashPos = consumer->rfind('/');
        if (lastSlashPos != TString::npos) {
            directory = consumer->substr(0, lastSlashPos);
        }
    }

    const auto name = TString("tmp_consumer_") + options.SessionId();
    return directory.empty()
        ? name
        : Join('/', directory, name);
}

bool TConfigMixin::IsResultRun() const
{
    return RunOptions.IsResultRun();
}

TString TResultRunConfigMixin::GetTemporaryPipelinePath() const
{
    const auto& runOptions = GetRunOptions();
    return NPrivate::GetTemporaryPipelinePath(*runOptions.Config(), runOptions.SessionId());
}

TString TResultRunConfigMixin::GetResultConsumerPath() const
{
    return NPrivate::GetResultConsumerPath(GetRunOptions());
}

TString TResultRunConfigMixin::GetResultLogbrokerConsumerPath() const
{
    return NPrivate::GetResultLogbrokerConsumerPath(GetRunOptions());
}

void VisitPersistentSourceSettings(
    const TExprNode::TPtr& root,
    TContext& prepareCtx,
    const TSettingsVisitor& visitor
) {
    auto extractSourceSettings = [&prepareCtx, &visitor](const TExprNode::TPtr& child) {
        auto maybeOp = TMaybeNode<TYtflowOpBase>(child);
        if (!maybeOp) {
            return true;
        }

        for (const auto& sink : maybeOp.Cast().Sources()) {
            auto maybePersistentSource = sink.Maybe<TYtflowPersistentSource>();
            if (!maybePersistentSource) {
                continue;
            }

            auto input = maybePersistentSource.Cast().Input();
            auto providerInput = input.Cast<TYtflowReadWrap>().Input();

            auto* ytflowIntegration = GetYtflowIntegration(
                providerInput.Ref(),
                *prepareCtx.RunOptions.Types());

            YQL_ENSURE(ytflowIntegration);

            ::google::protobuf::Any sourceSettings;
            ytflowIntegration->FillSourceSettings(
                providerInput.Ref(), sourceSettings, prepareCtx.ExprContext);

            visitor(sourceSettings);
        }

        return true;
    };

    ::NYql::NYtflow::NPrivate::VisitExprCurrentEpoch(root, extractSourceSettings);
}

void VisitPersistentSinkSettings(
    const TExprNode::TPtr& root,
    TContext& prepareCtx,
    const TSettingsVisitor& visitor
) {
    auto extractSinkSettings = [&prepareCtx, &visitor](const TExprNode::TPtr& child) {
        auto maybePersistentSink = TMaybeNode<TYtflowPersistentSink>(child);
        if (!maybePersistentSink) {
            return true;
        }

        auto write = maybePersistentSink.Cast().Write();
        auto providerInput = write.Cast<TYtflowWriteWrap>().Input();

        auto* ytflowIntegration = GetYtflowIntegration(
            providerInput.Ref(),
            *prepareCtx.RunOptions.Types());

        YQL_ENSURE(ytflowIntegration);

        ::google::protobuf::Any sinkSettings;
        ytflowIntegration->FillSinkSettings(
            providerInput.Ref(), sinkSettings, prepareCtx.ExprContext);

        visitor(sinkSettings);

        return true;
    };

    ::NYql::NYtflow::NPrivate::VisitExprCurrentEpoch(root, extractSinkSettings);
}

} // namespace NYql::NYtflow::NPrepare::NPrivate

namespace NYql::NYtflow::NPrepare {

DEFINE_REFCOUNTED_TYPE(IResultPrepareAction);

namespace {

class TResultPrepareAction
    : public IResultPrepareAction
    , public NPrivate::TCancelableAction
{
public:
    TResultPrepareAction(
        IYtClientsCachePtr ytClientsCache,
        ILogbrokerCmClientsCachePtr cmClientsCache,
        TString ydbToken)
        : YtPrepare(CreateResultYtPrepareAction(std::move(ytClientsCache)))
        , LogbrokerPrepare(CreateResultLogbrokerPrepareAction(std::move(cmClientsCache), std::move(ydbToken)))
    { }

    void Init(TExprNode::TPtr node, TContext& ctx) override
    {
        YQL_ENSURE(ctx.RunOptions.IsResultRun());
        InitCancelationContext(ctx.CancelationContext);
        YtPrepare->Init(node, ctx);
        LogbrokerPrepare->Init(node, ctx);
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        TVector<NYT::TFuture<void>> futures;
        for (const auto& action : {YtPrepare, LogbrokerPrepare}) {
            futures.push_back(WrapRequest(BIND([action, invoker] {
                return action->Run(invoker);
            })).AsyncVia(invoker).Run());
        }

        return AwaitRequests(std::move(futures));
    }

    NYT::TFuture<void> Cleanup(NYT::IInvokerPtr invoker) override
    {
        auto yt = BIND([action = YtPrepare, invoker] {
            return action->Cleanup(invoker);
        })
            .AsyncVia(invoker)
            .Run();
        auto lb = BIND([action = LogbrokerPrepare, invoker] {
            return action->Cleanup(invoker);
        })
            .AsyncVia(invoker)
            .Run();

        return NYT::AllSet(std::vector{yt, lb}).Apply(BIND([] (const std::vector<NYT::TError>& errors) {
            auto result = NYT::TError();
            for (const auto& error : errors) {
                if (!error.IsOK()) {
                    if (result.IsOK()) {
                        result = NYT::TError("Failed to clean up result resources");
                    }
                    result = result.With(error);
                }
            }
            return NYT::MakeFuture<void>(result);
        })).ToUncancelable();
    }

private:
    const IResultPrepareActionPtr YtPrepare;
    const IResultPrepareActionPtr LogbrokerPrepare;
};

} // anonymous namespace

IResultPrepareActionPtr CreateResultPrepareAction(
    IYtClientsCachePtr ytClientsCache,
    ILogbrokerCmClientsCachePtr cmClientsCache,
    TString ydbToken)
{
    return NYT::New<TResultPrepareAction>(
        std::move(ytClientsCache),
        std::move(cmClientsCache),
        std::move(ydbToken));
}

} // namespace NYql::NYtflow::NPrepare
