#pragma once

#include "yql_ytflow_prepare.h"
#include "yql_ytflow_utils.h"

#include <yt/yt/core/misc/config.h>

#include <google/protobuf/any.pb.h>


namespace NYql::NYtflow::NPrepare::NPrivate {

TString GetTemporaryPipelinePath(const TYtflowSettings& config, TStringBuf sessionId);
TString GetResultOutputPath(const IYtflowGateway::TRunOptions& options, TStringBuf outputName);
TString GetResultConsumerPath(const IYtflowGateway::TRunOptions& options);
TString GetResultLogbrokerConsumerPath(const IYtflowGateway::TRunOptions& options);

NYT::TExponentialBackoffOptions GetResultCleanupBackoffOptions(const TYtflowSettings& config);

class TPrepareAction
    : public virtual IAction
{
public:
    template <class TResult, class... TArgs>
    auto WrapRequest(NYT::TCallback<TResult(TArgs...)> request) const;

    virtual void BeforeRequest() const;

    virtual NYT::TFuture<void> AwaitRequests(TVector<NYT::TFuture<void>> futures) const;
};

class TCancelableAction
    : public virtual TPrepareAction
{
public:
    void BeforeRequest() const override;

    NYT::TFuture<void> AwaitRequests(TVector<NYT::TFuture<void>> futures) const override;

protected:
    void InitCancelationContext(const NYT::TCancelableContextPtr& cancelationContext);

private:
    NYT::TCancelableContextPtr CancelationContext;
};

class TConfigMixin
    : public virtual NYT::TRefCounted
{
public:
    void Init(TContext& prepareCtx)
    {
        RunOptions = prepareCtx.RunOptions;
        YtTokenResolver = prepareCtx.YtTokenResolver;
        Credentials = prepareCtx.Credentials;
    }

    TYtflowSettings::TConstPtr GetConfig() const
    {
        return RunOptions.Config();
    }

    TString GetSessionId() const
    {
        return RunOptions.SessionId();
    }

    TString GetCluster() const
    {
        auto value = GetConfig()->Cluster.Get();
        YQL_ENSURE(value, "Ytflow.Cluster pragma is not set");
        return *value;
    }

    TString GetPipelinePath() const
    {
        return GetConfig()->GetPipelinePath();
    }

protected:
    bool IsResultRun() const;

    const IYtflowGateway::TRunOptions& GetRunOptions() const
    {
        return RunOptions;
    }

    const IYtTokenResolver::TPtr& GetYtTokenResolver() const
    {
        return YtTokenResolver;
    }

    const TCredentials& GetCredentials() const
    {
        return *Credentials;
    }

private:
    IYtflowGateway::TRunOptions RunOptions;
    IYtTokenResolver::TPtr YtTokenResolver;
    TCredentials::TPtr Credentials;
};

class TResultRunConfigMixin
    : public virtual TConfigMixin
{
protected:
    TString GetTemporaryPipelinePath() const;
    TString GetResultConsumerPath() const;
    TString GetResultLogbrokerConsumerPath() const;
};

using TSettingsVisitor = std::function<void (const ::google::protobuf::Any&)>;

void VisitPersistentSourceSettings(
    const TExprNode::TPtr& root,
    TContext& prepareCtx,
    const TSettingsVisitor& visitor);

void VisitPersistentSinkSettings(
    const TExprNode::TPtr& root,
    TContext& prepareCtx,
    const TSettingsVisitor& visitor);

} // namespace NYql::NYtflow::NPrepare::NPrivate

#define YQL_YTFLOW_PREPARE_COMMON_INL_H_
#include "yql_ytflow_prepare_common-inl.h"
#undef YQL_YTFLOW_PREPARE_COMMON_INL_H_
