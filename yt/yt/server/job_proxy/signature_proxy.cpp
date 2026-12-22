#include "signature_proxy.h"

#include <yt/yt/client/signature/generator.h>
#include <yt/yt/client/signature/signature.h>
#include <yt/yt/client/signature/validator.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

namespace NYT::NJobProxy {

using namespace NConcurrency;
using namespace NExecNode;
using namespace NJobTrackerClient;
using namespace NRpc;
using namespace NSignature;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TProxySignatureGenerator
    : public ISignatureGenerator
{
public:
    TProxySignatureGenerator(TSupervisorServiceProxy proxy, TJobId jobId)
        : Proxy_(std::move(proxy))
        , JobId_(jobId)
    { }

private:
    const TSupervisorServiceProxy Proxy_;
    const TJobId JobId_;

    void Resign(const TSignaturePtr& signature) const final
    {
        auto request = Proxy_.GenerateSignature();
        ToProto(request->mutable_job_id(), JobId_);
        request->set_payload(signature->Payload());
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();
        FromProto(signature.Get(), response->signature());
    }
};

class TProxySignatureValidator
    : public ISignatureValidator
{
public:
    TProxySignatureValidator(TSupervisorServiceProxy proxy, TJobId jobId)
        : Proxy_(std::move(proxy))
        , JobId_(jobId)
    { }

    TFuture<bool> Validate(const TSignaturePtr& signature) const final
    {
        auto request = Proxy_.ValidateSignature();
        ToProto(request->mutable_job_id(), JobId_);
        ToProto(request->mutable_signature(), *signature);
        return request->Invoke()
            .Apply(BIND([] (const TSupervisorServiceProxy::TErrorOrRspValidateSignaturePtr& response) {
                return response.ValueOrThrow()->valid();
            }));
    }

private:
    const TSupervisorServiceProxy Proxy_;
    const TJobId JobId_;
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ISignatureGeneratorPtr CreateProxySignatureGenerator(
    TSupervisorServiceProxy proxy,
    TJobId jobId)
{
    return New<TProxySignatureGenerator>(std::move(proxy), jobId);
}

ISignatureValidatorPtr CreateProxySignatureValidator(
    TSupervisorServiceProxy proxy,
    TJobId jobId)
{
    return New<TProxySignatureValidator>(std::move(proxy), jobId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
