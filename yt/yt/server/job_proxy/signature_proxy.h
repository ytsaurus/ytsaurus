#pragma once

#include "public.h"

#include <yt/yt/server/lib/exec_node/supervisor_service_proxy.h>

#include <yt/yt/client/signature/public.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

NSignature::ISignatureGeneratorPtr CreateProxySignatureGenerator(
    NExecNode::TSupervisorServiceProxy proxy,
    NJobTrackerClient::TJobId jobId);

NSignature::ISignatureValidatorPtr CreateProxySignatureValidator(
    NExecNode::TSupervisorServiceProxy proxy,
    NJobTrackerClient::TJobId jobId);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
