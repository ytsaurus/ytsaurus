#pragma once

#include <library/cpp/yson/node/node.h>
#include <library/cpp/yt/memory/intrusive_ptr.h>
#include <library/cpp/yt/memory/ref_counted.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <memory>


namespace NYql {

class TYtflowStaticGatewayConfig;

} // namespace NYql


namespace NYql::NYtflow {

DECLARE_REFCOUNTED_STRUCT(IYtflowWorkerRunner);

struct IYtflowWorkerRunner
    : public NYT::TRefCounted
{
    virtual NYT::TNode Run(
        const NYT::TNode& config,
        const THashMap<TString, TString>& environment) = 0;
};

DEFINE_REFCOUNTED_TYPE(IYtflowWorkerRunner);

IYtflowWorkerRunnerPtr CreateYtflowWorkerRunner(
    std::shared_ptr<TYtflowStaticGatewayConfig> config);

} // namespace NYql::NYtflow
