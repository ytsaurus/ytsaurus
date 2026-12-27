#include "helpers.h"

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/flow/library/cpp/tables/context.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NTables::NTesting {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

TContextPtr CreateTablesContext(
    const IClientPtr& client,
    const TYPath& pipelinePath,
    const NLogging::TLogger& logger)
{
    auto context = New<TContext>();
    context->Client = client;
    context->PipelinePath = pipelinePath;
    context->LoadThroughputThrottler = New<TLoadThroughputThrottler>(
        CreateNamedUnlimitedThroughputThrottler("test", NProfiling::TProfiler()),
        logger,
        NProfiling::TProfiler());
    context->Logger = logger;
    context->Profiler = NProfiling::TProfiler();
    return context;
}

void CreatePipelineTable(
    const IClientPtr& client,
    const TYPath& pipelinePath,
    TStringBuf name,
    const TPipelineTableDefinition& definition)
{
    TCreateNodeOptions options;
    options.Attributes = BuildPipelineTableAttributes(definition);
    auto path = YPathJoin(pipelinePath, name);
    WaitFor(client->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();
    WaitFor(client->MountTable(path))
        .ThrowOnError();
}

void WaitUntilTableMounted(const IClientPtr& client, const TYPath& tablePath)
{
    WaitForPredicate(
        [&] {
            auto state = WaitFor(client->GetNode(tablePath + "/@tablet_state"))
                .ValueOrThrow();
            return NYTree::ConvertTo<std::string>(state) == "mounted";
        },
        /*iterationCount*/ 100,
        /*period*/ TDuration::MilliSeconds(500));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables::NTesting
