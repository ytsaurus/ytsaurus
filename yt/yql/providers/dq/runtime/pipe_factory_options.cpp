#include "pipe_factory_options.h"

namespace NYql::NDq {

NTaskRunnerProxy::TPipeFactoryOptions MakePipeFactoryOptions(const NProto::TDqConfig::TYtBackend& backend)
{
    NTaskRunnerProxy::TPipeFactoryOptions options;
    options.EnableProportionalRunnerPool = backend.GetEnableProportionalRunnerPool();
    options.ProportionalRunnerPoolWindowSize = backend.GetProportionalRunnerPoolWindowSize();
    return options;
}

} // namespace NYql::NDq
