#pragma once

#include <yt/yql/providers/dq/config/config.pb.h>

#include <yt/yql/providers/dq/task_runner/tasks_runner_pipe.h>

namespace NYql::NDq {

NTaskRunnerProxy::TPipeFactoryOptions MakePipeFactoryOptions(const NProto::TDqConfig::TYtBackend& backend);

} // namespace NYql::NDq
