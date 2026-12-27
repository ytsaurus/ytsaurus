#pragma once

#include <ydb-cpp-sdk/client/types/executor/executor.h>

namespace NYdb::inline V3::NTopic {

//! Creates an executor that runs tasks inline on the submitting thread.
IExecutor::TPtr CreateSyncExecutor();

} // namespace NYdb::NTopic
