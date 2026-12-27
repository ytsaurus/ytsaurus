#include "job_spec.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

void TJobSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_spec", &TThis::ComputationSpec);
    registrar.Parameter("extended_computation_spec", &TThis::ExtendedComputationSpec);
    registrar.Parameter("failure_handler_enabled", &TThis::FailureHandlerEnabled)
        .Default(false);
    registrar.Parameter("progress_mode", &TThis::ProgressMode)
        .Default(EProgressMode::Traverse);

    registrar.Parameter("job", &TThis::Job);
    registrar.Parameter("partition", &TThis::Partition);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicJobSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("dynamic_computation_spec", &TThis::DynamicComputationSpec);
    registrar.Parameter("dynamic_computation_partition_spec", &TThis::DynamicComputationPartitionSpec);
    registrar.Parameter("failure_handler", &TThis::FailureHandler)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
