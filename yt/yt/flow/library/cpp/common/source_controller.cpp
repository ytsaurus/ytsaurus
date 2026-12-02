#include "source_controller.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void TExtendedSourcePartitionStatus::Register(TRegistrar registrar)
{
    registrar.Parameter("partition_status", &TThis::PartitionStatus);
    registrar.Parameter("partition_state", &TThis::PartitionState);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
