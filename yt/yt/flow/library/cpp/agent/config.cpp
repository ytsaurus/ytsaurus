#include "config.h"

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

void TFlowAgentConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("snapshot_period", &TThis::SnapshotPeriod)
        .Default(TDuration::Minutes(5))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("poll_period", &TThis::PollPeriod)
        .Default(TDuration::Minutes(5))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("scan_batch_size", &TThis::ScanBatchSize)
        .Default(500)
        .GreaterThan(0);
    registrar.Parameter("poll_concurrency", &TThis::PollConcurrency)
        .Default(16)
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
