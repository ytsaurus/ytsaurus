#include "config.h"

namespace NYT::NDynamicTableAccessLog {

////////////////////////////////////////////////////////////////////////////////

void TAccessLoggerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("deduplication_period", &TThis::DeduplicationPeriod)
        .Default(TDuration::Minutes(5))
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicTableAccessLog
