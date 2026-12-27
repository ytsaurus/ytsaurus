#pragma once

#include "access_logger.h"

#include <yt/yt/core/actions/callback.h>

#include <yt/yt/core/logging/log.h>

namespace NYT::NDynamicTableAccessLog {

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, AccessLogger, "Access");

////////////////////////////////////////////////////////////////////////////////

using TRecordWriter = TCallback<void(const TAccessLogRecord&)>;

IAccessLoggerPtr CreateAccessLogger(TAccessLoggerConfigPtr config, TRecordWriter recordWriter);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicTableAccessLog
