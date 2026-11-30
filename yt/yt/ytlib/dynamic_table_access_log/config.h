#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NDynamicTableAccessLog {

////////////////////////////////////////////////////////////////////////////////

struct TAccessLoggerConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    TDuration DeduplicationPeriod;

    REGISTER_YSON_STRUCT(TAccessLoggerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAccessLoggerConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicTableAccessLog
