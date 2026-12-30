#pragma once

#include "public.h"

#include <yt/yt/flow/extensions/static_table_export/group_by_system_timestamp/writer_resource.h>

namespace NYT::NFlow::NDetail {

////////////////////////////////////////////////////////////////////////////////

TStaticTableExportRowParser CreateStaticTableExportRowParser(
    const TSinkContextPtr& context,
    const TProcessFunctionStaticTableExportParametersPtr& parameters,
    const IStaticTableExportPartitionSourcePtr& source);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDetail
