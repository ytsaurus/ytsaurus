#pragma once

#include "public.h"

#include <yt/yt/ytlib/queue_client/proto/queue_export.pb.h>

#include <yt/yt/client/queue_client/queue_export.h>

namespace NYT::NQueueClient {

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::TQueueExportSchedule* protoSchedule,
    const TQueueExportSchedule& schedule);

//! \note #TQueueExportSchedule has no default state, so #schedule must be constructed beforehand;
//! it is overwritten entirely.
void FromProto(
    TQueueExportSchedule* schedule,
    const NProto::TQueueExportSchedule& protoSchedule);

void ToProto(
    NProto::TQueueTabletExport* protoTabletExport,
    const TQueueTabletExport& tabletExport);

void FromProto(
    TQueueTabletExport* tabletExport,
    const NProto::TQueueTabletExport& protoTabletExport);

void ToProto(
    NProto::TQueueExportStaticTable* protoStaticTable,
    const TQueueExportStaticTable& staticTable);

void FromProto(
    TQueueExportStaticTable* staticTable,
    const NProto::TQueueExportStaticTable& protoStaticTable);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueClient
