#include "protobuf_helpers.h"

#include <yt/yt/core/misc/protobuf_helpers.h>

namespace NYT::NQueueClient {

using namespace NChunkClient;
using namespace NTransactionClient;

using NYT::ToProto;
using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::TQueueExportSchedule* protoSchedule,
    const TQueueExportSchedule& schedule)
{
    switch (schedule.GetType()) {
        case EQueueExportScheduleType::CronExpression:
            protoSchedule->set_cron_expression(schedule.GetCronExpression().Underlying());
            break;
        case EQueueExportScheduleType::Period:
            protoSchedule->set_period(ToProto(schedule.GetPeriod()));
            break;
    }
}

void FromProto(
    TQueueExportSchedule* schedule,
    const NProto::TQueueExportSchedule& protoSchedule)
{
    switch (protoSchedule.value_case()) {
        case NProto::TQueueExportSchedule::kCronExpression:
            *schedule = TQueueExportSchedule(FromProto<TQueueExportCronExpression>(protoSchedule.cron_expression()));
            break;
        case NProto::TQueueExportSchedule::kPeriod:
            *schedule = TQueueExportSchedule(FromProto<TDuration>(protoSchedule.period()));
            break;
        case NProto::TQueueExportSchedule::VALUE_NOT_SET:
            THROW_ERROR_EXCEPTION("Queue export schedule is not set");
    }
}

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::TQueueTabletExport* protoTabletExport,
    const TQueueTabletExport& tabletExport)
{
    protoTabletExport->set_start_offset(tabletExport.StartOffset);
    protoTabletExport->set_finish_offset(tabletExport.FinishOffset);
    protoTabletExport->set_chunk_count(tabletExport.ChunkCount);
    protoTabletExport->set_max_timestamp(ToProto(tabletExport.MaxTimestamp));
    ToProto(protoTabletExport->mutable_last_chunk(), tabletExport.LastChunk);
}

void FromProto(
    TQueueTabletExport* tabletExport,
    const NProto::TQueueTabletExport& protoTabletExport)
{
    tabletExport->StartOffset = protoTabletExport.start_offset();
    tabletExport->FinishOffset = protoTabletExport.finish_offset();
    tabletExport->ChunkCount = protoTabletExport.chunk_count();
    tabletExport->MaxTimestamp = FromProto<TTimestamp>(protoTabletExport.max_timestamp());
    tabletExport->LastChunk = FromProto<TChunkId>(protoTabletExport.last_chunk());
}

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::TQueueExportStaticTable* protoStaticTable,
    const TQueueExportStaticTable& staticTable)
{
    protoStaticTable->set_start_timestamp(ToProto(staticTable.StartTimestamp));
    protoStaticTable->set_finish_timestamp(ToProto(staticTable.FinishTimestamp));
    ToProto(protoStaticTable->mutable_tablets(), staticTable.Tablets);
    protoStaticTable->set_table_name(staticTable.TableName);
    if (!staticTable.Error.IsOK()) {
        ToProto(protoStaticTable->mutable_error(), staticTable.Error);
    }
}

void FromProto(
    TQueueExportStaticTable* staticTable,
    const NProto::TQueueExportStaticTable& protoStaticTable)
{
    staticTable->StartTimestamp = FromProto<TTimestamp>(protoStaticTable.start_timestamp());
    staticTable->FinishTimestamp = FromProto<TTimestamp>(protoStaticTable.finish_timestamp());
    FromProto(&staticTable->Tablets, protoStaticTable.tablets());
    staticTable->TableName = protoStaticTable.table_name();
    staticTable->Error = protoStaticTable.has_error()
        ? FromProto<TError>(protoStaticTable.error())
        : TError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueClient
