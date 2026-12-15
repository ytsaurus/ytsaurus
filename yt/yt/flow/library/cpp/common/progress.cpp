#include "progress.h"

#include "traverse.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void TStreamProgress::Register(TRegistrar registrar)
{
    registrar.Parameter("epoch", &TThis::Epoch)
        .Default(-1);
    registrar.Parameter("state", &TThis::State)
        .Default(EStreamState::Active);
    registrar.Parameter("system_watermark", &TThis::SystemWatermark)
        .Default(ZeroSystemTimestamp);
    registrar.Parameter("event_watermark", &TThis::EventWatermark)
        .Default(ZeroSystemTimestamp);
}

void TStreamProgressReport::Register(TRegistrar registrar)
{
    registrar.Parameter("state", &TThis::State)
        .Default(EStreamState::Active);
    registrar.Parameter("system_watermark", &TThis::SystemWatermark)
        .Default(ZeroSystemTimestamp);
    registrar.Parameter("event_watermark", &TThis::EventWatermark)
        .Default(ZeroSystemTimestamp);
    registrar.Parameter("inflight_metrics", &TThis::InflightMetrics)
        .DefaultNew();
    registrar.Parameter("min_trigger_timestamp", &TThis::MinTriggerTimestamp)
        .Default();
}

void TStreamStatus::Register(TRegistrar registrar)
{
    registrar.Parameter("progress", &TThis::Progress)
        .DefaultNew();
    registrar.Parameter("time", &TThis::Time)
        .Default(NTransactionClient::NullTimestamp);
    registrar.Parameter("bounds", &TThis::Bounds)
        .Default();
    registrar.Parameter("inflight_metrics", &TThis::InflightMetrics)
        .DefaultNew();
    registrar.Parameter("min_trigger_timestamp", &TThis::MinTriggerTimestamp)
        .Default();
    registrar.Parameter("ready_watermark", &TThis::ReadyWatermark)
        .Default();
    registrar.Parameter("ready_watermark_unknown", &TThis::ReadyWatermarkUnknown)
        .Default(false);
}

void TPipelineStatus::Register(TRegistrar registrar)
{
    registrar.Parameter("epoch", &TThis::Epoch)
        .Default(-1);
    registrar.Parameter("streams", &TThis::Streams)
        .Default();
    registrar.Parameter("consumer_inputs", &TThis::ConsumerInputs)
        .Default();
    registrar.Parameter("united_source_stream", &TThis::UnitedSourceStream)
        .DefaultNew();
    registrar.Parameter("united_timer_stream", &TThis::UnitedTimerStream)
        .DefaultNew();
    registrar.Parameter("united_key_visitor_stream", &TThis::UnitedKeyVisitorStream)
        .DefaultNew();
    registrar.Parameter("united_output_stream", &TThis::UnitedOutputStream)
        .DefaultNew();
    registrar.Parameter("united_stream", &TThis::UnitedStream)
        .DefaultNew();
    registrar.Parameter("input_system_watermark", &TThis::InputSystemWatermark)
        .Default(ZeroSystemTimestamp);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
