#pragma once

#include "stream_inflight.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TStreamProgress
    : public NYTree::TYsonStruct
{
    i64 Epoch = -1;
    EStreamState State = EStreamState::Active;
    TSystemTimestamp SystemWatermark;
    TSystemTimestamp EventWatermark;

    REGISTER_YSON_STRUCT(TStreamProgress);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamProgress);

//! Current worker-local stream observations.
struct TStreamProgressReport
    : public NYTree::TYsonStruct
{
    EStreamState State = EStreamState::Active;
    TSystemTimestamp SystemWatermark;
    TSystemTimestamp EventWatermark;
    TInflightMetricsPtr InflightMetrics;
    std::optional<TSystemTimestamp> MinTriggerTimestamp;

    REGISTER_YSON_STRUCT(TStreamProgressReport);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamProgressReport);

struct TStreamStatus
    : public NYTree::TYsonStruct
{
    TStreamProgressPtr Progress;
    NTransactionClient::TTimestamp Time = NTransactionClient::NullTimestamp;
    TStreamInflightBounds Bounds;
    TInflightMetricsPtr InflightMetrics;
    std::optional<TSystemTimestamp> MinTriggerTimestamp;
    std::optional<TSystemTimestamp> ReadyWatermark;
    bool ReadyWatermarkUnknown{};

    REGISTER_YSON_STRUCT(TStreamStatus);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamStatus);

struct TPipelineStatus
    : public NYTree::TYsonStruct
{
    i64 Epoch = -1;
    THashMap<TStreamId, TStreamStatusPtr> Streams;
    THashMap<TComputationId, THashMap<TStreamId, TStreamStatusPtr>> ConsumerInputs;
    TStreamStatusPtr UnitedSourceStream;
    TStreamStatusPtr UnitedTimerStream;
    TStreamStatusPtr UnitedKeyVisitorStream;
    TStreamStatusPtr UnitedOutputStream;
    TStreamStatusPtr UnitedStream;
    TSystemTimestamp InputSystemWatermark;

    REGISTER_YSON_STRUCT(TPipelineStatus);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPipelineStatus);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
