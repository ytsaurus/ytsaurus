#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TStreamInflightBounds
    : public NYTree::TYsonStructLite
{
    bool Suspended{};
    bool Empty{};
    std::optional<TSystemTimestamp> MinSystemTimestamp;
    std::optional<TSystemTimestamp> MinEventTimestamp;

    bool operator==(const TStreamInflightBounds& other) const;

    REGISTER_YSON_STRUCT_LITE(TStreamInflightBounds);
    static void Register(TRegistrar registrar);
};

struct TFutureStreamInflight
{
    TStreamInflightBounds Bounds;
    //! Sources may omit metrics when they report only bounds.
    TInflightMetricsPtr Metrics;
};

//! Local bounds at the epoch commit timestamp or, for a skipped empty transaction, a fresh cluster timestamp.
struct TInflightPoint
    : public NYTree::TYsonStruct
{
    i64 Epoch{};
    NTransactionClient::TTimestamp CommitTimestamp;
    THashMap<TStreamId, TStreamInflightBounds> Bounds;
    std::optional<TSystemTimestamp> IdleTimestamp;
    std::optional<TSystemTimestamp> UnavailableTimestamp;

    REGISTER_YSON_STRUCT(TInflightPoint);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInflightPoint);

struct TInflightSample
{
    TInflightPointPtr Point;
    i64 Index = 0;
};

void AppendInflightSample(std::vector<TInflightSample>* history, TInflightPointPtr point, bool thin);

void MergeInflightBounds(TStreamInflightBounds* bounds, const TStreamInflightBounds& other);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
