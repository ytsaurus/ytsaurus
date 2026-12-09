#pragma once

#include <yt/yt/library/profiling/producer.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NYql {

// Counter values retain their derivative/gauge semantics. Source group labels use
// group_<depth>_<key> tags, separate from the counter_label and upper_bound metadata.
// Non-standard counter label keys are preserved in counter_label. Histograms are
// exported as non-cumulative /bucket series with an upper_bound tag (including +Inf).
// Gauge bucket values are converted directly from ui64 to double; derivative bucket
// values saturate at INT64_MAX, the largest value supported by ISensorWriter.
// Register with WithProducerRemoveSupport() to retire removed groups.
NYT::NProfiling::ISensorProducerPtr CreateDynamicCountersProducer(
    NMonitoring::TDynamicCounterPtr counters);

} // namespace NYql
