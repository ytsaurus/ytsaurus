#pragma once

#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/key.h>

#include <initializer_list>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

inline void SetPivots(const TJobStatusPtr& job, std::initializer_list<TKey> keys)
{
    using NYT::ToProto;

    auto* metrics = job->mutable_input_metrics()->mutable_global();
    metrics->clear_pivots();
    for (const auto& key : keys) {
        ToProto(metrics->add_pivots(), key.Underlying());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
