#include "connector_controllers.h"

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

namespace NYT::NFlow::NPartitioning {

////////////////////////////////////////////////////////////////////////////////

TSourceGroupProfilers::TSourceGroupProfilers(IStatusProfilerPtr root)
    : Root_(std::move(root))
{ }

IStatusProfilerPtr TSourceGroupProfilers::Get(const std::string& group)
{
    auto& profiler = Profilers_[group];
    if (!profiler) {
        profiler = Root_->WithPrefix(Format("/%v", group));
        profiler->Mute(Suppressed_.contains(group));
    }
    return profiler;
}

void TSourceGroupProfilers::SetSuppressed(const THashSet<std::string>& groups)
{
    if (Suppressed_ == groups) {
        return;
    }
    Suppressed_ = groups;
    for (const auto& [group, profiler] : Profilers_) {
        profiler->Mute(groups.contains(group));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPartitioning
