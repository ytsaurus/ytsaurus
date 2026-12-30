#include "resource_manager.h"

#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <yt/yql/providers/dq/global_worker_manager/coordination_helper.h>

#include <yql/essentials/utils/yql_panic.h>

#include <util/generic/algorithm.h>

#include <utility>

namespace NYql {
    using namespace NActors;

    size_t TResourceManagerOptions::GetTargetCapacity() const {
        const auto configuredWorkerCapacity = YtBackend.GetWorkerCapacity();
        YQL_ENSURE(configuredWorkerCapacity >= 0,
            "Negative DQ worker capacity " << configuredWorkerCapacity
                << " configured for cluster " << YtBackend.GetClusterName());
        const auto capacity = static_cast<ui64>(YtBackend.GetMaxJobs()) * Max(configuredWorkerCapacity, 1);
        YQL_ENSURE(std::in_range<size_t>(capacity),
            "DQ target capacity overflow while adding cluster " << YtBackend.GetClusterName());
        return static_cast<size_t>(capacity);
    }

    class TResourceManagerStub: public TActor<TResourceManagerStub> {
    public:
        TResourceManagerStub()
            : TActor<TResourceManagerStub>(&TResourceManagerStub::Handler)
        { }

        void Handler(STFUNC_SIG) {
            Y_UNUSED(ev);
        }
    };

    IActor* CreateResourceManager(const TResourceManagerOptions& options, const ICoordinationHelper::TPtr& coordinator) {
        Y_UNUSED(options);
#ifdef WIN32
        return new TResourceManagerStub();
#else
        IActor* CreateYtResourceManager(
            const TResourceManagerOptions& options,
            const ICoordinationHelper::TPtr& coordinator);
        return CreateYtResourceManager(options, coordinator);
#endif
    }


    NActors::IActor* CreateResourceUploader(const TResourceManagerOptions& options, const ICoordinationHelper::TPtr& coordinator) {
        Y_UNUSED(options);
#ifdef WIN32
        return new TResourceManagerStub();
#else
        IActor* CreateYtResourceUploader(
            const TResourceManagerOptions& options,
            const ICoordinationHelper::TPtr& coordinator);
        return CreateYtResourceUploader(options, coordinator);
#endif
    }

    NActors::IActor* CreateResourceDownloader(const TResourceManagerOptions& options, const ICoordinationHelper::TPtr& coordinator) {
        Y_UNUSED(options);
#ifdef WIN32
        return new TResourceManagerStub();
#else
        IActor* CreateYtResourceDownloader(
            const TResourceManagerOptions& options, const ICoordinationHelper::TPtr& coordinator);
        return CreateYtResourceDownloader(options, coordinator);
#endif
    }

    NActors::IActor* CreateResourceCleaner(const TResourceManagerOptions& options, const TIntrusivePtr<ICoordinationHelper>& coordinator) {
        Y_UNUSED(options);
#ifdef WIN32
        return new TResourceManagerStub();
#else
        IActor* CreateYtResourceCleaner(
            const TResourceManagerOptions& options,
            const TIntrusivePtr<ICoordinationHelper>& coordinator);
        return CreateYtResourceCleaner(options, coordinator);
#endif
    }
}
