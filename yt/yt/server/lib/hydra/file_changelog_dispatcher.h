#pragma once

#include "public.h"

#include <yt/yt/server/lib/io/public.h>

#include <yt/yt/client/misc/workload.h>

#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NHydra {

////////////////////////////////////////////////////////////////////////////////

struct TFileChangelogCreateOptions
{
    TWorkloadDescriptor WorkloadDescriptor;
};

//! Provides a factory for creating new and opening existing file changelogs.
//! Manages a background thread that flushes changelogs.
struct IFileChangelogDispatcher
    : public TRefCounted
{
    //! Returns the invoker managed by the dispatcher.
    virtual IInvokerPtr GetInvoker() = 0;

    //! Asynchronously creates a new changelog.
    virtual TFuture<IFileChangelogPtr> CreateChangelog(
        int id,
        const std::string& path,
        const NProto::TChangelogMeta& meta,
        const TFileChangelogConfigPtr& config,
        TFileChangelogCreateOptions options = {}) = 0;

    //! Synchronously opens an existing changelog.
    virtual TFuture<IFileChangelogPtr> OpenChangelog(
        int id,
        const std::string& path,
        const TFileChangelogConfigPtr& config) = 0;

    //! Flushes all active changelogs owned by this dispatcher.
    virtual TFuture<void> FlushChangelogs() = 0;
};

DEFINE_REFCOUNTED_TYPE(IFileChangelogDispatcher)

////////////////////////////////////////////////////////////////////////////////

IFileChangelogDispatcherPtr CreateFileChangelogDispatcher(
    NIO::IIOEnginePtr ioEngine,
    IMemoryUsageTrackerPtr indexMemoryUsageTracker,
    std::string threadName,
    NProfiling::TProfiler profiler = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
