#pragma once

#include "file_cache.h"

#include <util/generic/list.h>

#include <memory>

namespace NYql::NTaskRunnerProxy {

// The pathname remains valid until the last owner (possibly an issued runner) releases it.
using TProportionalExecutable = std::shared_ptr<const TString>;

// A pending path is either the lease root awaiting discovery or a lease directory awaiting cleanup.
TList<TString> CleanAbandonedRunnerExecutableLeases(const TString& cacheDir);
// Process the first path. A root scan queues its candidates for later calls.
void RetryRunnerExecutableLeaseCleanup(const TString& cacheDir, TList<TString>* pending);

TProportionalExecutable AcquireProportionalExecutable(const IFileCache::TPtr& cache, const TString& objectId);

} // namespace NYql::NTaskRunnerProxy
