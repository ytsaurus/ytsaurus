#pragma once

#include "public.h"

#include <yt/yt/server/node/cluster_node/public.h>

#include <yt/yt/server/lib/hydra/public.h>

#include <yt/yt/client/misc/workload.h>

#include <yt/yt/core/actions/future.h>

#include <library/cpp/yt/memory/ref.h>

namespace NYT::NDataNode {

////////////////////////////////////////////////////////////////////////////////

struct TCreateJournalOptions
{
    TWorkloadDescriptor WorkloadDescriptor;
    bool EnableMultiplexing = false;
};

////////////////////////////////////////////////////////////////////////////////

//! Manages journal chunks stored at some specific location.
struct IJournalManager
    : public TRefCounted
{
    virtual void Initialize() = 0;

    virtual void Reconfigure(
        TJournalManagerConfigPtr config) = 0;

    virtual TFuture<NHydra::IFileChangelogPtr> OpenChangelog(
        TChunkId chunkId) = 0;

    virtual TFuture<NHydra::IFileChangelogPtr> CreateChangelog(
        TChunkId chunkId,
        const TCreateJournalOptions& options = {}) = 0;

    virtual TFuture<void> RemoveChangelog(
        const TJournalChunkPtr& chunk,
        bool enableMultiplexing) = 0;

    // Returns true if some records were skipped.
    virtual TFuture<bool> AppendMultiplexedRecords(
        TChunkId chunkId,
        int firstRecordId,
        TRange<TSharedRef> records,
        TFuture<void> splitResult)  = 0;

    virtual i64 EstimateMultiplexedChangelogSize(i64 payloadSize) const = 0;

    virtual bool IsChangelogSealed(TChunkId chunkId) const = 0;

    virtual TFuture<void> SealChangelog(const TJournalChunkPtr& chunk) = 0;
};

DEFINE_REFCOUNTED_TYPE(IJournalManager)

////////////////////////////////////////////////////////////////////////////////

IJournalManagerPtr CreateJournalManager(
    TJournalManagerConfigPtr config,
    TStoreLocation* location,
    TChunkContextPtr chunkContext,
    INodeMemoryTrackerPtr nodeMemoryTracker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDataNode

