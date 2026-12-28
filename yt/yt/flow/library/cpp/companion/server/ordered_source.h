#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/core/actions/callback.h>

#include <yt/yt/core/ytree/public.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

struct TOrderedSourceContext
{
    std::vector<std::string> SourceIdentity;
    NYTree::IMapNodePtr Parameters;
};

using NCompanion::TOrderedSourcePartitionInfo;
using NCompanion::TOrderedSourcePartitionQuery;
using NCompanion::TOrderedSourceReadRequest;
using TOrderedSourceRecord = NCompanion::TOrderedSourceRecord<TPayload>;

struct TOrderedSourceReadBatch
{
    //! Shared by all payloads in #Records.
    NTableClient::TTableSchemaPtr Schema;
    std::vector<TOrderedSourceRecord> Records;
};

////////////////////////////////////////////////////////////////////////////////

//! One instance handles one RPC. Callbacks run on cancelable fibers and may use
//! #NConcurrency::WaitFor() to await asynchronous work.
struct IHostedOrderedSource
    : public virtual TRefCounted
{
    //! Whether re-reading an available offset reproduces its payload, metadata and heartbeat
    //! status across process restarts and changes of batch boundaries.
    virtual bool IsReplayStable() const = 0;

    virtual std::vector<int> ListPartitions() = 0;
    virtual TOrderedSourcePartitionInfo DescribePartition(const TOrderedSourcePartitionQuery& query) = 0;

    //! Returns at most the requested number of contiguous records. The first
    //! offset may be above the requested start if the source was trimmed.
    //! The server can shorten the batch to fit the byte limit.
    virtual TOrderedSourceReadBatch Read(const TOrderedSourceReadRequest& request) = 0;

    //! Advances monotonically and returns the confirmed exclusive offset.
    virtual i64 AdvanceConsumer(int partitionIndex, i64 targetOffset) = 0;
};

DEFINE_REFCOUNTED_TYPE(IHostedOrderedSource)

using TOrderedSourceFactory = TCallback<IHostedOrderedSourcePtr(const TOrderedSourceContext&)>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
