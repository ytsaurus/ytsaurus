#pragma once

#include "public.h"

#include <library/cpp/containers/absl/flat_hash_map.h>

#include <library/cpp/yt/memory/ref.h>
#include <library/cpp/yt/memory/shared_range.h>

#include <util/generic/noncopyable.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

TSharedRef SerializeConnectionGrants(TRange<TRange<TStreamGrant>> jobs);

////////////////////////////////////////////////////////////////////////////////

//! Grants for one selection on a worker connection. Register jobs in request order
//! before sending the RPC, then decode its response before reading any limits.
class TConnectionGrants
    : private TMoveOnly
{
public:
    struct TJob
    {
        TSharedRange<TStreamId> InputStreamOrder;
        TMutableRange<i64> Limits;

        i64* Find(const TStreamId& streamId);
    };

    void Clear();
    void AddJob(TJobId jobId, TSharedRange<TStreamId> inputStreamOrder);
    void RemoveJob(TJobId jobId);

    //! Returns the encoded grant count. Throws and discards all grants on malformed input.
    i64 Decode(TRange<TSharedRef> attachments);

    bool IsDefinitelyEmpty() const;
    TJob* FindJob(TJobId jobId);

private:
    absl::flat_hash_map<TJobId, size_t, ::THash<TJobId>> JobIndexes_;
    std::vector<TJob> Jobs_;
    std::vector<i64> Limits_;
    bool HasGrants_ = false;

    i64 DecodeLimits(TRef buffer);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
