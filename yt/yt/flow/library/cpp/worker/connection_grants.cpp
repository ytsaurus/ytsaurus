#include "connection_grants.h"

#include <yt/yt/flow/library/cpp/common/job_directory.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/coding/varint.h>

#include <limits>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TConnectionGrantsTag
{ };

} // namespace

TSharedRef SerializeConnectionGrants(TRange<TRange<TStreamGrant>> jobs)
{
    if (jobs.Empty()) {
        return {};
    }

    constexpr size_t MaxPairSize = MaxVarUint32Size + MaxVarUint64Size;
    size_t capacity = 0;
    for (auto limits : jobs) {
        const auto remaining = std::numeric_limits<size_t>::max() - capacity;
        const bool tooLarge = limits.size() > std::numeric_limits<ui32>::max() ||
            remaining < MaxVarUint32Size ||
            limits.size() > (remaining - MaxVarUint32Size) / MaxPairSize;

        THROW_ERROR_EXCEPTION_IF(tooLarge, "Connection grants are too large");

        capacity += MaxVarUint32Size + MaxPairSize * limits.size();
    }

    auto buffer = TSharedMutableRef::Allocate<TConnectionGrantsTag>(capacity, {.InitializeStorage = false});
    auto* current = buffer.Begin();
    for (auto limits : jobs) {
        current += WriteVarUint32(current, limits.size());
        for (auto [index, bytes] : limits) {
            YT_ASSERT(bytes > 0);
            current += WriteVarUint32(current, index);
            current += WriteVarUint64(current, bytes);
        }
    }

    return buffer.Slice(buffer.Begin(), current);
}

////////////////////////////////////////////////////////////////////////////////

i64* TConnectionGrants::TJob::Find(const TStreamId& streamId)
{
    if (Limits.Empty()) {
        return nullptr;
    }

    if (auto index = FindInputStreamIndex(InputStreamOrder, streamId)) {
        return &Limits[*index];
    }

    return nullptr;
}

void TConnectionGrants::Clear()
{
    JobIndexes_.clear();
    Jobs_.clear();
    Limits_.clear();
    HasGrants_ = false;
}

void TConnectionGrants::AddJob(TJobId jobId, TSharedRange<TStreamId> inputStreamOrder)
{
    if (!JobIndexes_.try_emplace(jobId, Jobs_.size()).second) {
        inputStreamOrder.Reset();
    }

    Jobs_.push_back({std::move(inputStreamOrder), {}});
}

void TConnectionGrants::RemoveJob(TJobId jobId)
{
    // A stopped job's row must still consume its section of an outstanding response.
    JobIndexes_.erase(jobId);
}

i64 TConnectionGrants::Decode(TRange<TSharedRef> attachments)
{
    try {
        THROW_ERROR_EXCEPTION_IF(attachments.size() != 2, "Invalid PushMessages attachment count: expected 2, actual %v",
            /*actual*/ attachments.size());

        auto count = DecodeLimits(attachments[1]);
        HasGrants_ = count != 0;
        return count;
    } catch (...) {
        Clear();
        throw;
    }
}

i64 TConnectionGrants::DecodeLimits(TRef buffer)
{
    THROW_ERROR_EXCEPTION_IF(buffer.Size() < Jobs_.size(), "Missing connection grant counts");

    size_t width = 0;
    for (const auto& job : Jobs_) {
        THROW_ERROR_EXCEPTION_IF(job.InputStreamOrder.size() > Limits_.max_size() - width, "Connection grant table is too large");

        width += job.InputStreamOrder.size();
    }

    Limits_.assign(width, 0);
    auto slots = TMutableRange<i64>(Limits_);
    const auto* current = buffer.Begin();
    const auto* end = buffer.End();
    auto readIndex = [&] {
        ui32 value;
        const auto size = ReadVarUint32(current, end, &value);

        THROW_ERROR_EXCEPTION_IF(size > static_cast<int>(MaxVarUint32Size), "Oversized varuint32 in connection grants");

        current += size;
        return value;
    };

    size_t offset = 0;
    i64 grantCount = 0;
    for (auto& job : Jobs_) {
        auto size = job.InputStreamOrder.size();
        job.Limits = slots.Slice(offset, offset + size);
        offset += size;

        const auto count = readIndex();

        THROW_ERROR_EXCEPTION_IF(count > size, "Invalid grant count for job: expected at most %v, actual %v",
            /*maximum*/ size,
            /*actual*/ count);

        grantCount += count;
        for (i64 grantIndex = 0; grantIndex < count; ++grantIndex) {
            const auto index = readIndex();

            THROW_ERROR_EXCEPTION_IF(index >= size, "Invalid stream grant index: expected less than %v, actual %v",
                /*bound*/ size,
                /*actual*/ index);
            THROW_ERROR_EXCEPTION_IF(job.Limits[index] != 0, "Duplicate stream grant index %v",
                /*streamIndex*/ index);

            ui64 bytes;
            const auto length = ReadVarUint64(current, end, &bytes);

            // Nine varint bytes hold exactly the 63 bits of a positive i64.
            THROW_ERROR_EXCEPTION_IF(length >= static_cast<int>(MaxVarUint64Size) || bytes == 0, "Invalid stream grant size");

            current += length;
            job.Limits[index] = bytes;
        }
    }

    THROW_ERROR_EXCEPTION_IF(current != end, "Trailing bytes in connection grants");

    return grantCount;
}

bool TConnectionGrants::IsDefinitelyEmpty() const
{
    return !HasGrants_ || JobIndexes_.empty();
}

TConnectionGrants::TJob* TConnectionGrants::FindJob(TJobId jobId)
{
    auto it = JobIndexes_.find(jobId);
    if (it == JobIndexes_.end()) {
        return nullptr;
    }

    return &Jobs_[it->second];
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
