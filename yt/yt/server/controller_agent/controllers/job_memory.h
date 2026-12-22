#pragma once

#include "private.h"

#include <yt/yt/server/lib/chunk_pools/chunk_pool.h>

#include <yt/yt/ytlib/scheduler/public.h>

#include <yt/yt/core/misc/public.h>

namespace NYT::NControllerAgent::NControllers {

////////////////////////////////////////////////////////////////////////////////

i64 GetFootprintMemorySize();

i64 GetTotalTmpfsSize(const NScheduler::TUserJobSpec& spec);

void ValidateUserJobTmpfsSize(const NScheduler::TUserJobSpec& spec);

TLogDigestConfigPtr CreateUserJobMemoryDigestConfig(
    const NScheduler::TUserJobSpec& spec,
    bool enableAdaptiveTmpfsMemoryReserve,
    double relativePrecision);

// COMPAT(pavook): Falls back to separate peaks for old job proxies, and to tmpfs capacity if its usage is absent.
std::optional<i64> FindUserJobMaxMemoryUsage(
    const TStatistics& statistics,
    const NScheduler::TUserJobSpec& spec,
    bool includeTmpfs);

i64 GetUserJobMaxMemoryUsageForOverdraft(const TStatistics& statistics);

i64 GetInputIOMemorySize(
    const NScheduler::TJobIOConfigPtr& ioConfig,
    const NTableClient::TChunkStripeStatistics& stat);

i64 GetSortInputIOMemorySize(const NTableClient::TChunkStripeStatistics& stat);

i64 GetIntermediateOutputIOMemorySize(const NScheduler::TJobIOConfigPtr& ioConfig);

i64 GetOutputWindowMemorySize(const NScheduler::TJobIOConfigPtr& ioConfig);

////////////////////////////////////////////////////////////////////////////////

class TOverrunTableWriteBufferMemoryInfo
{
public:
    TOverrunTableWriteBufferMemoryInfo() = default;
    TOverrunTableWriteBufferMemoryInfo(const TOverrunTableWriteBufferMemoryInfo& other) = default;
    TOverrunTableWriteBufferMemoryInfo& operator=(const TOverrunTableWriteBufferMemoryInfo& other) = default;

    TOverrunTableWriteBufferMemoryInfo(
        TJobId jobId,
        i64 reservedMemoryForJobProxyWithFixedBuffer,
        i64 reservedMemoryForJobProxyWithEstimatedBuffer);

    TJobId GetJobId() const;
    i64 GetReservedMemoryForJobProxyWithFixedBuffer() const;
    i64 GetReservedMemoryForJobProxyWithEstimatedBuffer() const;
    double GetRelativeDifference() const;

    std::strong_ordering operator<=>(const TOverrunTableWriteBufferMemoryInfo& other) const;

private:
    TJobId JobId_;
    i64 ReservedMemoryForJobProxyWithFixedBuffer_ = 0;
    i64 ReservedMemoryForJobProxyWithEstimatedBuffer_ = 0;

    PHOENIX_DECLARE_TYPE(TOverrunTableWriteBufferMemoryInfo, 0x91e6b3f8);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
