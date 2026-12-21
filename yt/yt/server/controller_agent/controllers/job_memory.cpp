#include "job_memory.h"

#include <yt/yt/server/controller_agent/helpers.h>

#include <yt/yt/ytlib/chunk_client/config.h>

#include <yt/yt/ytlib/scheduler/config.h>

#include <yt/yt/client/table_client/config.h>

#include <yt/yt/core/misc/config.h>
#include <yt/yt/core/misc/statistics.h>

#include <algorithm>

namespace NYT::NControllerAgent::NControllers {

using namespace NChunkClient;
using namespace NChunkPools;
using namespace NScheduler;
using namespace NStatisticPath;
using namespace NTableClient;

using NChunkClient::ChunkReaderMemorySize;

////////////////////////////////////////////////////////////////////////////////

//! Additive term for each job memory usage.
//! Accounts for job proxy process and other lightweight stuff.
static const i64 FootprintMemorySize = 128_MB;

static const i64 ChunkSpecOverhead = 1000;

////////////////////////////////////////////////////////////////////////////////

i64 GetFootprintMemorySize()
{
    return FootprintMemorySize;
}

i64 GetTotalTmpfsSize(const TUserJobSpec& spec)
{
    i64 totalTmpfsSize = 0;
    for (const auto& [_, volume] : spec.Volumes) {
        if (IsDiskRequestTmpfs(volume->DiskRequest)) {
            totalTmpfsSize += (*volume->DiskRequest)->DiskSpace;
        }
    }

    return totalTmpfsSize;
}

void ValidateUserJobTmpfsSize(const TUserJobSpec& spec)
{
    i64 totalTmpfsSize = GetTotalTmpfsSize(spec);
    if (totalTmpfsSize > spec.MemoryLimit) {
        THROW_ERROR_EXCEPTION("Total size of tmpfs volumes must be less than or equal to memory limit")
            .With("tmpfs_size", totalTmpfsSize)
            .With("memory_limit", spec.MemoryLimit);
    }
}

TLogDigestConfigPtr CreateUserJobMemoryDigestConfig(
    const TUserJobSpec& spec,
    bool enableAdaptiveTmpfsMemoryReserve,
    double relativePrecision)
{
    double lowerBound = spec.UserJobMemoryDigestLowerBound;
    double defaultValue = spec.UserJobMemoryDigestDefaultValue;
    if (spec.MemoryReserveFactor &&
        (*spec.MemoryReserveFactor == 1.0 || !spec.IgnoreMemoryReserveFactorLessThanOne))
    {
        lowerBound = defaultValue = *spec.MemoryReserveFactor;
    }

    // With adaptive tmpfs memory reserve enabled, capacity does not raise the reservation.
    // Actual process memory and tmpfs usage are checked together against memory_limit by the job proxy.
    double memoryDigestLowerLimit = std::min(
        1.0,
        static_cast<double>(std::max<i64>(
            enableAdaptiveTmpfsMemoryReserve ? 0 : GetTotalTmpfsSize(spec),
            1)) / spec.MemoryLimit);
    lowerBound = std::clamp(lowerBound, memoryDigestLowerLimit, 1.0);
    defaultValue = std::clamp(defaultValue, lowerBound, 1.0);

    auto config = New<TLogDigestConfig>();
    config->LowerBound = lowerBound;
    config->DefaultValue = defaultValue;
    config->UpperBound = 1.0;
    config->RelativePrecision = relativePrecision;
    return config;
}

std::optional<i64> FindUserJobMaxMemoryUsage(
    const TStatistics& statistics,
    const TUserJobSpec& spec,
    bool includeTmpfs)
{
    if (includeTmpfs) {
        if (auto total = FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP)) {
            return total;
        }
    }

    auto memory = FindNumericValue(statistics, "/user_job/max_memory"_SP);
    if (memory && includeTmpfs) {
        // COMPAT(pavook): Old job proxies report the two peaks separately. They may occur
        // at different times, so their sum is a conservative estimate.
        *memory += FindNumericValue(statistics, "/user_job/tmpfs_max_usage"_SP)
            .value_or(GetTotalTmpfsSize(spec));
    }

    return memory;
}

i64 GetUserJobMaxMemoryUsageForOverdraft(const TStatistics& statistics)
{
    if (auto total = FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP)) {
        return *total;
    }

    // NB(apollo1321): tmpfs is not accounted in max_memory.
    return
        FindNumericValue(statistics, "/user_job/max_memory"_SP).value_or(0) +
        FindNumericValue(statistics, "/user_job/tmpfs_max_usage"_SP).value_or(0);
}

i64 GetOutputWindowMemorySize(const TJobIOConfigPtr& ioConfig)
{
    return
        ioConfig->TableWriter->SendWindowSize +
        ioConfig->TableWriter->EncodeWindowSize;
}

i64 GetIntermediateOutputIOMemorySize(const TJobIOConfigPtr& ioConfig)
{
    auto result = GetOutputWindowMemorySize(ioConfig) +
        ioConfig->TableWriter->MaxBufferSize;

    return result;
}

i64 GetInputIOMemorySize(
    const TJobIOConfigPtr& ioConfig,
    const TChunkStripeStatistics& stat)
{
    if (stat.ChunkCount == 0)
        return 0;

    int concurrentReaders = std::min(stat.ChunkCount, ioConfig->TableReader->MaxParallelReaders);

    // Group can be overcommitted by one block.
    i64 groupSize = stat.MaxBlockSize + ioConfig->TableReader->GroupSize;
    i64 windowSize = std::max(stat.MaxBlockSize, ioConfig->TableReader->WindowSize);

    // Data weight here is upper bound on the cumulative size of uncompressed blocks.
    i64 bufferSize = std::min(stat.DataWeight, concurrentReaders * (windowSize + groupSize));
    // One block for table chunk reader.
    bufferSize += concurrentReaders * (ChunkReaderMemorySize + stat.MaxBlockSize);

    i64 maxBufferSize = std::max(ioConfig->TableReader->MaxBufferSize, 2 * stat.MaxBlockSize);

    i64 blockCacheSize = ioConfig->BlockCache->CompressedData->Capacity + ioConfig->BlockCache->UncompressedData->Capacity;

    return std::min(bufferSize, maxBufferSize) + stat.ChunkCount * ChunkSpecOverhead + blockCacheSize;
}

i64 GetSortInputIOMemorySize(const TChunkStripeStatistics& stat)
{
    static const double dataOverheadFactor = 0.05;

    if (stat.ChunkCount == 0)
        return 0;

    return static_cast<i64>(
        stat.DataWeight * (1 + dataOverheadFactor) +
        stat.ChunkCount * (ChunkReaderMemorySize + ChunkSpecOverhead));
}

////////////////////////////////////////////////////////////////////////////////

TOverrunTableWriteBufferMemoryInfo::TOverrunTableWriteBufferMemoryInfo(
    TJobId jobId,
    i64 reservedMemoryForJobProxyWithFixedBuffer,
    i64 reservedMemoryForJobProxyWithEstimatedBuffer)
    : JobId_(jobId)
    , ReservedMemoryForJobProxyWithFixedBuffer_(reservedMemoryForJobProxyWithFixedBuffer)
    , ReservedMemoryForJobProxyWithEstimatedBuffer_(reservedMemoryForJobProxyWithEstimatedBuffer)
{ }

std::strong_ordering TOverrunTableWriteBufferMemoryInfo::operator<=>(const TOverrunTableWriteBufferMemoryInfo& other) const
{
    auto relativeDifference = GetRelativeDifference();
    auto otherRelativeDifference = other.GetRelativeDifference();

    if (relativeDifference < otherRelativeDifference) {
        return std::strong_ordering::greater;
    } else if (relativeDifference > otherRelativeDifference) {
        return std::strong_ordering::less;
    } else {
        return GetJobId() <=> other.GetJobId();
    }
}

double TOverrunTableWriteBufferMemoryInfo::GetRelativeDifference() const
{
    if (ReservedMemoryForJobProxyWithFixedBuffer_ > 0) {
        double difference = ReservedMemoryForJobProxyWithEstimatedBuffer_ - ReservedMemoryForJobProxyWithFixedBuffer_;
        return difference / ReservedMemoryForJobProxyWithFixedBuffer_;
    } else {
        return 0;
    }
}

TJobId TOverrunTableWriteBufferMemoryInfo::GetJobId() const
{
    return JobId_;
}

i64 TOverrunTableWriteBufferMemoryInfo::GetReservedMemoryForJobProxyWithFixedBuffer() const
{
    return ReservedMemoryForJobProxyWithFixedBuffer_;
}

i64 TOverrunTableWriteBufferMemoryInfo::GetReservedMemoryForJobProxyWithEstimatedBuffer() const
{
    return ReservedMemoryForJobProxyWithEstimatedBuffer_;
}

void TOverrunTableWriteBufferMemoryInfo::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, JobId_);
    PHOENIX_REGISTER_FIELD(2, ReservedMemoryForJobProxyWithFixedBuffer_);
    PHOENIX_REGISTER_FIELD(3, ReservedMemoryForJobProxyWithEstimatedBuffer_);
}

PHOENIX_DEFINE_TYPE(TOverrunTableWriteBufferMemoryInfo);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
