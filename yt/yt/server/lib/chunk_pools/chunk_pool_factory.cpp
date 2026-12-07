#include <yt/yt/server/lib/chunk_pools/input_stream.h>
#include <yt/yt/server/lib/chunk_pools/ordered_chunk_pool.h>
#include <yt/yt/server/lib/chunk_pools/unordered_chunk_pool.h>

#include <yt/yt/server/lib/controller_agent/job_size_constraints.h>

#include <yt/yt/ytlib/chunk_pools/chunk_pool_factory.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <library/cpp/yt/misc/numeric_helpers.h>

namespace NYT::NChunkPools {
namespace {

using namespace NControllerAgent;
using namespace NLogging;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

static const i64 InfiniteCount = std::numeric_limits<i64>::max() / 4;
static const int InfinitePartitionCount = std::numeric_limits<int>::max() / 4;
static const i64 InfiniteWeight = std::numeric_limits<i64>::max() / 4;
static const i64 InfiniteSize = std::numeric_limits<i64>::max() / 4;
static const double SliceDataWeightMultiplier = 0.51;

////////////////////////////////////////////////////////////////////////////////

class TPartitionTablesJobSizeConstraints
    : public IJobSizeConstraints
{
public:
    TPartitionTablesJobSizeConstraints() = default;

    TPartitionTablesJobSizeConstraints(
        std::optional<i64> dataWeightPerPartition,
        std::optional<i64> compressedDataSizePerPartition,
        std::optional<int> maxPartitionCount,
        i64 inputDataWeight,
        i64 inputCompressedDataSize)
        : InputDataWeight_(inputDataWeight)
        , InputCompressedDataSize_(inputCompressedDataSize)
        , DataWeightPerPartition_(dataWeightPerPartition)
        , CompressedDataSizePerPartition_(compressedDataSizePerPartition)
        , MaxPartitionCount_(maxPartitionCount)
    { }

    bool CanAdjustDataWeightPerJob() const override
    {
        return IsExplicitJobCount();
    }

    bool IsExplicitJobCount() const override
    {
        return MaxPartitionCount_.has_value();
    }

    int GetJobCount() const override
    {
        return MaxPartitionCount_.value_or(InfinitePartitionCount);
    }

    bool ForceAllowJobInterruption() const override
    {
        return false;
    }

    i64 GetDataWeightPerJob() const override
    {
        auto requestedDataWeight = DataWeightPerPartition_.value_or(InfiniteWeight);
        if (MaxPartitionCount_) {
            if (InputDataWeight_ > 0) {
                return std::max(requestedDataWeight, DivCeil<i64>(InputDataWeight_, *MaxPartitionCount_));
            }
            return InfiniteWeight;
        }
        return requestedDataWeight;
    }

    i64 GetPrimaryDataWeightPerJob() const override
    {
        return InfiniteWeight;
    }

    i64 GetMaxDataSlicesPerJob() const override
    {
        return InfiniteCount;
    }

    i64 GetMaxDataWeightPerJob() const override
    {
        return InfiniteWeight;
    }

    i64 GetMaxPrimaryDataWeightPerJob() const override
    {
        return InfiniteWeight;
    }

    i64 GetCompressedDataSizePerJob() const override
    {
        auto requestedSize = CompressedDataSizePerPartition_.value_or(InfiniteSize);
        if (MaxPartitionCount_) {
            if (InputCompressedDataSize_ > 0) {
                return std::max(requestedSize, DivCeil<i64>(InputCompressedDataSize_, *MaxPartitionCount_));
            }
            return InfiniteSize;
        }
        return requestedSize;
    }

    i64 GetPrimaryCompressedDataSizePerJob() const override
    {
        return InfiniteSize;
    }

    i64 GetMaxCompressedDataSizePerJob() const override
    {
        return InfiniteSize;
    }

    i64 GetMaxPrimaryCompressedDataSizePerJob() const override
    {
        return InfiniteSize;
    }

    i64 GetInputSliceDataWeight() const override
    {
        return DataWeightPerPartition_
            ? std::clamp<i64>(SliceDataWeightMultiplier * (*DataWeightPerPartition_), 1, (*DataWeightPerPartition_))
            : InfiniteWeight;
    }

    i64 GetInputSliceRowCount() const override
    {
        return InfiniteCount;
    }

    std::optional<i64> GetBatchRowCount() const override
    {
        return {};
    }

    i64 GetForeignSliceDataWeight() const override
    {
        return 0;
    }

    std::optional<double> GetSamplingRate() const override
    {
        return std::nullopt;
    }

    std::optional<ui64> GetSamplingSeed() const override
    {
        return std::nullopt;
    }

    i64 GetSamplingDataWeightPerJob() const override
    {
        YT_ABORT();
    }

    i64 GetSamplingPrimaryDataWeightPerJob() const override
    {
        YT_ABORT();
    }

    double GetDataWeightPerJobRetryFactor() const override
    {
        return 2.0;
    }

    i64 GetMaxBuildRetryCount() const override
    {
        return 5;
    }

    void UpdateInputDataWeight(i64 inputDataWeight) override
    {
        InputDataWeight_ = inputDataWeight;
    }

    void UpdatePrimaryInputDataWeight(i64 /*inputDataWeight*/) override
    {
        YT_ABORT();
    }

    void UpdateInputCompressedDataSize(i64 compressedDataSize) override
    {
        InputCompressedDataSize_ = compressedDataSize;
    }

    void UpdateInputPrimaryCompressedDataSize(i64 /*compressedDataSize*/) override
    {
        YT_ABORT();
    }

    void Save(TSaveContext& /*context*/) const override
    {
        YT_ABORT();
    }

    void Load(TLoadContext& /*context*/) override
    {
        YT_ABORT();
    }

private:
    i64 InputDataWeight_ = 0;
    i64 InputCompressedDataSize_ = 0;
    std::optional<i64> DataWeightPerPartition_;
    std::optional<i64> CompressedDataSizePerPartition_;
    std::optional<int> MaxPartitionCount_;
};


DEFINE_REFCOUNTED_TYPE(TPartitionTablesJobSizeConstraints)

////////////////////////////////////////////////////////////////////////////////

IJobSizeConstraintsPtr CreateJobSizeConstraints(
    std::optional<i64> dataWeightPerPartition,
    std::optional<i64> compressedDataSizePerPartition,
    std::optional<int> maxPartitionCount,
    i64 inputDataWeight,
    i64 inputCompressedDataSize)
{
    return New<TPartitionTablesJobSizeConstraints>(
        dataWeightPerPartition,
        compressedDataSizePerPartition,
        maxPartitionCount,
        inputDataWeight,
        inputCompressedDataSize);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

IChunkPoolPtr CreateChunkPool(
    ETablePartitionMode partitionMode,
    std::optional<i64> dataWeightPerPartition,
    std::optional<i64> compressedDataSizePerPartition,
    std::optional<int> maxPartitionCount,
    i64 inputDataWeight,
    i64 inputCompressedDataSize,
    TLogger logger)
{
    auto jobSizeConstraints = CreateJobSizeConstraints(
        dataWeightPerPartition,
        compressedDataSizePerPartition,
        maxPartitionCount,
        inputDataWeight,
        inputCompressedDataSize);

    switch (partitionMode) {
        case ETablePartitionMode::Ordered:
            return CreateOrderedChunkPool(
                TOrderedChunkPoolOptions{
                    .MaxTotalSliceCount = InfiniteCount,
                    .MinTeleportChunkSize = InfiniteWeight,
                    .JobSizeConstraints = jobSizeConstraints,
                    .EnablePeriodicYielder = true,
                    .ShouldSliceByRowIndices = true,
                    .Logger = std::move(logger),
                },
                TInputStreamDirectory());

        case ETablePartitionMode::Sorted:
            THROW_ERROR_EXCEPTION("Sorted partitioning is not supported yet");

        case ETablePartitionMode::Unordered:
            return CreateUnorderedChunkPool(
                TUnorderedChunkPoolOptions{
                    .JobSizeConstraints = jobSizeConstraints,
                    .RowBuffer = New<TRowBuffer>(),
                    .Logger = std::move(logger),
                },
                TInputStreamDirectory());

        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkPools
