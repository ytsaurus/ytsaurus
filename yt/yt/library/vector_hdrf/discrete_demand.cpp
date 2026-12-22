#include "discrete_demand.h"

#include <yt/yt/library/numeric/binary_search.h>

#include <library/cpp/yt/assert/assert.h>

#include <iterator>
#include <utility>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

namespace {

int ComputeFittingStepCount(
    const TDiscreteDemandStepShare& step,
    const TResourceVector& allocatedShare,
    const TResourceVector& budget)
{
    auto fits = [&] (const int count) {
        return Dominates(budget, allocatedShare + step.Resources * count);
    };

    return IntegerInverseLowerBound(/*lo*/ 0, /*hi*/ step.Count, fits);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool TDiscreteDemandStepShare::IsWithinBudget(
    const TResourceVector& remaining,
    const TResourceVector& epsilon) const
{
    return DominatesIgnoringZeros(remaining + epsilon, Resources);
}

////////////////////////////////////////////////////////////////////////////////

TDiscreteDemand::TDiscreteDemand(
    const std::vector<TDiscreteDemandStep>& steps,
    const TJobResources& totalResourceLimits)
{
    Steps_.reserve(steps.size());

    for (const auto& step : steps) {
        if (step.Count <= 0 || !Dominates(totalResourceLimits, step.Resources)) {
            continue;
        }

        Steps_.push_back(TDiscreteDemandStepShare{
            .Resources = TResourceVector::FromJobResources(step.Resources, totalResourceLimits),
            .Count = step.Count,
        });
    }

    NonExhaustedStepCount_ = std::ssize(Steps_);
    SelectBestStep(/*startIndex*/ 0);
}

TDiscreteDemand::TDiscreteDemand(TDiscreteDemand&& other) noexcept
    : Steps_(std::move(other.Steps_))
    , NonExhaustedStepCount_(std::exchange(other.NonExhaustedStepCount_, 0))
    , BestStepIndex_(std::exchange(other.BestStepIndex_, std::nullopt))
{ }

TDiscreteDemand& TDiscreteDemand::operator=(TDiscreteDemand&& other) noexcept
{
    if (this != &other) {
        Steps_ = std::move(other.Steps_);
        NonExhaustedStepCount_ = std::exchange(other.NonExhaustedStepCount_, 0);
        BestStepIndex_ = std::exchange(other.BestStepIndex_, std::nullopt);
    }

    return *this;
}

bool TDiscreteDemand::IsEmpty() const
{
    return NonExhaustedStepCount_ == 0;
}

bool TDiscreteDemand::HasBestStep() const
{
    return BestStepIndex_.has_value();
}

const TDiscreteDemandStepShare& TDiscreteDemand::GetBestStep() const
{
    YT_VERIFY(BestStepIndex_);

    return Steps_[*BestStepIndex_];
}

TResourceVector TDiscreteDemand::ConsumeBestStep()
{
    auto resources = GetBestStep().Resources;
    Consume(*BestStepIndex_, /*count*/ 1);
    return resources;
}

void TDiscreteDemand::SkipBestStep()
{
    YT_VERIFY(BestStepIndex_);

    SelectBestStep(*BestStepIndex_ + 1);
}

void TDiscreteDemand::DiscardBestStep()
{
    YT_VERIFY(BestStepIndex_);

    int index = *BestStepIndex_;
    Consume(index, Steps_[index].Count);
}

int TDiscreteDemand::GetStepCount() const
{
    return std::ssize(Steps_);
}

const TDiscreteDemandStepShare& TDiscreteDemand::GetStep(const int index) const
{
    YT_VERIFY(index >= 0 && index < GetStepCount());

    return Steps_[index];
}

std::pair<TResourceVector, TResourceVector> TDiscreteDemand::ComputeStepShareBounds() const
{
    auto minShare = TResourceVector::Infinity();
    auto maxShare = TResourceVector::Zero();
    if (IsEmpty()) {
        return {minShare, maxShare};
    }

    for (const auto& step : Steps_) {
        if (step.Count <= 0) {
            continue;
        }

        minShare = TResourceVector::Min(minShare, step.Resources);
        maxShare = TResourceVector::Max(maxShare, step.Resources);
    }

    return {minShare, maxShare};
}

void TDiscreteDemand::Consume(const int index, const int count)
{
    YT_VERIFY(index >= 0 && index < GetStepCount());

    auto& step = Steps_[index];

    YT_VERIFY(count > 0 && count <= step.Count);

    step.Count -= count;

    if (step.Count == 0) {
        --NonExhaustedStepCount_;
        if (BestStepIndex_ == index) {
            SelectBestStep(index + 1);
        }
    }
}

void TDiscreteDemand::TrimToBudget(const TResourceVector& budget)
{
    PackSteps(budget + TResourceVector::Epsilon(), /*discardNonFitting*/ true);
}

bool TDiscreteDemand::FilterAndRestoreSteps(const TResourceVector& budget)
{
    auto previousStepIndex = BestStepIndex_;
    BestStepIndex_.reset();

    for (int index = 0; index < GetStepCount(); ++index) {
        const auto& step = Steps_[index];
        if (step.Count <= 0) {
            continue;
        }

        if (!DominatesIgnoringZeros(budget, step.Resources)) {
            Consume(index, step.Count);
        } else if (!BestStepIndex_) {
            BestStepIndex_ = index;
        }
    }

    return previousStepIndex != BestStepIndex_;
}

TResourceVector TDiscreteDemand::ConsumeFittingShare(
    const TResourceVector& budget,
    const TResourceVector& epsilon)
{
    return PackSteps(budget + epsilon, /*discardNonFitting*/ false);
}

void TDiscreteDemand::SelectBestStep(const int startIndex)
{
    for (int index = startIndex; index < GetStepCount(); ++index) {
        if (Steps_[index].Count > 0) {
            BestStepIndex_ = index;
            return;
        }
    }

    BestStepIndex_.reset();
}

TResourceVector TDiscreteDemand::PackSteps(
    const TResourceVector& budget,
    const bool discardNonFitting)
{
    TResourceVector packedShare;
    for (int index = 0; index < GetStepCount(); ++index) {
        const auto& step = Steps_[index];
        int fittingCount = ComputeFittingStepCount(step, packedShare, budget);
        if (fittingCount > 0) {
            packedShare += step.Resources * fittingCount;
        }

        int countToConsume = discardNonFitting
            ? step.Count - fittingCount
            : fittingCount;
        if (countToConsume > 0) {
            Consume(index, countToConsume);
        }
    }

    return packedShare;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
