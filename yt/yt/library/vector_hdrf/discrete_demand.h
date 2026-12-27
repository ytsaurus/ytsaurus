#pragma once

#include "job_resources.h"
#include "resource_vector.h"

#include <optional>
#include <utility>
#include <vector>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

//! One indivisible unit of an operation's demand, in absolute resources.
struct TDiscreteDemandStep
{
    TJobResources Resources;
    int Count = 0;
};

////////////////////////////////////////////////////////////////////////////////

//! Same unit expressed as a fraction of total cluster resources.
struct TDiscreteDemandStepShare
{
    TResourceVector Resources;
    int Count = 0;

    bool IsWithinBudget(
        const TResourceVector& remaining,
        const TResourceVector& epsilon) const;
};

////////////////////////////////////////////////////////////////////////////////

//! Step types in host order, addressed by stable indices.
//! Resource amounts must be nonnegative.
class TDiscreteDemand
{
public:
    TDiscreteDemand(
        const std::vector<TDiscreteDemandStep>& steps,
        const TJobResources& totalResourceLimits);

    TDiscreteDemand(const TDiscreteDemand&) = default;
    TDiscreteDemand& operator=(const TDiscreteDemand&) = default;
    TDiscreteDemand(TDiscreteDemand&& other) noexcept;
    TDiscreteDemand& operator=(TDiscreteDemand&& other) noexcept;

    bool IsEmpty() const;

    //! A nonempty demand can have all its remaining steps skipped for this round.
    bool HasBestStep() const;
    const TDiscreteDemandStepShare& GetBestStep() const;

    TResourceVector ConsumeBestStep();
    void SkipBestStep();
    void DiscardBestStep();

    //! Returns the number of step types, including exhausted ones.
    int GetStepCount() const;
    const TDiscreteDemandStepShare& GetStep(int index) const;

    //! Returns the componentwise minimum and maximum of the remaining step shares.
    //! An empty demand yields infinity and zero, respectively.
    std::pair<TResourceVector, TResourceVector> ComputeStepShareBounds() const;

    //! Consumes a positive number of the step's remaining identical units.
    void Consume(int index, int count);

    //! Keeps whole units in host order within |budget|, discarding the rest.
    void TrimToBudget(const TResourceVector& budget);

    //! Discards step types exceeding |budget| and reconsiders previously skipped steps.
    //! Returns whether the best step changed.
    bool FilterAndRestoreSteps(const TResourceVector& budget);

    //! Consumes units in host order within |budget| + |epsilon|.
    //! Returns the total share of the consumed units.
    //! Both arguments must be nonnegative.
    TResourceVector ConsumeFittingShare(
        const TResourceVector& budget,
        const TResourceVector& epsilon);

private:
    std::vector<TDiscreteDemandStepShare> Steps_;
    int NonExhaustedStepCount_ = 0;
    std::optional<int> BestStepIndex_;

    void SelectBestStep(int startIndex);

    TResourceVector PackSteps(
        const TResourceVector& budget,
        bool discardNonFitting);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
