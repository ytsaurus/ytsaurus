#pragma once

#include <yt/yt/library/vector_hdrf/unittests/mock/fair_share_update_mock.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

//! The share of a whole cluster, so that a share of |ratio| in every meaningful component is |Unit * ratio|.
inline constexpr TResourceVector Unit = {1.0, 1.0, 0.0, 1.0, 0.0};

////////////////////////////////////////////////////////////////////////////////

class TFairShareUpdateTest
    : public testing::Test
{
protected:
    bool IsLeaf(const TCompositeElement* element) const;

    TRootElementMockPtr CreateRootElement();

    TPoolElementMockPtr CreateSimplePool(
        std::string id,
        std::optional<double> strongGuaranteeCpu = std::nullopt,
        double weight = 1.0);

    TPoolElementMockPtr CreateGpuPool(
        std::string id,
        int strongGuaranteeGpu,
        std::optional<double> strongGuaranteeCpu = std::nullopt);

    TPoolElementMockPtr CreateIntegralPool(
        std::string id,
        EIntegralGuaranteeType type,
        double flowCpu,
        std::optional<double> burstCpu = std::nullopt,
        std::optional<double> strongGuaranteeCpu = std::nullopt,
        double weight = 1.0);

    TPoolElementMockPtr CreateBurstPool(
        std::string id,
        double flowCpu,
        double burstCpu,
        std::optional<double> strongGuaranteeCpu = std::nullopt,
        double weight = 1.0);

    TPoolElementMockPtr CreateRelaxedPool(
        std::string id,
        double flowCpu,
        std::optional<double> strongGuaranteeCpu = std::nullopt,
        double weight = 1.0);

    TOperationElementMockPtr CreateOperation(std::string id);

    TOperationElementMockPtr CreateOperation(
        TCompositeElementMock* parent,
        const TJobResources& resourceDemand = {},
        const TJobResources& resourceUsage = {});

    TOperationElementMockPtr CreateGangOperation(
        TCompositeElementMock* parent,
        const TJobResources& resourceDemand = {},
        const TJobResources& resourceUsage = {});

    TJobResources CreateTotalResourceLimitsWith100CPU();

    TResourceVolume GetHugeVolume();

    TJobResources GetOnePercentOfCluster();

    virtual TTestFairShareUpdateOptions GetOptions();

    TFairShareUpdateContext DoFairShareUpdate(
        const TJobResources& totalResourceLimits,
        const TRootElementMockPtr& rootElement,
        const TTestFairShareUpdateOptions& testOptions);

    TFairShareUpdateContext DoFairShareUpdate(
        const TJobResources& totalResourceLimits,
        const TRootElementMockPtr& rootElement);

    // TODO(eshcherbin): Remove this method in favour of the previous one.
    TFairShareUpdateContext DoFairShareUpdate(
        const TJobResources& totalResourceLimits,
        const TRootElementMockPtr& rootElement,
        TInstant now,
        std::optional<TInstant> previousUpdateTime = std::nullopt);

private:
    int OperationIndex_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

#define EXPECT_RV_NEAR(vector1, vector2) \
    EXPECT_THAT(vector2, ResourceVectorNear(vector1, 1e-7))

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf

#define FAIR_SHARE_UPDATE_TEST_INL_H_
#include "fair_share_update_test-inl.h"
#undef FAIR_SHARE_UPDATE_TEST_INL_H_
