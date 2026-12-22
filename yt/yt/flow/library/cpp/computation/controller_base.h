#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/computation_controller.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/library/profiling/sensors_owner/sensors_owner.h>

#include <library/cpp/yt/memory/new.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TComputationControllerBase
    : public IComputationController
{
public:
    TComputationControllerBase(
        TComputationControllerContextPtr context,
        TDynamicComputationControllerContextPtr dynamicContext);

    void UpdateWatermarkState(TWatermarkStatePtr watermarkState) override;
    TWatermarkStatePtr GetWatermarkState() const;

    TComputationControllerContextPtr GetContext() const;
    TDynamicComputationControllerContextPtr GetDynamicContext() const;
    TComputationSpecPtr GetSpec() const;
    TDynamicComputationSpecPtr GetDynamicSpec() const;

    const TComputationId& GetComputationId() const;

    const TCancelableContextPtr& GetCancelableContext() const override;

    void UpdatePartitionStatuses(const TPartitionStatuses& statuses) override;
    THashMap<TPartitionId, NYTree::IMapNodePtr> BuildDynamicPartitionSpec(
        const std::vector<TPartitionPtr>& partitions) const override;

    void Init(IInitContextPtr initContext) override;
    void Sync() override;
    void Commit() override;

protected:
    const NLogging::TLogger Logger;

    void OnReconfigureFail(const TError& error) override;

protected:
    IComputationController::TParametersPtr GetParametersBase() const final;
    IComputationController::TDynamicParametersPtr GetDynamicParametersBase() const final;

private:
    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();
    TAtomicIntrusivePtr<TWatermarkState> WatermarkState_;

    const TComputationControllerContextPtr Context_;
    const IComputationController::TParametersPtr Parameters_;
    TAtomicIntrusivePtr<TDynamicComputationControllerContext> DynamicContext_;
    TAtomicIntrusivePtr<IComputationController::TDynamicParameters> DynamicParameters_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
