#include "controller_base.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TComputationControllerBase::TComputationControllerBase(
    TComputationControllerContextPtr context,
    TDynamicComputationControllerContextPtr dynamicContext)
    : Logger(context->Logger)
    , Context_(std::move(context))
    , Parameters_(DynamicPointerCast<IComputationController::TParameters>(TRegistry::Get()->ParseComputationParameters(Context_->ComputationSpec)))
    , DynamicContext_(std::move(dynamicContext))
    , DynamicParameters_(DynamicPointerCast<IComputationController::TDynamicParameters>(
        TRegistry::Get()->ParseDynamicComputationParameters(Context_->ComputationSpec, DynamicContext_.Acquire()->DynamicComputationSpec)))
{
    YT_VERIFY(Parameters_);
    YT_VERIFY(DynamicParameters_);
    if (Context_->Invoker) {
        Context_->Invoker = GetCancelableContext()->CreateInvoker(Context_->Invoker);
    }
    SubscribeReconfigured(BIND([this] (const TDynamicComputationControllerContextPtr& dynamicContext) {
        DynamicContext_ = dynamicContext;
        DynamicParameters_ = DynamicPointerCast<IComputationController::TDynamicParameters>(
            TRegistry::Get()->ParseDynamicComputationParameters(Context_->ComputationSpec, dynamicContext->DynamicComputationSpec));
    }));
}

TComputationControllerContextPtr TComputationControllerBase::GetContext() const
{
    return Context_;
}

TDynamicComputationControllerContextPtr TComputationControllerBase::GetDynamicContext() const
{
    return DynamicContext_.Acquire();
}

TComputationSpecPtr TComputationControllerBase::GetSpec() const
{
    return Context_->ComputationSpec;
}

TDynamicComputationSpecPtr TComputationControllerBase::GetDynamicSpec() const
{
    return DynamicContext_.Acquire()->DynamicComputationSpec;
}

IComputationController::TParametersPtr TComputationControllerBase::GetParametersBase() const
{
    return Parameters_;
}

IComputationController::TDynamicParametersPtr TComputationControllerBase::GetDynamicParametersBase() const
{
    return DynamicParameters_.Acquire();
}

const TComputationId& TComputationControllerBase::GetComputationId() const
{
    return Context_->ComputationId;
}

const TCancelableContextPtr& TComputationControllerBase::GetCancelableContext() const
{
    return CancelableContext_;
}

void TComputationControllerBase::OnReconfigureFail(const TError& error)
{
    Stop(error);
}

void TComputationControllerBase::Init(IInitContextPtr /*initContext*/)
{ }

void TComputationControllerBase::Sync()
{ }

void TComputationControllerBase::Commit()
{ }

void TComputationControllerBase::UpdateWatermarkState(TWatermarkStatePtr watermarkState)
{
    WatermarkState_ = std::move(watermarkState);
}

TWatermarkStatePtr TComputationControllerBase::GetWatermarkState() const
{
    return WatermarkState_.Acquire();
}

void TComputationControllerBase::UpdatePartitionStatuses(const TPartitionStatuses& /*statuses*/)
{ }

THashMap<TPartitionId, NYTree::IMapNodePtr> TComputationControllerBase::BuildDynamicPartitionSpec(
    const std::vector<TPartitionPtr>& /*partitions*/) const
{
    return {};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
