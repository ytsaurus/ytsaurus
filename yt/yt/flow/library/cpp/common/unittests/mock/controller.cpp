#include "controller.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class TInterface>
const TCancelableContextPtr& TControllerMockBase<TInterface>::GetCancelableContext() const
{
    return CancelableContext_;
}

template <class TInterface>
void TControllerMockBase<TInterface>::Init(IInitContextPtr /*context*/)
{ }

template <class TInterface>
void TControllerMockBase<TInterface>::Sync()
{ }

template <class TInterface>
void TControllerMockBase<TInterface>::Commit()
{ }

template <class TInterface>
void TControllerMockBase<TInterface>::UpdatePartitionStatuses(const typename TInterface::TPartitionStatuses& /*statuses*/)
{ }

template class TControllerMockBase<IComputationController>;
template class TControllerMockBase<ISourceController>;
template class TControllerMockBase<ISinkController>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
