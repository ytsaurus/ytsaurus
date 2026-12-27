#include "message_distributor_detail.h"

namespace NYT::NFlow::NWorker {

using namespace NRpc;

////////////////////////////////////////////////////////////////////////////////

IMessageDistributorPtr CreateMessageDistributor(
    IJobDirectoryPtr jobDirectory,
    IChannelFactoryPtr channelFactory,
    TStreamSpecStoragePtr streamSpecStorage,
    IStatusProfilerPtr statusProfiler)
{
    const auto distributor = New<TMessageDistributor>(
        std::move(jobDirectory),
        std::move(channelFactory),
        std::move(streamSpecStorage),
        std::move(statusProfiler));
    distributor->Initialize();
    return distributor;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
