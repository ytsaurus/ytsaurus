#include "worker_tracker_service_proxy.h"

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

THeartbeatRequest::THeartbeatRequest()
    : NProto::TReqHeartbeat(Arena.get())
{ }

THeartbeatRequest::THeartbeatRequest(const THeartbeatRequest& other)
    : THeartbeatRequest()
{
    CopyFrom(other);
}

const TProtobufArenaPtr& THeartbeatRequest::GetSharedArena() const
{
    return Arena;
}

void THeartbeatRequest::AddRunningJob(const TWorkerJobStatusPtr& status)
{
    YT_VERIFY(status && status->GetArena() == Arena.get());

    mutable_running_jobs()->AddAllocated(status.get());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
