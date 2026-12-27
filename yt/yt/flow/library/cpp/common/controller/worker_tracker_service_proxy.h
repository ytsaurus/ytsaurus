#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/controller/proto/worker_tracker_service.pb.h>

#include <yt/yt/core/rpc/client.h>

#include <google/protobuf/arena.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct THeartbeatRequestArena
{
    const TProtobufArenaPtr Arena = std::make_shared<google::protobuf::Arena>();
};

// The arena must outlive the protobuf base, including during asynchronous serialization.
class THeartbeatRequest
    : private THeartbeatRequestArena
    , public NProto::TReqHeartbeat
{
public:
    THeartbeatRequest();
    THeartbeatRequest(const THeartbeatRequest& other);

    const TProtobufArenaPtr& GetSharedArena() const;
    void AddRunningJob(const TWorkerJobStatusPtr& status);
};

////////////////////////////////////////////////////////////////////////////////

class TWorkerTrackerServiceProxy
    : public NRpc::TProxyBase
{
public:
    DEFINE_RPC_PROXY(TWorkerTrackerServiceProxy, WorkerTrackerService,
        .SetProtocolVersion(1));

    DEFINE_RPC_PROXY_METHOD(NProto, Handshake);
    DEFINE_RPC_PROXY_METHOD_GENERIC(Heartbeat, THeartbeatRequest, NProto::TRspHeartbeat);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
