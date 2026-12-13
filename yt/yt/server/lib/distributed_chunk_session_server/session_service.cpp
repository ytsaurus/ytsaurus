#include "session_service.h"

#include "session_manager.h"
#include "sequencer.h"
#include "private.h"

#include <yt/yt/ytlib/distributed_chunk_session_client/service_proxy.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/chunk_client/session_id.h>

#include <yt/yt/client/api/config.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/core/rpc/service_detail.h>

namespace NYT::NDistributedChunkSessionServer {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NDistributedChunkSessionClient;
using namespace NNodeTrackerClient;
using namespace NRpc;
using namespace NYTree;
using namespace NYson;

using NTableClient::NProto::TDataBlockMeta;
using NApi::NNative::IConnectionPtr;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TDistributedChunkSessionService
    : public TServiceBase
{
public:
    TDistributedChunkSessionService(
        IInvokerPtr invoker,
        IConnectionPtr connection)
        : TServiceBase(
            invoker,
            TDistributedChunkSessionServiceProxy::GetDescriptor(),
            DistributedChunkSessionServiceLogger())
        , NodeDirectory_(connection->GetNodeDirectory())
        , DistributedChunkSessionManager_(
            CreateDistributedChunkSessionManager(
                std::move(invoker),
                std::move(connection)))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StartSession));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PingSession));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(WriteRecord)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FinishSession));
    }

private:
    const TNodeDirectoryPtr NodeDirectory_;
    const IDistributedChunkSessionManagerPtr DistributedChunkSessionManager_;

    DECLARE_RPC_SERVICE_METHOD(NDistributedChunkSessionClient::NProto, StartSession)
    {
        auto sessionId = FromProto<TSessionId>(request->session_id());
        auto targets = FromProto<TChunkReplicaWithMediumList>(request->chunk_replicas());

        auto options = ConvertTo<TJournalChunkWriterOptionsPtr>(TYsonStringBuf(request->journal_chunk_writer_options()));
        auto config = ConvertTo<TJournalChunkWriterConfigPtr>(TYsonStringBuf(request->journal_chunk_writer_config()));

        auto sessionTimeout = FromProto<TDuration>(request->session_timeout());

        context->AnnotateRequest()
            .With("SessionId", sessionId)
            .With("Targets", targets)
            .With("SessionTimeout", sessionTimeout);

        if (options->ErasureCodec != NErasure::ECodec::None) {
            THROW_ERROR_EXCEPTION("Distributed chunk sessions require replicated journal chunks");
        }

        NodeDirectory_->MergeFrom(request->node_directory());

        // The targets are not confirmed on master until the journal writer opens.
        for (auto target : targets) {
            auto nodeId = target.GetNodeId();
            THROW_ERROR_EXCEPTION_IF(
                !NodeDirectory_->FindDescriptor(nodeId),
                NNodeTrackerClient::EErrorCode::NoSuchNode,
                "Missing descriptor for write target node %v",
                nodeId);
        }

        auto asyncResult = DistributedChunkSessionManager_->StartSession(
            sessionId,
            sessionTimeout,
            std::move(targets),
            std::move(options),
            std::move(config));

        context->ReplyFrom(std::move(asyncResult));
    }

    DECLARE_RPC_SERVICE_METHOD(NDistributedChunkSessionClient::NProto, PingSession)
    {
        auto sessionId = FromProto<TSessionId>(request->session_id());

        context->AnnotateRequest()
            .With("SessionId", sessionId);

        auto sequencer = DistributedChunkSessionManager_
            ->RenewSessionLeaseAndGetSequencerOrThrow(sessionId);
        ToProto(response->mutable_progress(), sequencer->GetProgress());

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NDistributedChunkSessionClient::NProto, WriteRecord)
    {
        auto sessionId = FromProto<TSessionId>(request->session_id());

        THROW_ERROR_EXCEPTION_IF(
            request->Attachments().size() != 1,
            "Invalid attachments size: expected 1, got %v",
            request->Attachments().size());

        context->AnnotateRequest()
            .With("SessionId", sessionId);

        auto statistics = FromProto<TDistributedChunkSessionWriteStatistics>(request->statistics());

        auto sequencer = DistributedChunkSessionManager_->GetSequencerOrThrow(sessionId);

        context->ReplyFrom(sequencer->WriteRecord(
            request->Attachments()[0],
            statistics));
    }

    DECLARE_RPC_SERVICE_METHOD(NDistributedChunkSessionClient::NProto, FinishSession)
    {
        auto sessionId = FromProto<TSessionId>(request->session_id());

        context->AnnotateRequest()
            .With("SessionId", sessionId);

        auto sequencer = DistributedChunkSessionManager_->GetSequencerOrThrow(sessionId);

        auto closeFuture = sequencer->Close()
            .Apply(BIND_NO_PROPAGATE([response] (const TDistributedChunkSessionProgress& progress) {
                ToProto(response->mutable_progress(), progress);
            }))
            .ToUncancelable();
        context->ReplyFrom(std::move(closeFuture));
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

IServicePtr CreateDistributedChunkSessionService(
    IInvokerPtr invoker,
    IConnectionPtr connection)
{
    return New<TDistributedChunkSessionService>(
        std::move(invoker),
        std::move(connection));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDistributedChunkSessionServer
