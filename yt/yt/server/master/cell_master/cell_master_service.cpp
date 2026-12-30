#include "cell_master_service.h"

#include "bootstrap.h"
#include "config.h"
#include "hydra_facade.h"
#include "master_hydra_service.h"
#include "multicell_manager.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/proto/multicell_manager.pb.h>

#include <yt/yt/server/master/node_tracker_server/node_tracker.h>

#include <yt/yt/server/master/sequoia_server/config.h>
#include <yt/yt/server/master/sequoia_server/ground_update_queue_manager.h>

#include <yt/yt/server/lib/hydra/hydra_manager.h>
#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/server/lib/transaction_supervisor/transaction_supervisor.h>

#include <yt/yt/ytlib/cell_master_client/cell_master_service_proxy.h>

#include <yt/yt/ytlib/hydra/public.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <algorithm>

namespace NYT::NCellMaster {

using namespace NCellMasterClient;
using namespace NConcurrency;
using namespace NHydra;
using namespace NRpc;

////////////////////////////////////////////////////////////////////////////////

class TCellMasterService
    : public TMasterHydraServiceBase
{
public:
    explicit TCellMasterService(TBootstrap* bootstrap)
        : TMasterHydraServiceBase(
            bootstrap,
            TCellMasterServiceProxy::GetDescriptor(),
            EAutomatonThreadQueue::CellMasterService,
            CellMasterLogger())
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ResetDynamicallyPropagatedMasterCells)
            .SetHeavy(true));

        RegisterMethod(RPC_SERVICE_METHOD_DESC(BeginSequoiaSnapshotCapture));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CompleteSequoiaSnapshotCapture));

        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        hydraFacade->GetHydraManager()->SubscribeStopLeading(
            BIND_NO_PROPAGATE(&TCellMasterService::OnStopLeading, MakeWeak(this)));
    }

private:
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    struct TCapture
    {
        TGuid Id;
        TInstant Deadline;
    };

    std::optional<TCapture> Capture_;

    DECLARE_RPC_SERVICE_METHOD(NCellMasterClient::NProto, ResetDynamicallyPropagatedMasterCells)
    {
        context->AnnotateRequest();

        ValidateClusterInitialized();
        ValidatePeer(EPeerKind::Leader);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsPrimaryMaster()) {
            THROW_ERROR_EXCEPTION("Cannot make masters reliable at secondary master");
        }

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        nodeTracker->ValidateAllMasterCellsAreReliable();

        NCellMaster::NProto::TReqResetDynamicallyPropagatedMasterCells req;
        auto mutation = multicellManager->CreateResetDynamicallyPropagatedMasterCellsMutation(req);
        YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
    }

    void OnStopLeading()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        Capture_.reset();
    }

    void ReopenAfterCapture(TGuid captureId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!Capture_ || Capture_->Id != captureId) {
            return;
        }

        Capture_.reset();
        Bootstrap_->GetGroundUpdateQueueManager()->SetFlushPausedForSnapshot(false);
        Bootstrap_->GetTransactionSupervisor()->ReleaseCoordinatorCommitBarrier();
    }

    void ValidateCapture(TGuid captureId) const
    {
        if (!Capture_ || Capture_->Id != captureId || GetInstant() >= Capture_->Deadline) {
            THROW_ERROR_EXCEPTION(NYT::EErrorCode::Timeout, "Sequoia capture expired");
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NCellMasterClient::NProto, BeginSequoiaSnapshotCapture)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateClusterInitialized();
        ValidatePeer(EPeerKind::Leader);
        if (!Bootstrap_->IsSequoiaConfigured()) {
            THROW_ERROR_EXCEPTION("Sequoia is not configured");
        }

        auto captureId = FromProto<TGuid>(request->capture_id());
        auto now = GetInstant();
        auto deadline = now + Bootstrap_->GetDynamicConfig()->SequoiaManager->MaxSnapshotCapturePause;
        if (auto timeout = context->GetTimeout()) {
            deadline = std::min(deadline, context->GetArriveInstant() + *timeout);
        }
        context->AnnotateRequest()
            .With("CaptureId", captureId)
            .With("Deadline", deadline);
        if (deadline <= now) {
            THROW_ERROR_EXCEPTION(NYT::EErrorCode::Timeout, "Sequoia capture deadline expired before admission closed");
        }

        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        auto drain = Bootstrap_->GetTransactionSupervisor()->ArmCoordinatorCommitBarrier();
        Bootstrap_->GetGroundUpdateQueueManager()->SetFlushPausedForSnapshot(true);
        Capture_ = TCapture{captureId, deadline};
        TDelayedExecutor::Submit(
            BIND_NO_PROPAGATE(&TCellMasterService::ReopenAfterCapture, MakeWeak(this), captureId),
            deadline,
            hydraFacade->GetEpochAutomatonInvoker(EAutomatonThreadQueue::CellMasterService));

        WaitFor(drain).ThrowOnError();
        // Leadership may have been lost.
        ValidatePeer(EPeerKind::Leader);
        ValidateCapture(captureId);

        auto marker = hydraFacade->GetHydraManager()->GetCausalStateOrThrow().CausalTime;
        response->set_causal_time(marker.Underlying());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NCellMasterClient::NProto, CompleteSequoiaSnapshotCapture)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateClusterInitialized();
        ValidatePeer(EPeerKind::Leader);

        auto captureId = FromProto<TGuid>(request->capture_id());
        auto cutoff = TCausalTime(request->causal_time());
        context->AnnotateRequest()
            .With("CaptureId", captureId)
            .With("CausalTime", cutoff);

        ValidateCapture(captureId);

        // The first commit admitted after reopening must fall strictly after the cutoff.
        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        if (hydraManager->GetCausalStateOrThrow().CausalTime < cutoff) {
            auto heartbeat = hydraManager->CommitMutation(TMutationRequest{
                .Reign = hydraManager->GetCurrentReign(),
                .Type = HeartbeatMutationType,
                .EpochId = hydraManager->GetAutomatonEpochId(),
                .CausalDependency = cutoff,
            });
            WaitFor(heartbeat.WithDeadline(Capture_->Deadline))
                .ThrowOnError();
            ValidateCapture(captureId);
        }

        ReopenAfterCapture(captureId);
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

IServicePtr CreateCellMasterService(TBootstrap* bootstrap)
{
    return New<TCellMasterService>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster
