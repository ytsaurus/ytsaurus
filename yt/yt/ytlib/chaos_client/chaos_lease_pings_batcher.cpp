#include "chaos_lease_pings_batcher.h"

#include "chaos_node_service_proxy.h"
#include "chaos_residency_cache.h"
#include "config.h"

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NChaosClient {

using namespace NApi::NNative;
using namespace NConcurrency;
using namespace NLogging;
using namespace NObjectClient;
using namespace NRpc;
using namespace NThreading;

using NProfiling::TProfiler;
using NProfiling::TSummary;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TChaosLeasePingsBatcher
    : public IChaosLeasePingsBatcher
{
public:
    TChaosLeasePingsBatcher(
        const TChaosLeasePingsBatcherConfigPtr& config,
        IConnectionPtr connection,
        IInvokerPtr invoker,
        TProfiler profiler,
        TLogger logger)
        : Connection_(std::move(connection))
        , Executor_(New<TPeriodicExecutor>(
            std::move(invoker),
            BIND(&TChaosLeasePingsBatcher::Flush, Unretained(this)),
            config->FlushPeriod))
        , PingsPerBatch_(profiler.Summary("/chaos_lease_pings_per_batch"))
        , Logger(std::move(logger))
    { }

    TFuture<void> AddPing(TChaosLeaseId chaosLeaseId, bool pingAncestors) override
    {
        auto promise = NewPromise<void>();
        auto future = promise.ToFuture();

        auto guard = Guard(Lock_);
        if (Stopped_) {
            return MakeFuture<void>(TError("Chaos lease pings batcher is not running"));
        }

        auto& pendingPing = PendingPings_[chaosLeaseId];
        pendingPing.PingAncestors |= pingAncestors;
        pendingPing.Promises.push_back(std::move(promise));
        return future;
    }

    void Start() override
    {
        {
            auto guard = Guard(Lock_);
            if (!Stopped_) {
                return;
            }
            Stopped_ = false;
        }

        Executor_->Start();
    }

    void Stop() override
    {
        {
            auto guard = Guard(Lock_);
            if (Stopped_) {
                return;
            }
            Stopped_ = true;
        }

        Executor_->ScheduleOutOfBand();
        auto stopResult = WaitFor(Executor_->Stop());
        if (!stopResult.IsOK()) {
            YT_TLOG_WARNING("Failed to stop chaos lease pings batcher")
                .With(stopResult);
        }

        Flush();
    }

    void Reconfigure(const TChaosLeasePingsBatcherConfigPtr& config) override
    {
        Executor_->SetPeriod(config->FlushPeriod);
    }

private:
    struct TPendingPing
    {
        bool PingAncestors = false;
        std::vector<TPromise<void>> Promises;
    };

    struct TResidencyFutures
    {
        std::vector<TChaosLeaseId> ChaosLeaseIds;
        std::vector<TFuture<TCellTag>> Futures;
    };

    using TPendingPings = THashMap<TChaosLeaseId, TPendingPing>;
    using TPingsByCellTag = THashMap<TCellTag, TPendingPings>;

    const TWeakPtr<IConnection> Connection_;
    const TPeriodicExecutorPtr Executor_;
    const TSummary PingsPerBatch_;
    const TLogger Logger;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TPendingPings PendingPings_;
    bool Stopped_ = true;

    static void SetPromises(const TPendingPing& pendingPing, const TError& error)
    {
        for (const auto& promise : pendingPing.Promises) {
            promise.Set(error);
        }
    }

    TResidencyFutures GetResidency(
        const IConnectionPtr& connection,
        const TPendingPings& pendingPings) const
    {
        TResidencyFutures result;
        result.ChaosLeaseIds.reserve(pendingPings.size());
        result.Futures.reserve(pendingPings.size());

        const auto& residencyCache = connection->GetChaosResidencyCache();
        for (const auto& [chaosLeaseId, _] : pendingPings) {
            result.ChaosLeaseIds.push_back(chaosLeaseId);
            result.Futures.push_back(residencyCache->GetChaosResidency(chaosLeaseId));
        }

        return result;
    }

    static TPingsByCellTag GroupPingsByCellTag(
        TPendingPings pendingPings,
        const TResidencyFutures& residencyFutures)
    {
        TPingsByCellTag pingsByCellTag;
        for (const auto& [chaosLeaseId, residencyFuture] : Zip(
            residencyFutures.ChaosLeaseIds,
            residencyFutures.Futures))
        {
            auto pendingPing = std::move(GetOrCrash(pendingPings, chaosLeaseId));
            const auto& residencyOrError = residencyFuture.GetOrCrash();
            if (!residencyOrError.IsOK()) {
                SetPromises(pendingPing, TError(residencyOrError));
                continue;
            }

            EmplaceOrCrash(
                pingsByCellTag[residencyOrError.Value()],
                chaosLeaseId,
                std::move(pendingPing));
        }

        return pingsByCellTag;
    }

    void Flush()
    {
        TPendingPings pendingPings;
        {
            auto guard = Guard(Lock_);
            pendingPings.swap(PendingPings_);
        }

        if (pendingPings.empty()) {
            return;
        }

        auto connection = Connection_.Lock();
        if (!connection) {
            auto error = TError("Cannot ping chaos leases: connection is not available");
            for (const auto& [_, pendingPing] : pendingPings) {
                SetPromises(pendingPing, error);
            }
            return;
        }

        auto residencyFutures = GetResidency(connection, pendingPings);
        WaitForFast(AllSet(residencyFutures.Futures))
            .ThrowOnError();

        auto pingsByCellTag = GroupPingsByCellTag(std::move(pendingPings), residencyFutures);
        for (auto& [cellTag, cellPings] : pingsByCellTag) {
            SendBatch(connection, cellTag, std::move(cellPings));
        }
    }

    void SendBatch(
        const IConnectionPtr& connection,
        TCellTag cellTag,
        TPendingPings pendingPings)
    {
        try {
            PingsPerBatch_.Record(pendingPings.size());

            auto proxy = TChaosNodeServiceProxy(connection->GetChaosChannelByCellTag(cellTag));
            auto request = proxy.PingMultipleChaosLeases();
            request->SetTimeout(connection->GetConfig()->DefaultChaosNodeServiceTimeout);
            request->mutable_subrequests()->Reserve(pendingPings.size());

            for (const auto& [chaosLeaseId, pendingPing] : pendingPings) {
                auto* subrequest = request->add_subrequests();
                ToProto(subrequest->mutable_chaos_lease_id(), chaosLeaseId);
                subrequest->set_ping_ancestors(pendingPing.PingAncestors);
            }

            auto responseFuture = request->Invoke().AsUnique();
            responseFuture.Subscribe(BIND(
                &TChaosLeasePingsBatcher::OnBatchResponse,
                connection,
                cellTag,
                std::move(pendingPings)));
        } catch (const std::exception& ex) {
            auto error = TError(ex);
            for (const auto& [_, pendingPing] : pendingPings) {
                SetPromises(pendingPing, error);
            }
        }
    }

    static void OnBatchResponse(
        const IConnectionPtr& connection,
        TCellTag cellTag,
        TPendingPings pendingPings,
        TErrorOr<TChaosNodeServiceProxy::TRspPingMultipleChaosLeasesPtr>&& responseOrError)
    {
        if (!responseOrError.IsOK()) {
            if (responseOrError.FindMatching(EErrorCode::ChaosCellIsNotEnabled)) {
                const auto& residencyCache = connection->GetChaosResidencyCache();
                for (const auto& [chaosLeaseId, _] : pendingPings) {
                    residencyCache->ForceRefresh(chaosLeaseId, cellTag);
                }
            }

            for (const auto& [_, pendingPing] : pendingPings) {
                SetPromises(pendingPing, TError(responseOrError));
            }
            return;
        }

        const auto& subresponses = responseOrError.Value()->subresponses();
        YT_VERIFY(subresponses.size() == std::ssize(pendingPings));
        for (const auto& subresponse : subresponses) {
            auto chaosLeaseId = FromProto<TChaosLeaseId>(subresponse.chaos_lease_id());
            const auto& pendingPing = GetOrCrash(pendingPings, chaosLeaseId);

            auto error = subresponse.has_error()
                ? FromProto<TError>(subresponse.error())
                : TError();
            if (error.FindMatching(EErrorCode::ChaosCellIsNotEnabled)) {
                connection->GetChaosResidencyCache()->ForceRefresh(chaosLeaseId, cellTag);
            }

            SetPromises(pendingPing, error);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

IChaosLeasePingsBatcherPtr CreateChaosLeasePingsBatcher(
    const TChaosLeasePingsBatcherConfigPtr& config,
    IConnectionPtr connection,
    IInvokerPtr invoker,
    TProfiler profiler,
    TLogger logger)
{
    return New<TChaosLeasePingsBatcher>(
        config,
        std::move(connection),
        std::move(invoker),
        std::move(profiler),
        std::move(logger));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosClient
