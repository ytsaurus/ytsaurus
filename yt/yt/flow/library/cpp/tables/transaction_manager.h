#pragma once

#include "public.h"

#include "context.h"

#include <yt/yt/flow/library/cpp/common/dyntable_lease.h>
#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/misc/public.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/public.h>
#include <yt/yt/client/api/transaction.h>
#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/misc/backoff_strategy.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

struct TTransactionManagerContext
    : public TContext
{
    //! The prerequisite of every commit: a master transaction of the leader under the Cypress
    //! backend, a chaos lease under the Chaos one.
    NTransactionClient::TTransactionId LeaseId;
    TPartitionId PartitionId;
    NObjectClient::TCellTag ClockClusterTag = NObjectClient::InvalidCellTag;
    IStatusProfilerPtr StatusProfiler;

    //! When set, commits are fenced by the pipeline's leases dynamic table (validate + touch the
    //! partition lease rows inside every transaction) instead of the LeaseId prerequisite.
    bool DyntableLease = false;
    TJobId JobId;
};

DEFINE_REFCOUNTED_TYPE(TTransactionManagerContext);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EEmptyTransactionPolicy,
    (Skip)
    (GenerateTimestamp)
    (ForceCommit)
);

class TTransactionManager
    : public TRefCounted
{
public:
    TTransactionManager(
        TTransactionManagerContextPtr context,
        TDynamicRetryableRequestSpecPtr spec);

    void Reconfigure(TDynamicRetryableRequestSpecPtr spec);

    IRetryableTransactionPtr CreateTransaction();
    TFuture<void> CommitTransaction(IRetryableTransactionPtr transaction);

    //! Returns the primary commit timestamp. For a skipped transaction, |emptyTransactionPolicy| selects
    //! an empty result or a fresh timestamp from the transaction clock.
    TFuture<std::optional<NTransactionClient::TTimestamp>> CommitTransactionWithTimestamp(
        IRetryableTransactionPtr transaction,
        EEmptyTransactionPolicy emptyTransactionPolicy = EEmptyTransactionPolicy::Skip);

    // Clear temporary state on YT after the job is completed.
    TFuture<void> Cleanup();

private:
    struct TCommittedTransaction
    {
        NTransactionClient::TTimestamp StartTimestamp;
        NTransactionClient::TTimestamp CommitTimestamp;
    };

    NApi::ITransactionPtr CreateOrdinaryTransactionSync(TDuration timeout);
    NApi::TTransactionCommitResult CommitOrdinaryTransactionSync(NApi::ITransactionPtr ordinaryTransaction, TDuration timeout);

    TError DoCommitWithRetriesSync(TDynamicRetryableRequestSpecPtr spec, std::function<TError(TDuration)> committer);

    TFuture<std::optional<NTransactionClient::TTimestamp>> CommitTransactionImpl(
        IRetryableTransactionPtr retryableTransaction,
        TDynamicRetryableRequestSpecPtr spec,
        EEmptyTransactionPolicy emptyTransactionPolicy);

    std::optional<TCommittedTransaction> LookupLastCommittedTransactionSync(TDuration timeout) const;
    void PersistTransactionStartTimestamp(NApi::ITransactionPtr transaction) const;
    void ClearTransactionStartTimestamp(NApi::IDynamicTableTransactionPtr transaction) const;

    static TInstant ComputeDeadlineWithJitter(TDuration duration);

private:
    const TTransactionManagerContextPtr Context_;
    TAtomicIntrusivePtr<TDynamicRetryableRequestSpec> Spec_;
    const NYPath::TRichYPath PartitionTransactionsPath_;
    const TDyntableLeases DyntableLeases_;
    const NLogging::TLogger Logger;
    const NProfiling::TProfiler Profiler_;

    std::atomic<TInstant> SkipEmptyTransactionsDeadline_;
    std::atomic<bool> InitialEmptyTransactionCompleted_;

    //! The pipeline-wide lease deadline this job last read, kept so that the commits in between
    //! do not read the row it lives in (see TDyntableLeases::ValidateAndTouchPartitionLease).
    std::atomic<TInstant> DyntableLeaseDeadline_ = TInstant::Zero();

    IStatusErrorStatePtr CommitTransactionErrorState_;

    NProfiling::TEventTimer CommitTimer_;
    NProfiling::TCounter CommitTotalCounter_;
    NProfiling::TCounter CommitFailedCounter_;
    NProfiling::TCounter CommitSkippedEmptyCounter_;
};

DEFINE_REFCOUNTED_TYPE(TTransactionManager);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
