#include "transaction_manager.h"

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/dyntable_lease.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/retryable_client.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/versioned_io_options.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/jitter.h>

#include <yt/yt/core/ypath/helpers.h>

#include <util/random/random.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

using namespace NApi;
using namespace NConcurrency;
using namespace NYson;
using namespace NYTree;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TTransactionManager::TTransactionManager(
    TTransactionManagerContextPtr context,
    TDynamicRetryableRequestSpecPtr spec)
    : Context_(std::move(context))
    , Spec_(std::move(spec))
    , PartitionTransactionsPath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), PartitionTransactionsTableName))
    , DyntableLeases_(
        NYPath::YPathJoin(Context_->PipelinePath.GetPath(), FlowControlTableName),
        NYPath::YPathJoin(Context_->PipelinePath.GetPath(), LeasesTableName))
    , Logger(Context_->Logger.WithTag("Manager", "Transaction"))
    , Profiler_(Context_->Profiler.WithPrefix("/transaction_manager"))
    , SkipEmptyTransactionsDeadline_(TInstant::Zero())
    , InitialEmptyTransactionCompleted_(false)
    , CommitTransactionErrorState_(Context_->StatusProfiler->ErrorState("/commit_transaction"))
    , CommitTimer_(Profiler_.Timer("/commit_time"))
    , CommitTotalCounter_(Profiler_.Counter("/commit_total"))
    , CommitFailedCounter_(Profiler_.Counter("/commit_failed"))
    , CommitSkippedEmptyCounter_(Profiler_.Counter("/commit_skipped_empty"))
{ }

void TTransactionManager::Reconfigure(TDynamicRetryableRequestSpecPtr spec)
{
    Spec_.Store(std::move(spec));
}

IRetryableTransactionPtr TTransactionManager::CreateTransaction()
{
    return CreateRetryableTransaction();
}

TInstant TTransactionManager::ComputeDeadlineWithJitter(TDuration duration)
{
    auto randomGenerator = [] {
        return RandomNumber<double>() * 2 - 1.0;
    };
    return TInstant::Now() + ApplyJitter(duration, 0.2, randomGenerator);
}

ITransactionPtr TTransactionManager::CreateOrdinaryTransactionSync(TDuration timeout)
{
    TTransactionStartOptions startOptions;
    startOptions.ClockClusterTag = Context_->ClockClusterTag;
    auto attributes = NYTree::CreateEphemeralAttributes();
    attributes->Set("title", Format("Flow: transaction manager transaction of partition %v", Context_->PartitionId));
    startOptions.Attributes = std::move(attributes);
    startOptions.Timeout = timeout;
    auto ordinaryTransaction = WaitFor(Context_->Client->StartTransaction(
        NTransactionClient::ETransactionType::Tablet,
        startOptions))
        .ValueOrThrow();
    return ordinaryTransaction;
}

TTransactionCommitResult TTransactionManager::CommitOrdinaryTransactionSync(ITransactionPtr ordinaryTransaction, TDuration timeout)
{
    TTransactionCommitOptions commitOptions;
    if (Context_->DyntableLease) {
        // The lease rows check-and-touch inside the transaction replaces the lease transaction
        // prerequisite: a concurrent revocation writes the same row and conflicts with this commit.
        // The lookup gets the per-attempt timeout: without it a slow read burns the whole retry
        // budget instead of failing one attempt.
        DyntableLeaseDeadline_.store(DyntableLeases_.ValidateAndTouchPartitionLease(
            ordinaryTransaction,
            Context_->PartitionId,
            Context_->JobId,
            DyntableLeaseDeadline_.load(),
            timeout));
    } else {
        commitOptions.PrerequisiteTransactionIds = {Context_->LeaseId};
    }
    auto timeoutOptions = TFutureTimeoutOptions{.Error = TError(NYT::EErrorCode::Timeout, "Timeout (inner timeout of retryable client)")};
    return WaitFor(ordinaryTransaction->Commit(commitOptions).WithTimeout(timeout, timeoutOptions))
        .ValueOrThrow();
}

// If committer throws, consider retry.
// If committer returns error, it is final error.
TError TTransactionManager::DoCommitWithRetriesSync(TDynamicRetryableRequestSpecPtr spec, std::function<TError(TDuration)> committer)
{
    YT_VERIFY(GetCurrentInvoker());

    auto startTime = TInstant::Now();

    TError lastError;
    auto backoffStrategy = TBackoffStrategy(spec->Backoff);
    auto innerTimeout = spec->MinInnerTimeout;

    auto enrichError = [&] (TError error) -> TError {
        return error
            .With("total_time", TInstant::Now() - startTime)
            .With("total_time_limit", spec->Timeout)
            .With("failed_attempts", backoffStrategy.GetInvocationIndex())
            .With("attempts_count_limit", backoffStrategy.GetInvocationCount());
    };

    auto makeNoMoreRetriesError = [&] () -> TError {
        auto resultError = enrichError(TError("Common attempts timeout exceeded or attempts count limit exceeded"));
        if (!lastError.IsOK()) {
            resultError.Add(lastError);
        }
        return resultError;
    };

    try {
        while (true) {
            i64 attempt = backoffStrategy.GetInvocationIndex();
            CommitTotalCounter_.Increment();
            try {
                auto error = committer(innerTimeout);
                if (!error.IsOK()) {
                    return enrichError(error).With(lastError);
                }
                CommitTimer_.Record(TInstant::Now() - startTime);
                CommitTransactionErrorState_->ClearError();
                return TError();
            } catch (const TErrorException& exception) {
                CommitFailedCounter_.Increment();
                if (exception.Error().GetCode() == NYT::EErrorCode::Canceled) {
                    return makeNoMoreRetriesError();
                }

                lastError = exception.Error();

                if (!IsFlowRetriableError(lastError, /*retryProxyBanned*/ true, Context_->LeaseId).value_or(spec->RetryUnknownErrors)) {
                    return enrichError(TError("Commit attempt failed, error is not retryable")).With(lastError);
                }

                if (!backoffStrategy.Next()) {
                    return makeNoMoreRetriesError();
                }

                CommitTransactionErrorState_->SetError(exception.Error());

                auto backoff = backoffStrategy.GetBackoff();
                innerTimeout = std::max(spec->MinInnerTimeout, backoff);
                YT_TLOG_WARNING("Commit attempt failed with retryable error")
                    .With("Attempt", attempt)
                    .With("SleepDuration", backoff)
                    .With("NextInnerTimeout", innerTimeout)
                    .With(lastError);
                TDelayedExecutor::WaitForDuration(backoff);
            }
        }
    } catch (const TFiberCanceledException&) {
        CommitFailedCounter_.Increment();
        return makeNoMoreRetriesError();
    }
    Y_UNREACHABLE();
}

TFuture<std::optional<NTransactionClient::TTimestamp>> TTransactionManager::CommitTransactionImpl(
    IRetryableTransactionPtr retryableTransaction,
    TDynamicRetryableRequestSpecPtr spec,
    EEmptyTransactionPolicy emptyTransactionPolicy)
{
    YT_VERIFY(GetCurrentInvoker());

    using TResult = std::optional<NTransactionClient::TTimestamp>;
    TResult timestamp = NTransactionClient::NullTimestamp;
    bool emptyTransaction = retryableTransaction->IsEmpty();

    // Sometimes empty transaction is performed to check job lease.
    if (emptyTransaction && emptyTransactionPolicy != EEmptyTransactionPolicy::ForceCommit && TInstant::Now() < SkipEmptyTransactionsDeadline_.load()) {
        CommitTotalCounter_.Increment();
        CommitSkippedEmptyCounter_.Increment();
        YT_TLOG_INFO("Skip committing because transaction is empty");
        if (emptyTransactionPolicy == EEmptyTransactionPolicy::GenerateTimestamp) {
            return Context_->Client->GetTimestampProvider()->GenerateTimestamps(/*count*/ 1, Context_->ClockClusterTag).As<TResult>();
        }
        return MakeFuture(TResult{});
    }

    if (!InitialEmptyTransactionCompleted_.load()) {
        auto committer = [&] (TDuration innerTimeout) {
            auto ordinaryTransaction = CreateOrdinaryTransactionSync(innerTimeout);
            // Main action. Write initial "empty" transaction with transaction start timestamp.
            PersistTransactionStartTimestamp(ordinaryTransaction);
            YT_TLOG_INFO("Committing initial empty transaction")
                .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp());
            CommitOrdinaryTransactionSync(ordinaryTransaction, innerTimeout);
            YT_TLOG_INFO("Committed empty initial transaction")
                .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp());
            return TError();
        };
        if (auto error = DoCommitWithRetriesSync(spec, committer); !error.IsOK()) {
            return MakeFuture<TResult>(std::move(error));
        }
        InitialEmptyTransactionCompleted_.store(true);
        SkipEmptyTransactionsDeadline_.store(ComputeDeadlineWithJitter(spec->LeaseCheckPeriod));
    }

    {
        THashSet<NTransactionClient::TTimestamp> previousTransactionStartTimestamps;
        auto committer = [&] (TDuration innerTimeout) {
            auto ordinaryTransaction = CreateOrdinaryTransactionSync(innerTimeout);

            // Prevent double committing.
            // Transaction StartTimestamp is unique id of transaction.
            if (!previousTransactionStartTimestamps.empty()) {
                auto lastCommit = LookupLastCommittedTransactionSync(innerTimeout);
                if (!lastCommit) {
                    // It is a rare case because of commiting empty initial transaction.
                    return TError("Commit attempt failed, it impossible to verify if it really failed, so error is not retryable");
                }
                if (previousTransactionStartTimestamps.contains(lastCommit->StartTimestamp)) {
                    timestamp = lastCommit->CommitTimestamp;
                    YT_TLOG_INFO("Commit returned error, but transaction was committed")
                        .With("TransactionStartTimestamp", lastCommit->StartTimestamp)
                        .With("CommitTimestamp", lastCommit->CommitTimestamp);
                    return TError();
                }
            }

            retryableTransaction->DoAttempt(ordinaryTransaction);
            PersistTransactionStartTimestamp(ordinaryTransaction);
            previousTransactionStartTimestamps.insert(ordinaryTransaction->GetStartTimestamp());

            YT_TLOG_INFO("Committing transaction")
                .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp())
                .With("PreviousTransactionStartTimestamps", previousTransactionStartTimestamps);
            try {
                auto commitResult = CommitOrdinaryTransactionSync(ordinaryTransaction, innerTimeout);
                timestamp = commitResult.PrimaryCommitTimestamp;
                retryableTransaction->OnAttemptResult(TCommitAttemptResult{
                    .Transaction = ordinaryTransaction,
                    .CommitResult = commitResult,
                });
                YT_TLOG_INFO("Committed transaction")
                    .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp());
                return TError();
            } catch (const TErrorException& exception) {
                retryableTransaction->OnAttemptResult(TCommitAttemptResult{
                    .Transaction = ordinaryTransaction,
                    .CommitResult = exception.Error(),
                });
                throw;
            }
        };
        if (auto error = DoCommitWithRetriesSync(spec, committer); !error.IsOK()) {
            return MakeFuture<TResult>(std::move(error));
        }
        SkipEmptyTransactionsDeadline_.store(ComputeDeadlineWithJitter(spec->LeaseCheckPeriod));
    }
    return MakeFuture(timestamp);
}

TFuture<void> TTransactionManager::CommitTransaction(IRetryableTransactionPtr transaction)
{
    return CommitTransactionWithTimestamp(std::move(transaction)).AsVoid();
}

TFuture<std::optional<NTransactionClient::TTimestamp>> TTransactionManager::CommitTransactionWithTimestamp(
    IRetryableTransactionPtr transaction,
    EEmptyTransactionPolicy emptyTransactionPolicy)
{
    auto spec = Spec_.Acquire();
    return BIND(&TTransactionManager::CommitTransactionImpl, MakeStrong(this), transaction, spec, emptyTransactionPolicy)
        .AsyncVia(GetCurrentInvoker())
        .Run()
        .WithTimeout(
            spec->Timeout,
            TFutureTimeoutOptions{
                .Error = TError(NYT::EErrorCode::Canceled, "Canceled"),
            });
}

std::optional<TTransactionManager::TCommittedTransaction> TTransactionManager::LookupLastCommittedTransactionSync(TDuration timeout) const
{
    YT_VERIFY(GetCurrentInvoker());

    auto nameTable = New<TNameTable>();
    i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");

    auto rowBuffer = New<TRowBuffer>();

    std::vector<TLegacyKey> keysToLookup;
    auto keyToLookup = rowBuffer->AllocateUnversioned(1);
    keyToLookup[0] = rowBuffer->CaptureValue(MakeUnversionedStringValue(ToString(Context_->PartitionId), partitionIdField));
    keysToLookup.push_back(keyToLookup);

    TLookupRowsOptions lookupRowsOptions;
    lookupRowsOptions.VersionedReadOptions.ReadMode = EVersionedIOMode::LatestTimestamp;
    lookupRowsOptions.KeepMissingRows = true;
    lookupRowsOptions.Timeout = timeout;
    lookupRowsOptions.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;

    auto range = MakeSharedRange(std::move(keysToLookup), std::move(rowBuffer));

    auto lookupResultOrError = WaitFor(Context_->Client->LookupRows(PartitionTransactionsPath_.GetPath(), nameTable, range, lookupRowsOptions));
    if (!lookupResultOrError.IsOK()) {
        THROW_ERROR_EXCEPTION(lookupResultOrError.GetCode(), "Failed to look up the last committed transaction")
            .With(lookupResultOrError);
    }

    const auto& rowset = lookupResultOrError.Value().Rowset;
    auto rows = rowset->GetRows();
    YT_VERIFY(rows.size() == 1);
    if (!rows[0]) {
        return std::nullopt;
    }
    const auto& schema = rowset->GetSchema();
    const auto startColumn = schema->GetColumnIndexOrThrow("last_transaction_start_timestamp");
    const auto commitColumn = schema->GetColumnIndexOrThrow("$timestamp:last_transaction_start_timestamp");
    return TCommittedTransaction{
        .StartTimestamp = FromUnversionedValue<NTransactionClient::TTimestamp>(rows[0][startColumn]),
        .CommitTimestamp = FromUnversionedValue<NTransactionClient::TTimestamp>(rows[0][commitColumn]),
    };
}

void TTransactionManager::PersistTransactionStartTimestamp(ITransactionPtr transaction) const
{
    YT_VERIFY(GetCurrentInvoker());

    auto nameTable = New<TNameTable>();
    i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
    i32 timestampField = nameTable->GetIdOrRegisterName("last_transaction_start_timestamp");

    auto rowBuffer = New<TRowBuffer>();
    std::vector<TRowModification> rows;
    {
        auto row = rowBuffer->AllocateUnversioned(2);
        row[0] = rowBuffer->CaptureValue(MakeUnversionedStringValue(ToString(Context_->PartitionId), partitionIdField));
        row[1] = rowBuffer->CaptureValue(MakeUnversionedUint64Value(transaction->GetStartTimestamp().Underlying(), timestampField));
        rows.push_back(NRowModifications::TWriteRow(row));
    }
    transaction->ModifyRows(PartitionTransactionsPath_.GetPath(), nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));
}

void TTransactionManager::ClearTransactionStartTimestamp(IDynamicTableTransactionPtr transaction) const
{
    YT_VERIFY(GetCurrentInvoker());

    auto nameTable = New<TNameTable>();
    i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");

    auto rowBuffer = New<TRowBuffer>();
    std::vector<TRowModification> rows;
    {
        auto row = rowBuffer->AllocateUnversioned(1);
        row[0] = rowBuffer->CaptureValue(MakeUnversionedStringValue(ToString(Context_->PartitionId), partitionIdField));
        rows.push_back(NRowModifications::TDeleteRow(row));
    }
    transaction->ModifyRows(PartitionTransactionsPath_.GetPath(), nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));
}

TFuture<void> TTransactionManager::Cleanup()
{
    auto spec = Spec_.Acquire();
    return BIND([this, this_ = MakeStrong(this), spec] {
        auto committer = [&] (TDuration innerTimeout) {
            auto ordinaryTransaction = CreateOrdinaryTransactionSync(innerTimeout);
            ClearTransactionStartTimestamp(ordinaryTransaction);
            YT_TLOG_INFO("Committing finalizing clearing transaction")
                .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp());
            CommitOrdinaryTransactionSync(ordinaryTransaction, innerTimeout);
            YT_TLOG_INFO("Committed finalizing clearing transaction")
                .With("TransactionStartTimestamp", ordinaryTransaction->GetStartTimestamp());
            return TError();
        };
        if (auto error = DoCommitWithRetriesSync(spec, committer); !error.IsOK()) {
            return MakeFuture<void>(std::move(error));
        }
        return OKFuture;
    })
        .AsyncVia(GetCurrentInvoker())
        .Run()
        .WithTimeout(
            spec->Timeout,
            TFutureTimeoutOptions{
                .Error = TError(NYT::EErrorCode::Canceled, "Canceled"),
            });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
