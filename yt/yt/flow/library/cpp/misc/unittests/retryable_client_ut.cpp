#include <yt/yt/flow/library/cpp/misc/retryable_client.h>
#include <yt/yt/flow/library/cpp/misc/retryable_client_spec.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/object_client/public.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>
#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/timestamp_provider.h>

#include <yt/yt/client/transaction_client/ts_literal.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/backoff_strategy.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/ytree/public.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NLogging;
using namespace NTableClient;
using namespace NQueryClient;
using namespace NYPath;

using ::testing::_;
using ::testing::Return;
using ::testing::StrictMock;
using NTransactionClient::operator""_ts;
using TStrictMockClient = StrictMock<NApi::TMockClient>;
using TStrictMockClientPtr = TIntrusivePtr<TStrictMockClient>;

using NTransactionClient::ITimestampProviderPtr;
using NTransactionClient::TTimestamp;

////////////////////////////////////////////////////////////////////////////////

using TStrictMockTimestampProvider = StrictMock<NTransactionClient::TMockTimestampProvider>;

TDynamicRetryableClientSpecPtr MakeShortRetrySpec()
{
    auto spec = New<TDynamicRetryableClientSpec>();
    spec->Timeout = TDuration::Seconds(10);
    spec->MinInnerTimeout = TDuration::MilliSeconds(10);
    spec->Backoff = TExponentialBackoffOptions{
        .InvocationCount = 100,
        .MinBackoff = TDuration::MilliSeconds(1),
        .MaxBackoff = TDuration::MilliSeconds(10),
        .BackoffMultiplier = 2.0,
    };
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TRetryableClientTest, SimpleSuccess)
{
    auto rowset = CreateRowset<TUnversionedRow>(TNameTablePtr{}, {}); // Dummy rowset, need only unique address to compare later.
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, LookupRows(_, _, _, _))
        .WillOnce([&] () {
            return NYT::MakeFuture<TUnversionedLookupRowsResult>(TUnversionedLookupRowsResult{.Rowset = rowset});
        });

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    auto result = WaitFor(retryableClient->LookupRows("//path", {}, {}, {})).ValueOrThrow();
    EXPECT_EQ(result.Rowset, rowset);
}

TEST(TRetryableClientTest, RetryAndSuccess)
{
    auto rowset = CreateRowset<TUnversionedRow>(TNameTablePtr{}, {}); // Dummy rowset, need only unique address to compare later.
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, LookupRows(_, _, _, _))
        .WillOnce([&] () {
            return NYT::MakeFuture<TUnversionedLookupRowsResult>(TError(NYT::EErrorCode::Timeout, "Fake timeout"));
        })
        .WillOnce([&] () {
            return NYT::MakeFuture<TUnversionedLookupRowsResult>(TUnversionedLookupRowsResult{.Rowset = rowset});
        });

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    auto result = WaitFor(retryableClient->LookupRows("//path", {}, {}, {})).ValueOrThrow();
    EXPECT_EQ(result.Rowset, rowset);
}

TEST(TRetryableClientTest, GetNodeKnownErrorIsRetriedWhenUnknownRetriesDisabled)
{
    auto client = New<TStrictMockClient>();
    auto schema = NYson::TYsonString(TStringBuf("[]"));
    EXPECT_CALL(*client, GetNode("//path/@schema", _))
        .WillOnce(Return(MakeFuture<NYson::TYsonString>(TError(NTabletClient::EErrorCode::TabletResharded, "Tablet resharded"))))
        .WillOnce(Return(MakeFuture(schema)));

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    auto spec = MakeShortRetrySpec();
    spec->RetryUnknownErrors = false;
    retryableClient->Reconfigure(spec);
    auto result = WaitFor(retryableClient->GetNode("//path/@schema", /*options*/ {}))
        .ValueOrThrow();
    EXPECT_EQ(result, schema);
}

TEST(TRetryableClientTest, GetNodeGenericErrorIsRetried)
{
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode("//path/@schema", _))
        .WillOnce(Return(MakeFuture<NYson::TYsonString>(TError("Schema unavailable"))))
        .WillOnce(Return(MakeFuture(NYson::TYsonString(TStringBuf("[]")))));

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    retryableClient->Reconfigure(MakeShortRetrySpec());
    auto result = WaitFor(retryableClient->GetNode("//path/@schema", /*options*/ {}))
        .ValueOrThrow();
    EXPECT_EQ(result, NYson::TYsonString(TStringBuf("[]")));
}

TEST(TRetryableClientTest, GetNodeUnknownErrorIsNotRetriedWhenDisabled)
{
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode("//path", _))
        .WillOnce(Return(MakeFuture<NYson::TYsonString>(TError("Schema unavailable"))));

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    auto spec = MakeShortRetrySpec();
    spec->RetryUnknownErrors = false;
    retryableClient->Reconfigure(spec);
    EXPECT_FALSE(WaitFor(retryableClient->GetNode("//path", /*options*/ {})).IsOK());
}

TEST(TRetryableClientTest, CanceledRequestIsNotRetried)
{
    auto canceled = TError(NYT::EErrorCode::Canceled, "Canceled in test");
    EXPECT_EQ(IsFlowRetriableError(canceled.With(TError(NYT::EErrorCode::Timeout, "Inner timeout"))), false);
    EXPECT_EQ(IsFlowRetriableError(TError("Request failed").With(canceled)), std::nullopt);

    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, GetNode("//path", _))
        .WillOnce(Return(MakeFuture<NYson::TYsonString>(TError(NYT::EErrorCode::Canceled, "Canceled in test")
                .With(TError(NYT::EErrorCode::Timeout, "Inner timeout")))));

    auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    retryableClient->Reconfigure(MakeShortRetrySpec());
    EXPECT_FALSE(WaitFor(retryableClient->GetNode("//path", /*options*/ {})).IsOK());
}

TEST(TRetryableClientTest, Timeout)
{
    auto aqueue = New<TActionQueue>();
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, LookupRows(_, _, _, _))
        .WillRepeatedly([&] () {
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
            return NYT::MakeFuture<TUnversionedLookupRowsResult>(TError(NYT::EErrorCode::Timeout, "Fake timeout"));
        });

    auto retryableClient = CreateRetryableClient(client, aqueue->GetInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
    auto spec = New<TDynamicRetryableClientSpec>();
    spec->Timeout = TDuration::MilliSeconds(100);
    retryableClient->Reconfigure(spec);
    auto result = WaitFor(retryableClient->LookupRows("//path", {}, {}, {}));
    ASSERT_FALSE(result.IsOK());
    aqueue->Shutdown();
}

TEST(TRetryableClientTest, RetryableErrors)
{
    auto aqueue = New<TActionQueue>();
    auto client = New<TStrictMockClient>();
    EXPECT_CALL(*client, LookupRows(_, _, _, _))
        .WillRepeatedly([&] () {
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
            return NYT::MakeFuture<TUnversionedLookupRowsResult>(TError(NYT::EErrorCode::Timeout, "Fake timeout"));
        });

    auto statusProfiler = CreateSyncStatusProfiler();
    auto retryableClient = CreateRetryableClient(client, aqueue->GetInvoker(), statusProfiler, TLogger("test"));
    auto spec = New<TDynamicRetryableClientSpec>();
    retryableClient->Reconfigure(spec);
    auto future = retryableClient->LookupRows("//path", {}, {}, {});

    while (true) {
        auto errors = statusProfiler->GetStatus().Errors;
        for (const auto& [component, error] : errors) {
            Cerr << "Got: " << component << Endl;
            EXPECT_EQ(error.GetCode(), NYT::EErrorCode::Timeout);
        }
        if (!errors.empty()) {
            break;
        }
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
    }

    future.Cancel(TError(NYT::EErrorCode::Canceled, "Canceled in test"));

    auto result = WaitFor(future);
    ASSERT_FALSE(result.IsOK());
    aqueue->Shutdown();
}

TEST(TRetryableClientTest, LeaseErrorsAreNotRetriable)
{
    for (auto errorCode : {TErrorCode(NObjectClient::EErrorCode::PrerequisiteCheckFailed), TErrorCode(EErrorCode::JobLeaseExpired)}) {
        auto client = New<TStrictMockClient>();
        EXPECT_CALL(*client, LookupRows(_, _, _, _))
            .WillOnce(Return(MakeFuture<TUnversionedLookupRowsResult>(
                TError(NYT::EErrorCode::Timeout, "Error committing transaction")
                    .With(TError(errorCode, "Lease expired").With(FlowNonRetriableAttribute, true)))));

        auto retryableClient = CreateRetryableClient(client, GetSyncInvoker(), CreateSyncStatusProfiler(), TLogger("test"));
        auto result = WaitFor(retryableClient->LookupRows("//path", /*nameTable*/ {}, /*keys*/ {}, /*options*/ {}));
        ASSERT_FALSE(result.IsOK());
        EXPECT_TRUE(result.FindMatching(errorCode));
    }
}

TEST(TRetryableClientTest, ErrorClassification)
{
    const auto leaseId = TGuid::Create();
    const auto prerequisite = TError(NObjectClient::EErrorCode::PrerequisiteCheckFailed, "Prerequisite failed");
    const auto timeout = TError(NYT::EErrorCode::Timeout, "Timeout");
    const auto transport = TError(NRpc::EErrorCode::TransportError, "Transport error");
    const auto terminal = TError("Component failure").With(FlowNonRetriableAttribute, true);
    const auto missingLease = TError(NYTree::EErrorCode::ResolveError, "Missing lease");

    const std::vector<std::pair<TError, std::optional<bool>>> cases = {
        {TError("Unknown"), std::nullopt},
        {TError(EErrorCode::JobLeaseExpired, "Unattributed Flow error"), std::nullopt},
        {TError(NYT::EErrorCode::Canceled, "Canceled").With(timeout), false},
        {timeout, true},
        {timeout.With(terminal), false},
        {TError("Not terminal").With(FlowNonRetriableAttribute, false), std::nullopt},
        {TError("Malformed").With(FlowNonRetriableAttribute, "invalid"), std::nullopt},
        {TError("Malformed").With(FlowNonRetriableAttribute, "invalid").With(terminal), false},
        {prerequisite, false},
        {prerequisite.With(timeout), true},
        {prerequisite.With(transport), true},
        {prerequisite.With(TError(NRpc::EErrorCode::Unavailable, "Unavailable")), true},
        {timeout.With(prerequisite), false},
        {TError("Mixed errors").With(transport).With(prerequisite), false},
        {prerequisite.With(timeout).With(TError("Permanent failure")), false},
        {prerequisite.With(transport.With(prerequisite)), false},
        {prerequisite.With(transport.With(TError("Transport detail"))), true},
        {prerequisite.With(transport.With(terminal)), false},
        {missingLease.With("chaos_lease_id", leaseId), false},
        {timeout.With(missingLease.With("chaos_lease_id", leaseId)), false},
        {missingLease.With("chaos_lease_id", TGuid::Create()), std::nullopt},
        {missingLease.With("chaos_lease_id", "invalid"), std::nullopt},
        {missingLease, std::nullopt},
        {TError(NTransactionClient::EErrorCode::NoSuchTransaction, "Unrelated transaction"), std::nullopt},
    };
    for (const auto& [error, expected] : cases) {
        SCOPED_TRACE(ToString(error));
        EXPECT_EQ(IsFlowRetriableError(error, /*retryProxyBanned*/ true, leaseId), expected);
    }
    EXPECT_EQ(IsFlowRetriableError(timeout.With(terminal)), false);
    EXPECT_EQ(IsFlowRetriableError(missingLease.With("chaos_lease_id", leaseId)), std::nullopt);
}

////////////////////////////////////////////////////////////////////////////////

IRetryableClientPtr MakeRetryableClientOverTimestampProvider(
    const ITimestampProviderPtr& underlying,
    const IInvokerPtr& invoker,
    const IStatusProfilerPtr& statusProfiler,
    const TDynamicRetryableClientSpecPtr& spec)
{
    auto client = New<TStrictMockClient>();
    client->SetTimestampProvider(underlying);
    auto retryableClient = CreateRetryableClient(client, invoker, statusProfiler, TLogger("test"));
    retryableClient->Reconfigure(spec);
    return retryableClient;
}

TEST(TRetryableTimestampProviderTest, UnknownErrorAndSuccess)
{
    auto aqueue = New<TActionQueue>();
    auto underlying = New<TStrictMockTimestampProvider>();
    EXPECT_CALL(*underlying, GenerateTimestamps(_, _))
        .WillOnce(Return(MakeFuture<TTimestamp>(TError(TErrorCode(1234567), "Unknown YT error"))))
        .WillOnce(Return(MakeFuture<TTimestamp>(42_ts)));

    auto statusProfiler = CreateSyncStatusProfiler();
    auto retryableClient = MakeRetryableClientOverTimestampProvider(
        underlying,
        aqueue->GetInvoker(),
        statusProfiler,
        MakeShortRetrySpec());

    auto result = WaitFor(retryableClient->GetTimestampProvider()->GenerateTimestamps(/*count*/ 1, NObjectClient::InvalidCellTag)).ValueOrThrow();
    EXPECT_EQ(result, 42_ts);
    aqueue->Shutdown();
}

TEST(TRetryableTimestampProviderTest, NonRetriableErrorPropagates)
{
    // StrictMock with a single expectation: a retry would be an unexpected second call and fail the test.
    auto underlying = New<TStrictMockTimestampProvider>();
    EXPECT_CALL(*underlying, GenerateTimestamps(_, _))
        .WillOnce(Return(MakeFuture<TTimestamp>(
            TError(NObjectClient::EErrorCode::PrerequisiteCheckFailed, "Prerequisite check failed"))));

    auto statusProfiler = CreateSyncStatusProfiler();
    auto retryableClient = MakeRetryableClientOverTimestampProvider(
        underlying,
        GetSyncInvoker(),
        statusProfiler,
        MakeShortRetrySpec());

    auto result = WaitFor(retryableClient->GetTimestampProvider()->GenerateTimestamps(/*count*/ 1, NObjectClient::InvalidCellTag));
    ASSERT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching(NObjectClient::EErrorCode::PrerequisiteCheckFailed).has_value());
}

TEST(TRetryableTimestampProviderTest, BudgetExhausted)
{
    auto aqueue = New<TActionQueue>();
    auto underlying = New<TStrictMockTimestampProvider>();
    EXPECT_CALL(*underlying, GenerateTimestamps(_, _))
        .WillRepeatedly(Return(MakeFuture<TTimestamp>(TError("Clock unavailable"))));

    auto spec = New<TDynamicRetryableClientSpec>();
    spec->Timeout = TDuration::MilliSeconds(200);
    spec->MinInnerTimeout = TDuration::MilliSeconds(10);
    spec->Backoff = TExponentialBackoffOptions{
        .InvocationCount = 1000,
        .MinBackoff = TDuration::MilliSeconds(10),
        .MaxBackoff = TDuration::MilliSeconds(20),
        .BackoffMultiplier = 2.0,
    };

    auto statusProfiler = CreateSyncStatusProfiler();
    auto retryableClient = MakeRetryableClientOverTimestampProvider(
        underlying,
        aqueue->GetInvoker(),
        statusProfiler,
        spec);

    auto result = WaitFor(retryableClient->GetTimestampProvider()->GenerateTimestamps(/*count*/ 1, NObjectClient::InvalidCellTag));
    ASSERT_FALSE(result.IsOK());
    aqueue->Shutdown();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
