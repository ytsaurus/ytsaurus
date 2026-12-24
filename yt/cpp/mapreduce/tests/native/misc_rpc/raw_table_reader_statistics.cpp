#include <yt/cpp/mapreduce/tests/yt_unittest_lib/yt_unittest_lib.h>

#include <yt/cpp/mapreduce/client/client_reader.h>
#include <yt/cpp/mapreduce/client/transaction_pinger.h>

#include <yt/cpp/mapreduce/common/retry_lib.h>
#include <yt/cpp/mapreduce/common/wait_proxy.h>

#include <yt/cpp/mapreduce/interface/errors.h>
#include <yt/cpp/mapreduce/interface/retry_policy.h>

#include <yt/cpp/mapreduce/rpc_client/raw_client.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/table_reader.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/datetime/base.h>

#include <util/generic/scope.h>

#include <util/stream/file.h>

#include <util/string/cast.h>

#include <util/system/tempfile.h>

#include <exception>
#include <stdexcept>
#include <utility>

namespace NYT::NTesting {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TRawTableReaderStatisticsTest, PartialReadAndRetry)
{
    TTestFixture fixture;
    const auto path = fixture.GetWorkingDir() + "/table";
    WriteTable(fixture.GetClient(), path, {TNode()("value", 1), TNode()("value", 2)});
    TConfig::Get()->RetryInterval = TDuration::MilliSeconds(2);
    auto reader = fixture.GetClient()->CreateRawReader(path, TFormat::YsonBinary());
    EXPECT_FALSE(reader->GetStatistics());

    char byte;
    ASSERT_EQ(reader->Read(&byte, 1), 1u);
    const auto first = reader->GetStatistics();
    ASSERT_TRUE(first);
    ASSERT_TRUE(first->Accumulated.Client);
    ASSERT_TRUE(first->Accumulated.Client->DataReadTiming);
    EXPECT_EQ(first->AttemptCount, 1);
    EXPECT_EQ(first->RetryTime, TDuration::Zero());

    ASSERT_TRUE(reader->Retry(Nothing(), 1u, std::make_exception_ptr(std::runtime_error("Retry read"))));
    const auto reopened = reader->GetStatistics();
    ASSERT_TRUE(reopened);
    EXPECT_EQ(reopened->AttemptCount, 2);
    // The replacement stream has only read its metadata. Its first rowset is still pending.
    EXPECT_TRUE(reopened->Accumulated.Remote == first->Accumulated.Remote);
    EXPECT_GT(reopened->RetryTime, TDuration::Zero());

    reader->ResetRetries();
    EXPECT_FALSE(reader->ReadAll().empty());
    const auto finished = reader->GetStatistics();
    ASSERT_TRUE(finished);
    ASSERT_TRUE(finished->Accumulated.Client);
    EXPECT_EQ(finished->AttemptCount, 2);
    EXPECT_EQ(finished->Accumulated.Remote.Defined(), first->Accumulated.Remote.Defined());
    EXPECT_GE(finished->Accumulated.Client->TotalTime, first->Accumulated.Client->TotalTime);
    EXPECT_GE(finished->TotalTime, finished->RetryTime);
    EXPECT_EQ(finished->RetryTime, reopened->RetryTime);
    if (first->Accumulated.Remote && finished->Accumulated.Remote) {
        EXPECT_GT(finished->Accumulated.Remote->TotalTime, first->Accumulated.Remote->TotalTime);
    }

    EXPECT_EQ(reader->Read(&byte, 1), 0u);
    EXPECT_TRUE(reader->GetStatistics() == finished);
}

TEST(TRawTableReaderStatisticsTest, RetryAfterEofAndCompletionLog)
{
    TTestFixture fixture;
    TTempFile logFile(MakeTempName());
    auto previousLogger = GetLogger();
    SetLogger(nullptr);
    Y_DEFER {
        if (previousLogger) {
            SetLogger(previousLogger);
        } else {
            SetUseCoreLog();
        }
    };
    const auto path = fixture.GetWorkingDir() + "/empty";
    fixture.GetClient()->Create(path, NT_TABLE);
    auto reader = fixture.GetClient()->CreateRawReader(path, TFormat::YsonBinary());
    reader->ReadAll();

    const auto finished = reader->GetStatistics();
    ASSERT_TRUE(finished);
    EXPECT_EQ(finished->AttemptCount, 1);
    ASSERT_TRUE(finished->Accumulated.Client);
    EXPECT_TRUE(reader->GetStatistics() == finished);

    SetLogger(CreateFileLogger(ILogger::DEBUG, logFile.Name()));
    reader->ResetRetries();
    ASSERT_TRUE(reader->Retry(Nothing(), Nothing(), std::make_exception_ptr(std::runtime_error("Restart at EOF"))));
    reader->ReadAll();
    const auto restarted = reader->GetStatistics();
    ASSERT_TRUE(restarted);
    ASSERT_TRUE(restarted->Accumulated.Client);
    EXPECT_EQ(restarted->AttemptCount, 2);
    reader->Abort();
    EXPECT_TRUE(reader->GetStatistics() == restarted);

    auto lastAttemptTime = restarted->Accumulated.Client->TotalTime - finished->Accumulated.Client->TotalTime;
    auto expected = ", Total: " + ::ToString(lastAttemptTime.MicroSeconds()) + "us, Decode: ";
    TFileInput input(logFile.Name());
    TString line;
    while (input.ReadLine(line)) {
        if (line.Contains("RPC table read finished")) {
            EXPECT_TRUE(line.Contains(expected)) << line;
            return;
        }
    }
    FAIL() << "Missing RPC completion log";
}

TEST(TRawTableReaderStatisticsTest, RetryFailsBeforeNextAttempt)
{
    TTestFixture fixture;
    const auto path = fixture.GetWorkingDir() + "/table";
    WriteTable(fixture.GetClient(), path, {TNode()("value", 1)});
    TConfig::Get()->RetryInterval = TDuration::MilliSeconds(2);
    TRichYPath richPath(path);
    richPath.AddRange(TReadRange().Exact(TReadLimit().RowIndex(0)));
    auto reader = fixture.GetClient()->CreateRawReader(richPath, TFormat::YsonBinary());
    reader->ReadAll();
    const auto finished = reader->GetStatistics();
    ASSERT_TRUE(finished);
    ASSERT_TRUE(finished->Accumulated.Client);

    // Only range 0 exists. The retry fails after sleeping, while the old stream is still installed.
    auto error = std::make_exception_ptr(std::runtime_error("Restart at EOF"));
    EXPECT_FALSE(reader->Retry(1u, 0u, error));
    const auto failed = reader->GetStatistics();
    ASSERT_TRUE(failed);
    EXPECT_EQ(failed->AttemptCount, 1);
    EXPECT_GT(failed->RetryTime, finished->RetryTime);
    EXPECT_GT(failed->TotalTime, finished->TotalTime);
    EXPECT_TRUE(failed->Accumulated == finished->Accumulated);
    Sleep(TDuration::MilliSeconds(1));
    EXPECT_TRUE(reader->GetStatistics() == failed);
}

TEST(TRawTableReaderStatisticsTest, FailedReopen)
{
    TTestFixture fixture;
    const auto path = fixture.GetWorkingDir() + "/table";
    WriteTable(fixture.GetClient(), path, {TNode()("value", 1)});
    auto reader = fixture.GetClient()->CreateRawReader(
        path,
        TFormat::YsonBinary(),
        TTableReaderOptions().CreateTransaction(false));
    char byte;
    ASSERT_EQ(reader->Read(&byte, 1), 1u);
    const auto first = reader->GetStatistics();
    ASSERT_TRUE(first);
    fixture.GetClient()->Remove(path);

    reader->ResetRetries();
    EXPECT_FALSE(reader->Retry(Nothing(), Nothing(), std::make_exception_ptr(std::runtime_error("Retry read"))));
    const auto failed = reader->GetStatistics();
    ASSERT_TRUE(failed);
    EXPECT_EQ(failed->AttemptCount, 2);
    EXPECT_TRUE(failed->Accumulated.Client);
    EXPECT_EQ(failed->RetryTime, TDuration::Zero());
    EXPECT_TRUE(failed->Accumulated.Remote == first->Accumulated.Remote);
    EXPECT_TRUE(reader->GetStatistics() == failed);
}

TEST(TRawTableReaderStatisticsTest, AbortPartialRead)
{
    TTestFixture fixture;
    const auto path = fixture.GetWorkingDir() + "/table";
    WriteTable(fixture.GetClient(), path, {TNode()("value", 1)});
    auto reader = fixture.GetClient()->CreateRawReader(path, TFormat::YsonBinary());
    char byte;
    ASSERT_EQ(reader->Read(&byte, 1), 1u);
    reader->Abort();
    const auto aborted = reader->GetStatistics();
    ASSERT_TRUE(aborted);
    EXPECT_EQ(aborted->AttemptCount, 1);
    EXPECT_TRUE(aborted->Accumulated.Client);
    EXPECT_THROW(reader->Read(&byte, 1), TInputStreamAbortedError);
    EXPECT_TRUE(reader->GetStatistics() == aborted);
}

class TFailingOpenClient
    : public NDetail::TRpcRawClient
{
public:
    TFailingOpenClient(const TConfigPtr& config, std::exception_ptr error)
        : TRpcRawClient(NDetail::TApiClients{}, config)
        , Error_(std::move(error))
    { }

    std::unique_ptr<IAbortableInputStream> ReadTable(
        const TTransactionId& /*transactionId*/,
        const TRichYPath& /*path*/,
        const TFormat& /*format*/,
        const TTableReaderOptions& /*options*/) override
    {
        std::rethrow_exception(Error_);
    }

private:
    const std::exception_ptr Error_;
};

TClientReader CreateFailingReader(std::exception_ptr error)
{
    auto config = ::MakeIntrusive<TConfig>();
    config->RetryCount = 3;
    config->RetryInterval = TDuration::MilliSeconds(2);
    auto rawClient = ::MakeIntrusive<TFailingOpenClient>(config, std::move(error));
    TClientContext context;
    context.Config = config;
    return TClientReader(
        "//table",
        rawClient,
        CreateDefaultClientRetryPolicy(CreateDefaultRetryConfigProvider(), config),
        nullptr,
        context,
        TTransactionId{},
        TFormat::YsonBinary(),
        TTableReaderOptions().CreateTransaction(false),
        /*useFormatFromTableAttributes*/ false);
}

TEST(TRawTableReaderStatisticsTest, RetriesWhileOpening)
{
    auto error = std::make_exception_ptr(std::runtime_error("Open failed"));
    auto reader = CreateFailingReader(error);
    EXPECT_THROW(reader.ReadAll(), std::runtime_error);
    const auto failed = reader.GetStatistics();
    ASSERT_TRUE(failed);
    EXPECT_EQ(failed->AttemptCount, 3);
    EXPECT_FALSE(failed->Accumulated.Client);
    EXPECT_FALSE(failed->Accumulated.Remote);
    EXPECT_GT(failed->RetryTime, TDuration::Zero());
    EXPECT_GE(failed->TotalTime, failed->RetryTime);

    // The policy is exhausted. A rejected retry must leave the snapshot frozen.
    EXPECT_FALSE(reader.Retry(Nothing(), Nothing(), error));
    EXPECT_TRUE(reader.GetStatistics() == failed);
}

class TInterruptedWaitProxy
    : public NDetail::TDefaultWaitProxy
{
public:
    void Sleep(TDuration duration) override
    {
        TDefaultWaitProxy::Sleep(duration);
        ythrow TRequestRetriesTimeout() << "Interrupted backoff";
    }
};

class TRawTableReaderBackoffTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        NDetail::TWaitProxy::Get()->SetProxy(::MakeIntrusive<TInterruptedWaitProxy>());
    }

    void TearDown() override
    {
        *NDetail::TWaitProxy::Get() = std::move(PreviousWaitProxy_);
    }

private:
    NDetail::TWaitProxy PreviousWaitProxy_ = *NDetail::TWaitProxy::Get();
};

TEST_F(TRawTableReaderBackoffTest, InterruptedSleep)
{
    auto error = std::make_exception_ptr(std::runtime_error("Open failed"));
    auto reader = CreateFailingReader(error);
    auto retryTime = TDuration::Zero();
    auto expectFrozen = [&] (i64 attemptCount) {
        const auto snapshot = reader.GetStatistics();
        ASSERT_TRUE(snapshot);
        EXPECT_EQ(snapshot->AttemptCount, attemptCount);
        EXPECT_GT(snapshot->RetryTime, retryTime);
        EXPECT_GE(snapshot->TotalTime, snapshot->RetryTime);
        retryTime = snapshot->RetryTime;
        Sleep(TDuration::MilliSeconds(1));
        EXPECT_TRUE(reader.GetStatistics() == snapshot);
    };

    ASSERT_THROW(reader.ReadAll(), TRequestRetriesTimeout);
    expectFrozen(1);

    // The explicit retry sleeps before issuing another ReadTable.
    ASSERT_THROW(reader.Retry(Nothing(), Nothing(), error), TRequestRetriesTimeout);
    expectFrozen(1);

    // After ResetRetries the first sleep happens inside the new request.
    reader.ResetRetries();
    EXPECT_FALSE(reader.Retry(Nothing(), Nothing(), error));
    expectFrozen(2);
}

TEST(TRawTableReaderStatisticsTest, NonStdExceptionOnReopen)
{
    struct TOpenError
    { };

    auto error = std::make_exception_ptr(TOpenError{});
    auto reader = CreateFailingReader(error);
    ASSERT_THROW(reader.ReadAll(), TOpenError);
    reader.ResetRetries();
    ASSERT_THROW(reader.Retry(Nothing(), Nothing(), error), TOpenError);

    const auto failed = reader.GetStatistics();
    ASSERT_TRUE(failed);
    EXPECT_EQ(failed->AttemptCount, 2);
    Sleep(TDuration::MilliSeconds(1));
    EXPECT_TRUE(reader.GetStatistics() == failed);
}

TEST(TRawTableReaderStatisticsTest, AccumulateObservedFields)
{
    const auto unit = TDuration::MilliSeconds(1);
    TTableReaderStatistics::TTiming result;
    NApi::TTableReaderTimingStatistics snapshot;
    snapshot.TotalTime = unit;
    result += NDetail::FromApiTableReaderTiming(snapshot);
    EXPECT_FALSE(result.Remote);

    auto& remote = snapshot.Remote.emplace();
    remote.TotalTime = 10 * unit;
    remote.EncodeTime = 3 * unit;
    remote.WriteStallTime = 2 * unit;
    remote.WindowDrainedTime = unit;
    result += NDetail::FromApiTableReaderTiming(snapshot);
    ASSERT_TRUE(result.Remote);
    EXPECT_FALSE(result.Remote->MasterFetchTime);
    EXPECT_FALSE(result.Remote->DataReadTiming);

    remote.MasterFetchTime = TDuration::Zero();
    remote.DataReadTiming = NChunkClient::TTimingStatistics{
        .WaitTime = unit,
        .ReadTime = 2 * unit,
        .IdleTime = 3 * unit,
    };
    snapshot.DataReadTiming = remote.DataReadTiming;
    result += NDetail::FromApiTableReaderTiming(snapshot);
    snapshot.Remote.reset();
    result += NDetail::FromApiTableReaderTiming(snapshot);

    ASSERT_TRUE(result.Client);
    const auto& client = *result.Client;
    EXPECT_EQ(client.TotalTime, 4 * unit);
    ASSERT_TRUE(client.DataReadTiming);
    EXPECT_EQ(client.DataReadTiming->WaitTime, 2 * unit);
    EXPECT_EQ(client.DataReadTiming->ReadTime, 4 * unit);
    EXPECT_EQ(client.DataReadTiming->IdleTime, 6 * unit);

    ASSERT_TRUE(result.Remote);
    const auto& sum = *result.Remote;
    EXPECT_EQ(sum.TotalTime, 20 * unit);
    ASSERT_TRUE(sum.MasterFetchTime);
    EXPECT_EQ(*sum.MasterFetchTime, TDuration::Zero());
    ASSERT_TRUE(sum.DataReadTiming);
    EXPECT_EQ(sum.DataReadTiming->WaitTime, unit);
    EXPECT_EQ(sum.DataReadTiming->ReadTime, 2 * unit);
    EXPECT_EQ(sum.DataReadTiming->IdleTime, 3 * unit);
    EXPECT_EQ(sum.EncodeTime, 6 * unit);
    EXPECT_EQ(sum.WriteStallTime, 4 * unit);
    EXPECT_EQ(sum.WindowDrainedTime, 2 * unit);
}

TEST(TRawTableReaderStatisticsTest, AccumulateRemoteOnly)
{
    const auto unit = TDuration::MilliSeconds(1);
    TTableReaderStatistics::TTiming timing;
    timing.Remote.GetOrEmplace().MasterFetchTime = unit;

    TTableReaderStatistics::TTiming result;
    result += timing;
    result += timing;

    EXPECT_FALSE(result.Client);
    ASSERT_TRUE(result.Remote);
    ASSERT_TRUE(result.Remote->MasterFetchTime);
    EXPECT_EQ(*result.Remote->MasterFetchTime, 2 * unit);
    EXPECT_FALSE(result.Remote->DataReadTiming);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTesting
