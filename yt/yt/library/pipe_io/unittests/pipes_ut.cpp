#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>

#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/net/connection.h>

#include <yt/yt/library/pipe_io/pipe.h>

#include <yt/yt/library/program/program.h>

#include <yt/yt/library/signals/signal_blocking.h>

#include <library/cpp/yt/memory/blob.h>

#include <atomic>
#include <random>

#ifdef _darwin_
    #include <fcntl.h>
    #include <sys/select.h>
#endif


namespace NYT::NPipeIO {

////////////////////////////////////////////////////////////////////////////////

using namespace NConcurrency;
using namespace NNet;

#ifndef _win_

//! NB: You can't set size smaller than that of a page.
constexpr int SmallPipeCapacity = 4096;

TEST(TPipeIOHolderTest, CanInstantiate)
{
    auto pipe = TPipeFactory().Create();

    auto readerHolder = pipe.CreateAsyncReader();
    auto writerHolder = pipe.CreateAsyncWriter();

    WaitUntilSet(readerHolder->Abort());
    WaitUntilSet(writerHolder->Abort());
}

TEST(TPipeTest, EmptyWriterEOF)
{
    auto pipe = TNamedPipe::Create("./empty_namedpipe");
    auto reader = pipe->CreateAsyncReader();
    auto read = reader->Read(TSharedMutableRef::Allocate(1));
    EXPECT_FALSE(read.BlockingWait(TDuration::MilliSeconds(150)));
    auto writer = pipe->CreateAsyncWriter();
    WaitForFast(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(0u, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
}

TEST(TPipeTest, EmptyWriterEOFAfterClose)
{
    auto pipe = TNamedPipe::Create("./empty_closed_namedpipe");
    auto reader = pipe->CreateAsyncReader();
    auto writer = pipe->CreateAsyncWriter();
    WaitForFast(writer->Close())
        .ThrowOnError();
    auto read = reader->Read(TSharedMutableRef::Allocate(1));
    EXPECT_EQ(0u, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
}

#ifdef _darwin_

TEST(TPipeTest, RepeatedEOF)
{
    auto pipe = TNamedPipe::Create("./repeated_eof_namedpipe");
    auto reader = pipe->CreateAsyncReader();
    auto writer = pipe->CreateAsyncWriter();
    WaitForFast(writer->Close().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    for (int index = 0; index < 3; ++index) {
        auto read = reader->Read(TSharedMutableRef::Allocate(1));
        EXPECT_EQ(0u, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
    }
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
}

TEST(TPipeTest, BufferedDataBeforeEOF)
{
    auto pipe = TNamedPipe::Create("./buffered_eof_namedpipe");
    auto reader = pipe->CreateAsyncReader();
    auto writer = pipe->CreateAsyncWriter();
    WaitForFast(writer->Write(TSharedRef::FromString(std::string("xy"))).WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    WaitForFast(writer->Close().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    auto buffer = TSharedMutableRef::Allocate(1);
    for (char expected : std::string("xy")) {
        EXPECT_EQ(1u, WaitForFast(reader->Read(buffer).WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
        EXPECT_EQ(expected, buffer.Begin()[0]);
    }
    for (int index = 0; index < 2; ++index) {
        EXPECT_EQ(0u, WaitForFast(reader->Read(buffer).WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
    }
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
}

TEST(TPipeTest, HighFileDescriptorEOF)
{
    constexpr int MinFD = FD_SETSIZE + 7;
    if (auto limit = GetFileDescriptorLimit(); limit && *limit <= MinFD) {
        GTEST_SKIP() << "RLIMIT_NOFILE is too low to exercise descriptors above FD_SETSIZE";
    }

    auto pipe = TNamedPipe::Create("./high_fd_namedpipe");
    TFileDescriptorGuard fd(::open(pipe->GetPath().c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC));
    ASSERT_GE(fd.Get(), 0);
    TFileDescriptorGuard highFD(::fcntl(fd.Get(), F_DUPFD_CLOEXEC, MinFD));
    ASSERT_GE(highFD.Get(), FD_SETSIZE);

    auto poller = CreateThreadPoolPoller(/*threadCount*/ 1, "HighFDPipeTest");
    auto reader = CreateInputConnectionFromFD(highFD.Release(), pipe->GetPath(), poller, pipe);
    auto read = reader->Read(TSharedMutableRef::Allocate(1));
    EXPECT_FALSE(read.BlockingWait(TDuration::MilliSeconds(150)));
    auto writer = pipe->CreateAsyncWriter();
    WaitForFast(writer->Close().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_EQ(0u, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    poller->Shutdown();
}

// Counts Retry calls, not delayed executor callbacks.
class TCountingPoller
    : public IPoller
{
public:
    explicit TCountingPoller(IPollerPtr underlying)
        : Underlying_(std::move(underlying))
    { }

    void Shutdown() override
    {
        Underlying_->Shutdown();
    }

    bool TryRegister(const IPollablePtr& pollable, std::string poolName) override
    {
        return Underlying_->TryRegister(pollable, std::move(poolName));
    }

    void SetExecutionPool(const IPollablePtr& pollable, std::string poolName) override
    {
        Underlying_->SetExecutionPool(pollable, std::move(poolName));
    }

    TFuture<void> Unregister(const IPollablePtr& pollable) override
    {
        return Underlying_->Unregister(pollable);
    }

    void Arm(TFileDescriptor fd, const IPollablePtr& pollable, EPollControl control) override
    {
        Underlying_->Arm(fd, pollable, control);
    }

    void Retry(const IPollablePtr& pollable) override
    {
        ++RetryCount_;
        Underlying_->Retry(pollable);
    }

    void Unarm(TFileDescriptor fd, const IPollablePtr& pollable) override
    {
        Underlying_->Unarm(fd, pollable);
    }

    IInvokerPtr GetInvoker() const override
    {
        return Underlying_->GetInvoker();
    }

    int GetRetryCount() const
    {
        return RetryCount_.load();
    }

private:
    const IPollerPtr Underlying_;
    std::atomic<int> RetryCount_ = 0;
};

TEST(TPipeTest, RetryOnlyWhileReadIsPending)
{
    auto poller = New<TCountingPoller>(CreateThreadPoolPoller(/*threadCount*/ 1, "PipePollTest"));
    auto pipe = TNamedPipe::Create("./polling_namedpipe");
    auto reader = CreateInputConnectionFromPath(pipe->GetPath(), poller, pipe);
    auto writer = pipe->CreateAsyncWriter();
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(300));
    EXPECT_EQ(0, poller->GetRetryCount());

    auto buffer = TSharedMutableRef::Allocate(1);
    auto dataRead = reader->Read(buffer);
    WaitForPredicate([&] { return poller->GetRetryCount() >= 2; }, {
        .IterationCount = 100,
        .Period = TDuration::MilliSeconds(50),
        .Message = "FIFO polling did not start",
    });
    EXPECT_FALSE(dataRead.IsSet());
    WaitForFast(writer->Write(TSharedRef::FromString(std::string("x"))))
        .ThrowOnError();
    EXPECT_EQ(1u, WaitForFast(dataRead.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
    EXPECT_EQ('x', buffer.Begin()[0]);
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(200));
    auto idleRetryCount = poller->GetRetryCount();
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(300));
    EXPECT_EQ(idleRetryCount, poller->GetRetryCount());

    auto read = reader->Read(buffer);
    EXPECT_FALSE(read.BlockingWait(TDuration::MilliSeconds(150)));
    WaitForFast(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(0u, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).ValueOrThrow());
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(200));
    auto eofRetryCount = poller->GetRetryCount();
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(300));
    EXPECT_EQ(eofRetryCount, poller->GetRetryCount());
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    poller->Shutdown();
}

TEST(TPipeTest, AbortPendingPollingRead)
{
    auto poller = New<TCountingPoller>(CreateThreadPoolPoller(/*threadCount*/ 1, "PipeAbortTest"));
    auto pipe = TNamedPipe::Create("./polling_abort_namedpipe");
    auto reader = CreateInputConnectionFromPath(pipe->GetPath(), poller, pipe);
    auto writer = pipe->CreateAsyncWriter();

    auto read = reader->Read(TSharedMutableRef::Allocate(1));
    WaitForPredicate([&] { return poller->GetRetryCount() >= 2; }, {
        .IterationCount = 100,
        .Period = TDuration::MilliSeconds(50),
        .Message = "FIFO polling did not start",
    });
    EXPECT_FALSE(read.IsSet());
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_EQ(NNet::EErrorCode::Aborted, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).GetCode());

    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(200));
    auto retryCount = poller->GetRetryCount();
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(300));
    EXPECT_EQ(retryCount, poller->GetRetryCount());
    WaitForFast(writer->Close().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    poller->Shutdown();
}

TEST(TPipeTest, AbortBeforeWriterOpened)
{
    auto pipe = TNamedPipe::Create("./abort_unopened_namedpipe");
    auto reader = pipe->CreateAsyncReader();
    auto read = reader->Read(TSharedMutableRef::Allocate(1));
    EXPECT_FALSE(read.BlockingWait(TDuration::MilliSeconds(300)));
    WaitForFast(reader->Abort().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_EQ(NNet::EErrorCode::Aborted, WaitForFast(read.WithTimeout(TDuration::Seconds(5))).GetCode());
}

#endif

TEST(TPipeTest, PrematureEOF)
{
    auto pipe = TNamedPipe::Create("./namedpipe");
    auto reader = pipe->CreateAsyncReader();

    auto buffer = TSharedMutableRef::Allocate(1024 * 1024);
    EXPECT_THROW(WaitForFast(reader->Read(buffer).WithTimeout(TDuration::Seconds(1))).ValueOrThrow(), TErrorException);
}

////////////////////////////////////////////////////////////////////////////////

TBlob ReadAll(IConnectionReaderPtr reader, bool useWaitFor)
{
    auto buffer = TSharedMutableRef::Allocate(1_MB, {.InitializeStorage = false});
    auto whole = TBlob(GetRefCountedTypeCookie<TDefaultBlobTag>());

    while (true)  {
        TErrorOr<size_t> result;
        auto future = reader->Read(buffer);
        if (useWaitFor) {
            result = WaitFor(future);
        } else {
            result = WaitForFast(future);
        }

        if (result.ValueOrThrow() == 0) {
            break;
        }

        whole.Append(buffer.Begin(), result.Value());
    }
    return whole;
}

void WriteAll(IConnectionWriterPtr writer, const char* data, size_t size, size_t blockSize)
{
    while (size > 0) {
        const size_t currentBlockSize = std::min(blockSize, size);
        auto buffer = TSharedRef(data, currentBlockSize, nullptr);
        auto error = WaitFor(writer->Write(buffer));
        THROW_ERROR_EXCEPTION_IF_FAILED(error);
        size -= currentBlockSize;
        data += currentBlockSize;
    }

    {
        auto error = WaitFor(writer->Close());
        THROW_ERROR_EXCEPTION_IF_FAILED(error);
    }
}

TEST(TAsyncWriterTest, AsyncCloseFail)
{
    auto pipe = TPipeFactory().Create();

    auto reader = pipe.CreateAsyncReader();
    auto writer = pipe.CreateAsyncWriter();

    auto queue = New<NConcurrency::TActionQueue>();
    auto readFromPipe =
        BIND(&ReadAll, reader, false)
            .AsyncVia(queue->GetInvoker())
            .Run();

    int length = 200*1024;
    auto buffer = TSharedMutableRef::Allocate(length);
    ::memset(buffer.Begin(), 'a', buffer.Size());

    auto writeResult = WaitForFast(writer->Write(buffer));

    EXPECT_TRUE(writeResult.IsOK())
        << ToString(writeResult);

    auto error = writer->Close();

    auto readResult = WaitForFast(readFromPipe);
    ASSERT_TRUE(readResult.IsOK())
        << ToString(readResult);

    auto closeStatus = WaitForFast(error);
}

TEST(TAsyncWriterTest, WriteFailed)
{
    auto pipe = TPipeFactory().Create();
    auto reader = pipe.CreateAsyncReader();
    auto writer = pipe.CreateAsyncWriter();

    int length = 200*1024;
    auto buffer = TSharedMutableRef::Allocate(length);
    ::memset(buffer.Begin(), 'a', buffer.Size());

    auto asyncWriteResult = writer->Write(buffer);
    YT_UNUSED_FUTURE(reader->Abort());

    EXPECT_FALSE(WaitForFast(asyncWriteResult).IsOK())
        << ToString(WaitForFast(asyncWriteResult));
}

////////////////////////////////////////////////////////////////////////////////

class TPipeReadWriteTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        auto pipe = TPipeFactory().Create();

        Reader = pipe.CreateAsyncReader();
        Writer = pipe.CreateAsyncWriter();
    }

    void TearDown() override
    { }

    IConnectionReaderPtr Reader;
    IConnectionWriterPtr Writer;
};

class TNamedPipeReadWriteTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    { }

    void TearDown() override
    { }

    void SetUpPipes()
    {
        auto pipe = TNamedPipe::Create("./namedpipe");
        Reader = pipe->CreateAsyncReader();
        Writer = pipe->CreateAsyncWriter();
    }

    void SetUpWithCapacity(int capacity)
    {
        auto pipe = TNamedPipe::Create("./namedpipewcap", 0660, capacity);
        Reader = pipe->CreateAsyncReader();
        Writer = pipe->CreateAsyncWriter();
    }

    void SetUpWithDeliveryFence()
    {
        auto pipe = TNamedPipe::Create("./namedpipedelfenced", 0660);
        Reader = pipe->CreateAsyncReader();
        Writer = pipe->CreateAsyncWriter(/*deliveryFenceMode*/ EDeliveryFencedMode::Old);
    }

    IConnectionReaderPtr Reader;
    IConnectionWriterPtr Writer;
};

TEST_F(TPipeReadWriteTest, ReadSomethingSpin)
{
    std::string message("Hello pipe!\n");
    auto buffer = TSharedRef::FromString(message);
    WaitForFast(Writer->Write(buffer))
        .ThrowOnError();
    WaitForFast(Writer->Close())
        .ThrowOnError();

    auto data = TSharedMutableRef::Allocate(1);
    auto whole = TBlob(GetRefCountedTypeCookie<TDefaultBlobTag>());

    while (true) {
        auto result = WaitForFast(Reader->Read(data));
        if (result.ValueOrThrow() == 0) {
            break;
        }
        whole.Append(data.Begin(), result.Value());
    }

    EXPECT_EQ(message, std::string(whole.Begin(), whole.End()));
}

TEST_F(TNamedPipeReadWriteTest, ReadSomethingSpin)
{
    SetUpPipes();

    std::string message("Hello pipe!\n");
    auto buffer = TSharedRef::FromString(message);

    WaitForFast(Writer->Write(buffer))
        .ThrowOnError();
    WaitForFast(Writer->Close())
        .ThrowOnError();

    auto data = TSharedMutableRef::Allocate(1);
    auto whole = TBlob(GetRefCountedTypeCookie<TDefaultBlobTag>());

    while (true) {
        auto result = WaitForFast(Reader->Read(data));
        if (result.ValueOrThrow() == 0) {
            break;
        }
        whole.Append(data.Begin(), result.Value());
    }
    EXPECT_EQ(message, std::string(whole.Begin(), whole.End()));
}


TEST_F(TPipeReadWriteTest, ReadSomethingWait)
{
    std::string message("Hello pipe!\n");
    auto buffer = TSharedRef::FromString(message);
    EXPECT_TRUE(WaitForFast(Writer->Write(buffer)).IsOK());
    WaitFor(Writer->Close())
        .ThrowOnError();
    auto whole = ReadAll(Reader, false);
    EXPECT_EQ(message, std::string(whole.Begin(), whole.End()));
}

TEST_F(TNamedPipeReadWriteTest, ReadSomethingWait)
{
    SetUpPipes();

    std::string message("Hello pipe!\n");
    auto buffer = TSharedRef::FromString(message);
    EXPECT_TRUE(WaitForFast(Writer->Write(buffer)).IsOK());
    WaitFor(Writer->Close())
        .ThrowOnError();
    auto whole = ReadAll(Reader, false);
    EXPECT_EQ(message, std::string(whole.Begin(), whole.End()));
}

TEST_F(TPipeReadWriteTest, ReadWrite)
{
    std::string text("Hello cruel world!\n");
    auto buffer = TSharedRef::FromString(text);
    WaitUntilSet(Writer->Write(buffer));
    auto errorsOnClose = Writer->Close();

    auto textFromPipe = ReadAll(Reader, false);

    auto error = WaitForFast(errorsOnClose);
    EXPECT_TRUE(error.IsOK()) << error.GetMessage();
    EXPECT_EQ(text, std::string(textFromPipe.Begin(), textFromPipe.End()));
}

TEST_F(TNamedPipeReadWriteTest, ReadWrite)
{
    SetUpPipes();

    std::string text("Hello cruel world!\n");
    auto buffer = TSharedRef::FromString(text);
    WaitUntilSet(Writer->Write(buffer));
    auto errorsOnClose = Writer->Close();

    auto textFromPipe = ReadAll(Reader, false);

    auto error = WaitForFast(errorsOnClose);
    EXPECT_TRUE(error.IsOK()) << error.GetMessage();
    EXPECT_EQ(text, std::string(textFromPipe.Begin(), textFromPipe.End()));
}

TEST_F(TNamedPipeReadWriteTest, CapacityJustWorks)
{
    SetUpWithCapacity(SmallPipeCapacity);

    std::string text(5, 'a');
    text.push_back('\n');
    auto writeBuffer = TSharedRef::FromString(text);

    auto writeFuture = Writer->Write(writeBuffer);
    EXPECT_TRUE(WaitForFast(writeFuture).IsOK());

    auto readBuffer = TSharedMutableRef::Allocate(5000, {.InitializeStorage = false});
    auto readResult = WaitForFast(Reader->Read(readBuffer));

    EXPECT_EQ(text, std::string(readBuffer.Begin(), readResult.Value()));
}

TEST_F(TNamedPipeReadWriteTest, CapacityOverflow)
{
    SetUpWithCapacity(SmallPipeCapacity);
    auto readerQueue = New<NConcurrency::TActionQueue>("Reader");

    std::string text(5000, 'a');
    text.push_back('\n');
    auto writeBuffer = TSharedRef::FromString(text);
    auto writeFuture = Writer->Write(writeBuffer);

    TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
    EXPECT_FALSE(writeFuture.IsSet());

    auto readFuture = BIND([&] {
        auto readBuffer = TSharedMutableRef::Allocate(6000, {.InitializeStorage = false});
        auto readResult = WaitForFast(Reader->Read(readBuffer));

        EXPECT_TRUE(readResult.IsOK());
        EXPECT_EQ(text.substr(0, 4096), TStringBuf(readBuffer.Begin(), readResult.Value()));
    })
        .AsyncVia(readerQueue->GetInvoker())
        .Run();

    EXPECT_TRUE(WaitForFast(readFuture).IsOK());
    EXPECT_TRUE(WaitForFast(writeFuture).IsOK());
}

TEST_F(TNamedPipeReadWriteTest, CapacityDontDiscardSurplus)
{
    SetUpWithCapacity(SmallPipeCapacity);
    auto readerQueue = New<NConcurrency::TActionQueue>("Reader");
    auto writerQueue = New<NConcurrency::TActionQueue>("Writer");

    std::string text(5000, 'a');
    text.push_back('\n');

    auto writeFuture = BIND(&WriteAll, Writer, text.data(), text.size(), text.size())
        .AsyncVia(writerQueue->GetInvoker())
        .Run();

    TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
    EXPECT_FALSE(writeFuture.IsSet());

    auto readFuture = BIND(&ReadAll, Reader, false)
        .AsyncVia(readerQueue->GetInvoker())
        .Run();

    auto readResult = WaitForFast(readFuture).ValueOrThrow();
    EXPECT_EQ(text, TStringBuf(readResult.Begin(), readResult.End()));

    EXPECT_TRUE(WaitForFast(writeFuture).IsOK());
}

#if defined(_linux_)

// Just does not work :(
TEST_F(TNamedPipeReadWriteTest, DISABLED_DeliveryFencedWriteOldJustWorks)
{
    SetUpWithDeliveryFence();

    std::string text("aabbb");
    auto writeBuffer = TSharedRef::FromString(text);
    auto writeFuture = Writer->Write(writeBuffer);

    auto readBuffer = TSharedMutableRef::Allocate(2, {.InitializeStorage = false});
    auto readResult = WaitForFast(Reader->Read(readBuffer));
    EXPECT_EQ("aa", TStringBuf(readBuffer.Begin(), readResult.Value()));

    EXPECT_FALSE(writeFuture.IsSet());

    readBuffer = TSharedMutableRef::Allocate(10, {.InitializeStorage = false});
    readResult = WaitForFast(Reader->Read(readBuffer));
    EXPECT_EQ("bbb", TStringBuf(readBuffer.Begin(), readResult.Value()));

    // Future is set only after the entire buffer is read.
    EXPECT_TRUE(WaitForFast(writeFuture).IsOK());
}

class TNewDeliveryFencedWriteTestFixture
    : public ::testing::TestWithParam<bool>
{
protected:
    void SetUp() override
    {
        static const NLogging::TLogger Logger("TNewDeliveryFencedWriteTestFixture");

        auto version = ParseLinuxKernelVersion();
        YT_VERIFY(!version.empty());

        YT_TLOG_DEBUG("Parsed kernel version")
            .With("Release", version[0])
            .With("VersionTuple", version);

        if (version < std::vector{5, 15}) {
            GTEST_SKIP()
                << "Kernel version is too old. Version: "
                << version[0]
                << ", parsed_version: "
                << ToString(version)
                << ", it should be at least 5.15";
        }

        auto readerFirst = GetParam();
        auto pipe = TNamedPipe::Create("./namedpipedelfenced", 0660);
        if (!readerFirst) {
            Reader = pipe->CreateAsyncReader();
        }
        Writer = pipe->CreateAsyncWriter(/*deliveryFenceMode*/ EDeliveryFencedMode::New);
        if (readerFirst) {
            Reader = pipe->CreateAsyncReader();
        }
    }

    void TearDown() override
    { }

    IConnectionReaderPtr Reader;
    IConnectionWriterPtr Writer;
};

YT_TRY_BLOCK_SIGNAL_FOR_PROCESS(SIGRTMIN, NSignals::GetDefaultSignalBlockingCallback(NLogging::TLogger("PipesTest")));

#define EXPECT_ERROR_IS_OK(...) do { \
        auto error = __VA_ARGS__; \
        if (!error.IsOK()) { \
            Cerr << "Error: " << ToString(error) << Endl; \
        } \
        EXPECT_TRUE(error.IsOK()); \
    } while (false);

TEST_P(TNewDeliveryFencedWriteTestFixture, JustWorks)
{
    constexpr TDuration ReadDelay = TDuration::MilliSeconds(10);

    std::string text("aabbb");
    auto writeBuffer = TSharedRef::FromString(text);
    auto writeFuture = Writer->Write(writeBuffer);

    auto readBuffer = TSharedMutableRef::Allocate(2, {.InitializeStorage = false});
    auto readResult = WaitForFast(Reader->Read(readBuffer).WithTimeout(TDuration::Seconds(5)));
    EXPECT_ERROR_IS_OK(readResult);

    EXPECT_EQ("aa", TStringBuf(readBuffer.Begin(), readResult.ValueOrThrow()));

    Sleep(ReadDelay);

    EXPECT_FALSE(writeFuture.IsSet());

    readBuffer = TSharedMutableRef::Allocate(10, {.InitializeStorage = false});
    readResult = WaitForFast(Reader->Read(readBuffer));
    EXPECT_EQ("bbb", TStringBuf(readBuffer.Begin(), readResult.Value()));

    // Future is set only after the entire buffer is read.
    EXPECT_ERROR_IS_OK(WaitForFast(writeFuture.WithTimeout(TDuration::Seconds(5))));
}

TEST_P(TNewDeliveryFencedWriteTestFixture, MultipleTimes)
{
    constexpr TDuration ReadDelay = TDuration::MilliSeconds(10);

    for (int i = 0; i < 10; ++i) {
        std::string text("aabbb");

        auto writeBuffer = TSharedRef::FromString(text);
        auto writeFuture = Writer->Write(writeBuffer);

        for (int index = 0; index < ssize(text); ++index) {
            Sleep(ReadDelay);

            EXPECT_FALSE(writeFuture.IsSet());

            auto readBuffer = TSharedMutableRef::Allocate(1, {.InitializeStorage = false});
            auto readResult = WaitForFast(Reader->Read(readBuffer).WithTimeout(TDuration::Seconds(5)));
            EXPECT_ERROR_IS_OK(readResult);

            EXPECT_EQ(std::string(1, text[index]), std::string(readBuffer.Begin(), readResult.Value()));
        }

        EXPECT_ERROR_IS_OK(WaitForFast(writeFuture.WithTimeout(TDuration::Seconds(5))));
    }
}

TEST_P(TNewDeliveryFencedWriteTestFixture, ReadBeforeWrite)
{
    auto readBuffer = TSharedMutableRef::Allocate(10, {.InitializeStorage = false});
    auto readFuture = Reader->Read(readBuffer).WithTimeout(TDuration::Seconds(5));

    EXPECT_FALSE(readFuture.IsSet());

    std::string text("aabbb");

    auto writeBuffer = TSharedRef::FromString(text);
    auto writeResult = WaitForFast(Writer->Write(writeBuffer).WithTimeout(TDuration::Seconds(5)));
    EXPECT_ERROR_IS_OK(writeResult);

    auto readResult = WaitForFast(readFuture);
    EXPECT_ERROR_IS_OK(readResult);
    EXPECT_EQ("aabbb", TStringBuf(readBuffer.Begin(), readResult.Value()));
}

TEST_P(TNewDeliveryFencedWriteTestFixture, HugeData)
{
    constexpr size_t LargeDataSize = 256_KB;
    constexpr size_t ChunkSize = 1_KB;
    constexpr TDuration ReadDelay = TDuration::MilliSeconds(10);

    std::string largeData(LargeDataSize, 'X');

    auto writeFuture = Writer->Write(TSharedRef::FromString(largeData));

    std::string receivedData;
    size_t totalRead = 0;

    while (totalRead < LargeDataSize) {
        EXPECT_FALSE(writeFuture.IsSet());

        auto readBuffer = TSharedMutableRef::Allocate(ChunkSize);

        auto readResult = WaitFor(Reader->Read(readBuffer)
            .WithTimeout(TDuration::Seconds(10)));

        EXPECT_ERROR_IS_OK(readResult);

        size_t bytesRead = readResult.Value();
        receivedData.append(readBuffer.Begin(), bytesRead);
        totalRead += bytesRead;

        Sleep(ReadDelay);
    }

    EXPECT_EQ(LargeDataSize, totalRead);
    EXPECT_EQ(largeData, receivedData);
    EXPECT_ERROR_IS_OK(WaitForFast(writeFuture.WithTimeout(TDuration::Seconds(5))));
}

INSTANTIATE_TEST_SUITE_P(
    TNewDeliveryFencedWriteTests,
    TNewDeliveryFencedWriteTestFixture,
    ::testing::Bool());

#endif

////////////////////////////////////////////////////////////////////////////////

class TPipeBigReadWriteTest
    : public TPipeReadWriteTest
    , public ::testing::WithParamInterface<std::pair<size_t, size_t>>
{ };

TEST_P(TPipeBigReadWriteTest, RealReadWrite)
{
    size_t dataSize, blockSize;
    std::tie(dataSize, blockSize) = GetParam();

    auto queue = New<NConcurrency::TActionQueue>();

    std::vector<char> data(dataSize, 'a');

    YT_UNUSED_FUTURE(BIND([&] {
        auto dice = std::bind(
            std::uniform_int_distribution<int>(0, 127),
            std::default_random_engine());
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = dice();
        }
    })
    .AsyncVia(queue->GetInvoker()).Run());

    auto writeError =  BIND(&WriteAll, Writer, data.data(), data.size(), blockSize)
        .AsyncVia(queue->GetInvoker())
        .Run();
    auto readFromPipe = BIND(&ReadAll, Reader, true)
        .AsyncVia(queue->GetInvoker())
        .Run();

    auto textFromPipe = WaitForFast(readFromPipe).ValueOrThrow();
    EXPECT_EQ(data.size(), textFromPipe.Size());
    auto result = std::mismatch(textFromPipe.Begin(), textFromPipe.End(), data.begin());
    EXPECT_TRUE(std::equal(textFromPipe.Begin(), textFromPipe.End(), data.begin())) <<
        (result.first - textFromPipe.Begin()) << " " << static_cast<int>(*result.first);
}

INSTANTIATE_TEST_SUITE_P(
    ValueParametrized,
    TPipeBigReadWriteTest,
    ::testing::Values(
        std::pair(2000 * 4096, 4096),
        std::pair(100 * 4096, 10000),
        std::pair(100 * 4096, 100),
        std::pair(100, 4096)));

#endif

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPipeIO
