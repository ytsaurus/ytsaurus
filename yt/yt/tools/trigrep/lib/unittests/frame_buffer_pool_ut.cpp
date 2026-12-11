#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/io/frame_buffer_pool.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <library/cpp/yt/memory/weak_ptr.h>

#include <util/generic/size_literals.h>

#include <utility>

namespace NYT::NTrigrep::NIO {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TFrameBufferPoolTest
    : public ::testing::Test
{
protected:
    const TFrameBufferPoolPtr Pool_ = New<TFrameBufferPool>(/*maxBuffersPerThread*/ 2);
    const IThreadPoolPtr OtherThread_ = CreateThreadPool(/*threadCount*/ 1, "OtherThread");

    void TearDown() override
    {
        OtherThread_->Shutdown();
    }

    TFrameBuffer AcquireOnOtherThread(i64 size)
    {
        return BIND([this, size] {
            return Pool_->Acquire(size);
        })
            .AsyncVia(OtherThread_->GetInvoker())
            .Run()
            .AsUnique()
            .BlockingGet()
            .ValueOrThrow();
    }
};

TEST_F(TFrameBufferPoolTest, ReusesDestroyedBufferOnItsThread)
{
    char* data = nullptr;
    TSharedRangeHolderPtr memoryHolder;
    {
        auto buffer = Pool_->Acquire(100);
        data = buffer.Data().Begin();
        memoryHolder = buffer.Data().GetHolder();
    }

    EXPECT_EQ(data, Pool_->Acquire(100).Data().Begin());
}

TEST_F(TFrameBufferPoolTest, ReturnsBufferToThreadThatAcquiredIt)
{
    char* data = nullptr;
    TSharedRangeHolderPtr memoryHolder;
    {
        auto buffer = AcquireOnOtherThread(100);
        data = buffer.Data().Begin();
        memoryHolder = buffer.Data().GetHolder();
    }

    EXPECT_NE(data, Pool_->Acquire(100).Data().Begin());
    EXPECT_EQ(data, AcquireOnOtherThread(100).Data().Begin());
}

TEST_F(TFrameBufferPoolTest, ReusesBufferForSlightlyLargerSize)
{
    char* data = nullptr;
    TSharedRangeHolderPtr memoryHolder;
    {
        auto buffer = Pool_->Acquire(100);
        data = buffer.Data().Begin();
        memoryHolder = buffer.Data().GetHolder();
    }

    EXPECT_EQ(data, Pool_->Acquire(101).Data().Begin());
}

TEST_F(TFrameBufferPoolTest, DropsTooSmallBuffersWhenAllocatingLargerOne)
{
    TWeakPtr<TSharedRangeHolder> smallHolder;
    {
        auto small = Pool_->Acquire(100);
        smallHolder = MakeWeak(small.Data().GetHolder());
    }

    i64 largeSize = 1_MB;
    auto large = Pool_->Acquire(largeSize);
    EXPECT_TRUE(smallHolder.IsExpired());
    EXPECT_GE(std::ssize(large.Data()), largeSize);
}

TEST_F(TFrameBufferPoolTest, DropsOldestBufferBeyondMaxBuffersPerThread)
{
    std::vector<TWeakPtr<TSharedRangeHolder>> holders;
    {
        std::vector<TFrameBuffer> buffers;
        for (int index = 0; index < 3; ++index) {
            buffers.push_back(Pool_->Acquire(100));
            holders.push_back(MakeWeak(buffers.back().Data().GetHolder()));
        }

        for (auto& buffer : buffers) {
            std::exchange(buffer, {});
        }
    }

    EXPECT_TRUE(holders[0].IsExpired());
    EXPECT_FALSE(holders[1].IsExpired());
    EXPECT_FALSE(holders[2].IsExpired());
}

TEST_F(TFrameBufferPoolTest, AssignmentReturnsReplacedBuffer)
{
    auto buffer = Pool_->Acquire(100);
    char* data = buffer.Data().Begin();
    auto memoryHolder = buffer.Data().GetHolder();
    buffer = Pool_->Acquire(100);

    EXPECT_NE(data, buffer.Data().Begin());
    EXPECT_EQ(data, Pool_->Acquire(100).Data().Begin());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIO
