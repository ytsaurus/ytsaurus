#include <yt/yt/flow/library/cpp/connectors/common/ordered_delivery_queue.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/test_framework/framework.h>

#include <vector>

namespace NYT::NFlow {
namespace {

TEST(TOrderedDeliveryQueueTest, CompletesInEnqueueOrder)
{
    auto queue = New<TOrderedDeliveryQueue>();
    auto first = NewPromise<void>();
    auto second = NewPromise<void>();
    auto firstResult = queue->Enqueue(first.ToFuture());
    auto secondResult = queue->Enqueue(second.ToFuture());

    first.Set();
    EXPECT_TRUE(firstResult.IsSet());
    EXPECT_TRUE(NConcurrency::WaitFor(firstResult).IsOK());
    EXPECT_FALSE(secondResult.IsSet());

    second.Set();
    EXPECT_TRUE(secondResult.IsSet());
    EXPECT_TRUE(NConcurrency::WaitFor(secondResult).IsOK());
    EXPECT_FALSE(queue->GetTerminalError());
}

TEST(TOrderedDeliveryQueueTest, LaterSuccessWaitsForHead)
{
    auto queue = New<TOrderedDeliveryQueue>();
    auto head = NewPromise<void>();
    auto tail = NewPromise<void>();
    auto headResult = queue->Enqueue(head.ToFuture());
    auto tailResult = queue->Enqueue(tail.ToFuture());

    tail.Set();
    EXPECT_FALSE(headResult.IsSet());
    EXPECT_FALSE(tailResult.IsSet());

    head.Set();
    EXPECT_TRUE(NConcurrency::WaitFor(headResult).IsOK());
    EXPECT_TRUE(NConcurrency::WaitFor(tailResult).IsOK());
}

TEST(TOrderedDeliveryQueueTest, HeadFailureFailsPendingAndLatches)
{
    auto queue = New<TOrderedDeliveryQueue>();
    auto head = NewPromise<void>();
    auto middle = NewPromise<void>();
    auto tail = NewPromise<void>();
    auto headResult = queue->Enqueue(head.ToFuture());
    auto middleResult = queue->Enqueue(middle.ToFuture());
    auto tailResult = queue->Enqueue(tail.ToFuture());

    middle.Set();
    head.Set(TError("head failed"));

    ASSERT_TRUE(headResult.IsSet());
    ASSERT_TRUE(middleResult.IsSet());
    ASSERT_TRUE(tailResult.IsSet());
    EXPECT_EQ(NConcurrency::WaitFor(headResult).GetMessage(), "head failed");
    EXPECT_EQ(NConcurrency::WaitFor(middleResult).GetMessage(), "head failed");
    EXPECT_EQ(NConcurrency::WaitFor(tailResult).GetMessage(), "head failed");

    auto terminalError = queue->GetTerminalError();
    ASSERT_TRUE(terminalError);
    EXPECT_EQ(terminalError->GetMessage(), "head failed");

    tail.Set();
    EXPECT_EQ(NConcurrency::WaitFor(tailResult).GetMessage(), "head failed");
}

TEST(TOrderedDeliveryQueueTest, LaterFailureWaitsForHeadSuccess)
{
    auto queue = New<TOrderedDeliveryQueue>();
    auto head = NewPromise<void>();
    auto tail = NewPromise<void>();
    auto headResult = queue->Enqueue(head.ToFuture());
    auto tailResult = queue->Enqueue(tail.ToFuture());

    tail.Set(TError("tail failed"));
    EXPECT_FALSE(headResult.IsSet());
    EXPECT_FALSE(tailResult.IsSet());
    EXPECT_FALSE(queue->GetTerminalError());

    head.Set();
    EXPECT_TRUE(NConcurrency::WaitFor(headResult).IsOK());
    EXPECT_EQ(NConcurrency::WaitFor(tailResult).GetMessage(), "tail failed");
    EXPECT_TRUE(queue->GetTerminalError());
}

TEST(TOrderedDeliveryQueueTest, EnqueueAfterLatchFailsImmediately)
{
    auto queue = New<TOrderedDeliveryQueue>();
    auto head = NewPromise<void>();
    auto headResult = queue->Enqueue(head.ToFuture());
    head.Set(TError("head failed"));
    ASSERT_TRUE(headResult.IsSet());

    auto neverSet = NewPromise<void>();
    auto laterResult = queue->Enqueue(neverSet.ToFuture());
    ASSERT_TRUE(laterResult.IsSet());
    EXPECT_EQ(NConcurrency::WaitFor(laterResult).GetMessage(), "head failed");

    auto succeeded = queue->Enqueue(OKFuture);
    ASSERT_TRUE(succeeded.IsSet());
    EXPECT_FALSE(NConcurrency::WaitFor(succeeded).IsOK());
}

TEST(TOrderedDeliveryQueueTest, CompletesManyEntriesBehindHeldHeadIteratively)
{
    constexpr int EntryCount = 100'000;
    auto queue = New<TOrderedDeliveryQueue>();
    auto head = NewPromise<void>();
    std::vector<TFuture<void>> results;
    results.reserve(EntryCount + 1);
    results.push_back(queue->Enqueue(head.ToFuture()));

    int completedInOrder = 0;
    bool outOfOrder = false;
    for (int index = 0; index < EntryCount; ++index) {
        auto result = queue->Enqueue(OKFuture);
        result.Subscribe(BIND([&completedInOrder, &outOfOrder, index] (const TError& error) {
            if (!error.IsOK() || completedInOrder != index) {
                outOfOrder = true;
            }
            ++completedInOrder;
        }));
        results.push_back(std::move(result));
    }
    EXPECT_EQ(completedInOrder, 0);

    head.Set();
    EXPECT_EQ(completedInOrder, EntryCount);
    EXPECT_FALSE(outOfOrder);
    for (const auto& result : results) {
        EXPECT_TRUE(result.IsSet());
    }
}

} // namespace
} // namespace NYT::NFlow
