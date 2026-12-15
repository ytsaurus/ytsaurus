#include <yt/cpp/mapreduce/tests/yt_unittest_lib/yt_unittest_lib.h>

#include <yt/cpp/mapreduce/interface/client.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <atomic>

using namespace NYT;
using namespace NYT::NTesting;

////////////////////////////////////////////////////////////////////////////////

TEST(TLockTest, NonwaitableLock)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/node_for_lock", NT_TABLE);
    auto tx1 = client->StartTransaction();
    auto lock = tx1->Lock(workingDir + "/node_for_lock", ELockMode::LM_EXCLUSIVE);

    auto getLockState = [&] {
        return client->Get("#" + GetGuidAsString(lock->GetId()) + "/@state").AsString();
    };

    EXPECT_TRUE(lock->GetAcquiredFuture().HasValue());
    EXPECT_EQ(getLockState(), "acquired");

    auto tx2 = client->StartTransaction();
    EXPECT_THROW(
        tx2->Lock(workingDir + "/node_for_lock", ELockMode::LM_EXCLUSIVE),
        TErrorResponse
    );
}

TEST(TLockTest, WaitableOption)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/node_for_lock", NT_TABLE);
    auto tx1 = client->StartTransaction();
    auto tx2 = client->StartTransaction();
    tx1->Lock(workingDir + "/node_for_lock", ELockMode::LM_EXCLUSIVE);

    auto lockId = tx2->Lock(workingDir + "/node_for_lock", LM_EXCLUSIVE, TLockOptions().Waitable(true))->GetId();

    auto getLockState = [&] {
        return client->Get("#" + GetGuidAsString(lockId) + "/@state").AsString();
    };

    EXPECT_EQ(getLockState(), "pending");
    tx1->Abort();
    EXPECT_EQ(getLockState(), "acquired");
}

TEST(TLockTest, Wait)
{
    TZeroWaitLockPollIntervalGuard g;

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/node_for_lock", NT_TABLE);
    auto tx1 = client->StartTransaction();
    auto tx2 = client->StartTransaction();
    tx1->Lock(workingDir + "/node_for_lock", ELockMode::LM_EXCLUSIVE);

    auto lock = tx2->Lock(workingDir + "/node_for_lock", LM_EXCLUSIVE, TLockOptions().Waitable(true));
    auto lockAcquired = lock->GetAcquiredFuture();
    EXPECT_TRUE(!lockAcquired.Wait(TDuration::MilliSeconds(500)));
    tx1->Abort();
    lockAcquired.GetValue(TDuration::MilliSeconds(500));
}

TEST(TLockTest, BrokenWait)
{
    TZeroWaitLockPollIntervalGuard g;

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/node_for_lock", NT_TABLE);
    auto tx1 = client->StartTransaction();
    auto tx2 = client->StartTransaction();
    tx1->Lock(workingDir + "/node_for_lock", ELockMode::LM_EXCLUSIVE);

    auto lock = tx2->Lock(workingDir + "/node_for_lock", LM_EXCLUSIVE, TLockOptions().Waitable(true));
    auto lockAcquired = lock->GetAcquiredFuture();
    EXPECT_TRUE(!lockAcquired.Wait(TDuration::MilliSeconds(500)));
    tx2->Abort();
    // Don't want test to be flaky so use increased wait interval.
    EXPECT_TRUE(lockAcquired.Wait(TDuration::Seconds(5)));
    EXPECT_THROW(lockAcquired.GetValue(), TErrorResponse);
}

TEST(TLockTest, ChildKey)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    client->Create(workingDir + "/map-node", NT_MAP);
    client->Set(workingDir + "/map-node/child1", 1);
    client->Set(workingDir + "/map-node/child2", 2);

    auto tx1 = client->StartTransaction();

    // wrong lock type
    EXPECT_THROW(
        tx1->Lock(workingDir + "/map-node", ELockMode::LM_EXCLUSIVE, TLockOptions().ChildKey("child1")),
        TErrorResponse);

    // should be ok
    tx1->Lock(workingDir + "/map-node", ELockMode::LM_SHARED, TLockOptions().ChildKey("child1"));

    tx1->Set(workingDir + "/map-node/child1", 11);

    // should be ok
    tx1->Lock(workingDir + "/map-node", ELockMode::LM_SHARED, TLockOptions().ChildKey("non-existent-key"));

    EXPECT_THROW(
        tx1->Lock(workingDir + "/map-node", ELockMode::LM_EXCLUSIVE, TLockOptions().ChildKey("non-existent-key-2")),
        TErrorResponse);

    tx1->Set(workingDir + "/map-node/non-existent-key", 13);

    auto tx2 = client->StartTransaction();

    // locked
    EXPECT_THROW(tx2->Set(workingDir + "/map-node/child1", 12), TErrorResponse);

    // lock is already taken
    EXPECT_THROW(
        tx2->Lock(workingDir + "/map-node", ELockMode::LM_SHARED, TLockOptions().ChildKey("child1")),
        TErrorResponse);

    // lock is already taken
    EXPECT_THROW(
        tx2->Lock(workingDir + "/map-node", ELockMode::LM_SHARED, TLockOptions().ChildKey("non-existent-key")),
        TErrorResponse);

    // locked
    EXPECT_THROW(tx2->Set(workingDir + "/map-node/non-existent-key", 15), TErrorResponse);

    // should be ok
    tx2->Lock(workingDir + "/map-node", ELockMode::LM_SHARED, TLockOptions().ChildKey("child2"));
    tx2->Set(workingDir + "/map-node/child2", 22);
}

TEST(TLockTest, AttributeKey)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    client->Create(workingDir + "/table", NT_TABLE);
    client->Set(workingDir + "/table/@attribute1", 1);
    client->Set(workingDir + "/table/@attribute2", 2);

    auto tx1 = client->StartTransaction();

    // wrong lock type
    EXPECT_THROW(
        tx1->Lock(workingDir + "/table",
            ELockMode::LM_EXCLUSIVE,
            TLockOptions().AttributeKey("attribute1")),
        TErrorResponse);

    // should be ok
    tx1->Lock(workingDir + "/table",
        ELockMode::LM_SHARED,
        TLockOptions().ChildKey("attribute1"));

    tx1->Set(workingDir + "/table/@attribute1", 11);

    auto tx2 = client->StartTransaction();

    // lock is already taken
    EXPECT_THROW(
        tx2->Lock(workingDir + "/table",
            ELockMode::LM_SHARED,
            TLockOptions().ChildKey("attribute1")),
        TErrorResponse);

    EXPECT_THROW(
        tx2->Set(workingDir + "/table/@attribute1", 12),
        TErrorResponse);
}

TEST(TLockTest, GetLockedNodeId)
{
    class TCountingRetryConfigProvider
        : public IRetryConfigProvider
    {
    public:
        std::atomic<int> RequestCount = 0;

        TRetryConfig CreateRetryConfig() override
        {
            ++RequestCount;
            return {};
        }
    };

    auto counter = MakeIntrusive<TCountingRetryConfigProvider>();
    TTestFixture fixture(TCreateClientOptions().RetryConfigProvider(counter));
    auto client = fixture.GetClient();
    auto path = fixture.GetWorkingDir() + "/node_for_lock";
    auto batchPath = fixture.GetWorkingDir() + "/node_for_batch_lock";
    auto nodeId = client->Create(path, NT_TABLE);
    auto batchNodeId = client->Create(batchPath, NT_TABLE);

    auto expectNodeId = [&] (const ILockPtr& lock, const TNodeId& expectedId, int expectedGetCount) {
        EXPECT_NE(lock->GetId(), expectedId);
        int before = counter->RequestCount.load();
        EXPECT_EQ(lock->GetLockedNodeId(), expectedId);
        EXPECT_EQ(counter->RequestCount.load() - before, expectedGetCount);
    };

    for (TStringBuf version : {"v3", "v4"}) {
        SCOPED_TRACE(version.data());
        auto tx = client->StartTransaction(TStartTransactionOptions().AutoPingable(false));
        TConfigSaverGuard guard;
        TConfig::Get()->ApiVersion = version;
        auto lock = tx->Lock(path, LM_EXCLUSIVE, TLockOptions().Waitable(true));
        auto batch = tx->CreateBatchRequest();
        auto batchLock = batch->Lock(batchPath, LM_EXCLUSIVE);
        batch->ExecuteBatch();

        int expectedGetCount = version == "v3" && !UseRpcClient() ? 1 : 0;
        expectNodeId(lock, nodeId, expectedGetCount);
        expectNodeId(batchLock.GetValue(), batchNodeId, expectedGetCount);
    }
}

TEST(TLockTest, Unlock)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    TYPath path = workingDir + "/node";

    client->Set("//sys/@config/cypress_manager/enable_unlock_command", true);

    client->Set(path, 1);
    auto tx = client->StartTransaction();
    auto lock = tx->Lock(path, ELockMode::LM_EXCLUSIVE);

    auto otherTx = client->StartTransaction();
    EXPECT_THROW(otherTx->Set(path, 2), TErrorResponse);

    tx->Unlock(path);

    EXPECT_NO_THROW(otherTx->Set(path, 2));
    EXPECT_EQ(otherTx->Get(path).AsInt64(), 2);

    // No exception when unlocking node without locks.
    EXPECT_NO_THROW(tx->Unlock(path));
}

////////////////////////////////////////////////////////////////////////////////
