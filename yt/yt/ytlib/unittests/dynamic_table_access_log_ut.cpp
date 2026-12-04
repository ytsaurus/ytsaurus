#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/ytlib/dynamic_table_access_log/access_logger.h>
#include <yt/yt/ytlib/dynamic_table_access_log/config.h>
#include <yt/yt/ytlib/dynamic_table_access_log/private.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <barrier>

namespace NYT::NDynamicTableAccessLog {
namespace {

using namespace NConcurrency;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TAccessLogRecord MakeRecord(
    const std::string& user,
    TTableId tableId,
    const std::string& method,
    const NYPath::TYPath& tablePath = "//tmp/t")
{
    return {
        .User = user,
        .TableId = tableId,
        .TablePath = tablePath,
        .Method = method,
    };
}

////////////////////////////////////////////////////////////////////////////////

class TAccessLoggerTest
    : public ::testing::Test
{
protected:
    std::vector<TAccessLogRecord> WrittenRecords_;

    IAccessLoggerPtr CreateLogger()
    {
        return CreateAccessLogger(
            New<TAccessLoggerConfig>(),
            BIND([this] (const TAccessLogRecord& record) {
                WrittenRecords_.push_back(record);
            }));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TAccessLoggerTest, WritesFirstAccessOnly)
{
    auto logger = CreateLogger();
    auto tableId = TTableId::Create();

    for (int index = 0; index < 3; ++index) {
        logger->LogAccess(MakeRecord("alice", tableId, "LookupRows"));
    }

    ASSERT_EQ(1, std::ssize(WrittenRecords_));
    EXPECT_EQ("alice", WrittenRecords_[0].User);
    EXPECT_EQ(tableId, WrittenRecords_[0].TableId);
    EXPECT_EQ("//tmp/t", WrittenRecords_[0].TablePath);
    EXPECT_EQ("LookupRows", WrittenRecords_[0].Method);
}

TEST_F(TAccessLoggerTest, DistinguishesUserTablePathAndMethod)
{
    auto logger = CreateLogger();
    auto tableId = TTableId::Create();
    auto otherTableId = TTableId::Create();

    logger->LogAccess(MakeRecord("alice", tableId, "LookupRows"));
    logger->LogAccess(MakeRecord("bob", tableId, "LookupRows"));
    logger->LogAccess(MakeRecord("alice", otherTableId, "LookupRows"));
    logger->LogAccess(MakeRecord("alice", tableId, "SelectRows"));
    logger->LogAccess(MakeRecord("alice", tableId, "LookupRows", "//tmp/link"));
    logger->LogAccess(MakeRecord("alice", tableId, "LookupRows"));

    EXPECT_EQ(5, std::ssize(WrittenRecords_));
}

TEST_F(TAccessLoggerTest, ReconfigureAppliesNewConfig)
{
    auto logger = CreateLogger();
    EXPECT_FALSE(logger->IsEnabled());

    auto config = New<TAccessLoggerConfig>();
    config->Enable = true;
    config->DeduplicationPeriod = TDuration::MilliSeconds(100);
    logger->Reconfigure(config);
    EXPECT_TRUE(logger->IsEnabled());

    auto record = MakeRecord("alice", TTableId::Create(), "LookupRows");
    logger->LogAccess(record);
    Sleep(TDuration::MilliSeconds(200));
    logger->LogAccess(record);
    EXPECT_EQ(2, std::ssize(WrittenRecords_));

    logger->Reconfigure(New<TAccessLoggerConfig>());
    EXPECT_FALSE(logger->IsEnabled());
}

TEST(TAccessLoggerConcurrencyTest, EqualAccessesAreWrittenOnce)
{
    constexpr int IterationCount = 10'000;

    std::atomic<int> writtenRecordCount = 0;
    auto logger = CreateAccessLogger(
        New<TAccessLoggerConfig>(),
        BIND([&] (const TAccessLogRecord& /*record*/) {
            ++writtenRecordCount;
        }));

    auto tableId = TTableId::Create();
    std::barrier barrier(/*expected*/ 2, [&] () noexcept {
        tableId = TTableId::Create();
    });

    auto actionQueue = New<TActionQueue>("AccessLogger");
    auto logged = BIND([&] {
        for (int index = 0; index < IterationCount; ++index) {
            barrier.arrive_and_wait();
            logger->LogAccess(MakeRecord("alice", tableId, "LookupRows"));
        }
    }).AsyncVia(actionQueue->GetInvoker()).Run();

    for (int index = 0; index < IterationCount; ++index) {
        barrier.arrive_and_wait();
        logger->LogAccess(MakeRecord("alice", tableId, "LookupRows"));
    }

    WaitFor(logged)
        .ThrowOnError();

    EXPECT_EQ(IterationCount, writtenRecordCount.load());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NDynamicTableAccessLog
