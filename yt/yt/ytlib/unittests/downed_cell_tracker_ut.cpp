#include <yt/yt/ytlib/hive/downed_cell_tracker.h>
#include <yt/yt/ytlib/hive/config.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NHiveClient {

namespace {

using namespace NObjectClient;

////////////////////////////////////////////////////////////////////////////////

TEST(TDownedCellTrackerTest, BanUnbanByTimeout)
{
    auto config = New<TDownedCellTrackerConfig>();
    config->ChaosCellExpirationTime = TDuration::Seconds(10);
    auto downedCellTracker = New<TDownedCellTracker>(config);
    auto cellId1 = MakeRandomId(EObjectType::ChaosCell, TCellTag(1));
    auto cellId2 = MakeRandomId(EObjectType::ChaosCell, TCellTag(2));
    auto cellId3 = MakeRandomId(EObjectType::ChaosCell, TCellTag(3));

    std::vector<TCellId> coordinatorCellIds = {cellId1, cellId2, cellId3};

    ASSERT_TRUE(downedCellTracker->IsEmpty());
    for (auto cellId : coordinatorCellIds) {
        ASSERT_FALSE(downedCellTracker->IsDowned(cellId));
    }

    ASSERT_TRUE(IsIn(coordinatorCellIds, downedCellTracker->ChooseOne(coordinatorCellIds)));

    auto now = TInstant::Now();
    downedCellTracker->Update({}, {cellId1}, now);
    ASSERT_TRUE(downedCellTracker->IsDowned(cellId1));
    ASSERT_FALSE(downedCellTracker->IsEmpty());

    ASSERT_TRUE(EqualToOneOf(
        downedCellTracker->ChooseOne(coordinatorCellIds, now),
        cellId2,
        cellId3));

    now += TDuration::Seconds(2);
    downedCellTracker->Update({}, {cellId2}, now);
    ASSERT_EQ(downedCellTracker->ChooseOne(coordinatorCellIds, now), cellId3);

    now += TDuration::Seconds(2);
    downedCellTracker->Update({}, {cellId3}, now);
    ASSERT_EQ(downedCellTracker->ChooseOne(coordinatorCellIds, now), cellId1);
    ASSERT_TRUE(downedCellTracker->IsDowned(cellId1));

    now += TDuration::Seconds(7);
    ASSERT_EQ(downedCellTracker->ChooseOne(coordinatorCellIds, now), cellId1);
    ASSERT_FALSE(downedCellTracker->IsDowned(cellId1));

    now += TDuration::Seconds(20);
    ASSERT_TRUE(IsIn(coordinatorCellIds, downedCellTracker->ChooseOne(coordinatorCellIds, now)));
    ASSERT_TRUE(downedCellTracker->IsEmpty());
}

TEST(TDownedCellTrackerTest, ReaddCellAtExpiration)
{
    auto config = New<TDownedCellTrackerConfig>();
    config->ChaosCellExpirationTime = TDuration::Seconds(10);
    auto tracker = New<TDownedCellTracker>(config);
    std::vector<TCellId> cells = {MakeRandomId(EObjectType::ChaosCell, TCellTag(1))};
    auto now = TInstant::Now();

    tracker->Update(/*toRemove*/ {}, /*toAdd*/ cells, now);
    now += config->ChaosCellExpirationTime;
    tracker->Update(/*toRemove*/ {}, /*toAdd*/ cells, now);

    EXPECT_FALSE(tracker->IsEmpty());
    EXPECT_EQ(tracker->RetainDowned(cells, now), cells);
    now += config->ChaosCellExpirationTime;
    EXPECT_TRUE(tracker->RetainDowned(cells, now).empty());
}

TEST(TDownedCellTrackerTest, IndependentExpirationQueues)
{
    auto config = New<TDownedCellTrackerConfig>();
    config->TabletCellExpirationTime = TDuration::Seconds(10);
    config->ChaosCellExpirationTime = TDuration::Seconds(2);
    auto tracker = New<TDownedCellTracker>(config);
    auto tabletId = MakeRandomId(EObjectType::TabletCell, TCellTag(1));
    auto chaosId = MakeRandomId(EObjectType::ChaosCell, TCellTag(2));
    auto now = TInstant::Now();

    tracker->Update(/*toRemove*/ {}, /*toAdd*/ {tabletId, chaosId}, now);
    now += TDuration::Seconds(2);
    EXPECT_EQ(tracker->ChooseOne({tabletId, chaosId}, now), chaosId);
    EXPECT_FALSE(tracker->IsDowned(chaosId));
    EXPECT_TRUE(tracker->IsDowned(tabletId));

    tracker->Update(/*toRemove*/ {tabletId}, /*toAdd*/ {}, now);
    EXPECT_TRUE(tracker->IsEmpty());

    tracker->Update(/*toRemove*/ {}, /*toAdd*/ {tabletId}, now);
    ASSERT_TRUE(tracker->IsDowned(tabletId));
    now += config->TabletCellExpirationTime;
    EXPECT_TRUE(tracker->RetainDowned({tabletId}, now).empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NHiveClient
