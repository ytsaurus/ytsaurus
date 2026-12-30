#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/stream_inflight_limits.h>

#include <thread>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TStreamLimitUsageStateTestAccessor
{
public:
    static std::optional<ui64> BeginRead(TStreamLimitUsageState* state, TStreamUsageObservation* observation)
    {
        return state->BeginUsageObservation(observation);
    }

    static bool FinishRead(TStreamLimitUsageState* state, TStreamUsageObservation* observation, ui64 version)
    {
        return state->FinishUsageObservation(observation, version);
    }

    static i64 BeginWrite(TStreamLimitUsageState* state)
    {
        state->BeginUpdate();
        return state->MaxInflatedInflightBytes_.load(std::memory_order::relaxed);
    }

    static void PublishPeak(TStreamLimitUsageState* state, i64 resident, i64 oldMaximum)
    {
        state->PublishInflightPeak(resident, oldMaximum);
    }

    static void FinishWrite(TStreamLimitUsageState* state, const TStreamUsage& usage)
    {
        state->FinishUpdate(usage);
    }
};

namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TStreamLimitUsageState, ConcurrentWriterReaderSeesConsistentSnapshots)
{
    auto state = New<TStreamLimitUsageState>(/*inflation*/ 0);

    std::atomic<bool> stop{false};
    constexpr int kIterations = 100'000;

    // Distinct multipliers per cumulative field so any torn snapshot violates the
    // ratio invariants checked below.
    std::thread writer([&] {
        for (int i = 1; i <= kIterations; ++i) {
            state->Update(TStreamUsage{
                .CumulativeByteIn = i,
                .CumulativeByteOut = 2 * i,
                .CumulativeCountIn = 3 * i,
                .CumulativeCountOut = 4 * i,
                .PendingInflatedBytes = i % 10,
                .ReservedBytes = kIterations - i,
            });
        }
        stop.store(true, std::memory_order_relaxed);
    });

    int observedReads = 0;
    while (!stop.load(std::memory_order_relaxed)) {
        auto u = state->Read();
        EXPECT_EQ(u.CumulativeByteOut, 2 * u.CumulativeByteIn);
        EXPECT_EQ(u.CumulativeCountIn, 3 * u.CumulativeByteIn);
        EXPECT_EQ(u.CumulativeCountOut, 4 * u.CumulativeByteIn);
        if (u.CumulativeByteIn) {
            EXPECT_EQ(kIterations, u.CumulativeByteIn + u.ReservedBytes);
        }
        ++observedReads;
    }
    writer.join();

    EXPECT_GT(observedReads, 0);
}

TEST(TStreamLimitUsageState, MaxInflatedInflightHighWatermark)
{
    auto state = New<TStreamLimitUsageState>(/*inflation*/ 10);

    EXPECT_EQ(state->ReadAndResetMaxInflatedInflightBytes(), 0);

    // Inflight: 100 bytes + 2 messages * 10 inflation = 120.
    state->Update(TStreamUsage{
        .CumulativeByteIn = 100,
        .CumulativeByteOut = 0,
        .CumulativeCountIn = 2,
        .CumulativeCountOut = 0,
    });
    // Drained down to 50 bytes + 1 message = 60; the peak of 120 must survive.
    state->Update(TStreamUsage{
        .CumulativeByteIn = 100,
        .CumulativeByteOut = 50,
        .CumulativeCountIn = 2,
        .CumulativeCountOut = 1,
    });

    EXPECT_EQ(state->ReadAndResetMaxInflatedInflightBytes(), 120);
    // Reset: no updates since, so the watermark is back to zero.
    EXPECT_EQ(state->ReadAndResetMaxInflatedInflightBytes(), 0);

    // Next window sees only the current (lower) inflight.
    state->Update(TStreamUsage{
        .CumulativeByteIn = 100,
        .CumulativeByteOut = 50,
        .CumulativeCountIn = 2,
        .CumulativeCountOut = 1,
    });
    EXPECT_EQ(state->ReadAndResetMaxInflatedInflightBytes(), 60);
}

TEST(TStreamLimitUsageState, ObservationRetriesFillDrainAfterCounterReadWithoutLosingPeak)
{
    auto state = New<TStreamLimitUsageState>(/*inflationPerMessage*/ 10);
    TStreamUsageObservation observation;
    auto version = TStreamLimitUsageStateTestAccessor::BeginRead(state.Get(), &observation);
    ASSERT_TRUE(version);
    state->Update({.CumulativeByteIn = 100, .CumulativeCountIn = 2});
    state->Update({.CumulativeByteIn = 100, .CumulativeByteOut = 100, .CumulativeCountIn = 2, .CumulativeCountOut = 2});
    EXPECT_FALSE(TStreamLimitUsageStateTestAccessor::FinishRead(state.Get(), &observation, *version));
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 120);
    version = TStreamLimitUsageStateTestAccessor::BeginRead(state.Get(), &observation);
    ASSERT_TRUE(version);
    EXPECT_TRUE(TStreamLimitUsageStateTestAccessor::FinishRead(state.Get(), &observation, *version));
    EXPECT_EQ(observation.Usage.CumulativeByteOut, 100);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 120);
    EXPECT_EQ(state->ReadAndResetUsageObservation().MaxInflatedInflightBytes, 0);
}

TEST(TStreamLimitUsageState, PublicationCheckDetectsCompletedAndUnfinishedUpdatesWithoutConsumingPeaks)
{
    auto state = New<TStreamLimitUsageState>();
    auto observation = state->ReadAndResetUsageObservation();
    EXPECT_TRUE(state->IsUsageObservationCurrent(observation.UpdateVersion));
    state->Update({.CumulativeByteIn = 100});
    EXPECT_FALSE(state->IsUsageObservationCurrent(observation.UpdateVersion));
    observation = state->ReadAndResetUsageObservation();
    EXPECT_EQ(observation.Usage.CumulativeByteIn, 100);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 100);
    EXPECT_TRUE(state->IsUsageObservationCurrent(observation.UpdateVersion));

    auto maximum = TStreamLimitUsageStateTestAccessor::BeginWrite(state.Get());
    EXPECT_FALSE(state->IsUsageObservationCurrent(observation.UpdateVersion));
    TStreamLimitUsageStateTestAccessor::PublishPeak(state.Get(), 200, maximum);
    TStreamLimitUsageStateTestAccessor::FinishWrite(state.Get(), {.CumulativeByteIn = 200});
    observation = state->ReadAndResetUsageObservation();
    EXPECT_EQ(observation.Usage.CumulativeByteIn, 200);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 200);
}

TEST(TStreamLimitUsageState, ObservationRejectsWriterBetweenPeakAndCounterPublication)
{
    auto state = New<TStreamLimitUsageState>(/*inflationPerMessage*/ 10);
    auto maximum = TStreamLimitUsageStateTestAccessor::BeginWrite(state.Get());
    TStreamLimitUsageStateTestAccessor::PublishPeak(state.Get(), 120, maximum);
    TStreamUsageObservation observation;
    EXPECT_FALSE(TStreamLimitUsageStateTestAccessor::BeginRead(state.Get(), &observation));
    TStreamLimitUsageStateTestAccessor::FinishWrite(state.Get(), {.CumulativeByteIn = 100, .CumulativeCountIn = 2});
    observation = state->ReadAndResetUsageObservation();
    EXPECT_EQ(observation.Usage.GetInflatedInflightBytes(10), 120);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 120);
}

TEST(TStreamLimitUsageState, UnchangedMaximumRepublishesAfterRacingReset)
{
    auto state = New<TStreamLimitUsageState>();
    state->Update({.CumulativeByteIn = 100});
    auto maximum = TStreamLimitUsageStateTestAccessor::BeginWrite(state.Get());
    EXPECT_EQ(maximum, 100);
    EXPECT_EQ(state->ReadAndResetMaxInflatedInflightBytes(), 100);
    TStreamLimitUsageStateTestAccessor::PublishPeak(state.Get(), 50, maximum);
    TStreamLimitUsageStateTestAccessor::FinishWrite(state.Get(), {.CumulativeByteIn = 100, .CumulativeByteOut = 50});
    auto observation = state->ReadAndResetUsageObservation();
    EXPECT_EQ(observation.Usage.GetInflatedInflightBytes(0), 50);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 50);
}

TEST(TStreamLimitUsageState, RetryRetainsTheOnlyConsumedPeak)
{
    auto state = New<TStreamLimitUsageState>();
    state->Update({.CumulativeByteIn = 100});
    TStreamUsageObservation observation;
    auto version = TStreamLimitUsageStateTestAccessor::BeginRead(state.Get(), &observation);
    ASSERT_TRUE(version);
    auto maximum = TStreamLimitUsageStateTestAccessor::BeginWrite(state.Get());
    EXPECT_FALSE(TStreamLimitUsageStateTestAccessor::FinishRead(state.Get(), &observation, *version));
    TStreamLimitUsageStateTestAccessor::PublishPeak(state.Get(), 0, maximum);
    TStreamLimitUsageStateTestAccessor::FinishWrite(state.Get(), {.CumulativeByteIn = 100, .CumulativeByteOut = 100});
    version = TStreamLimitUsageStateTestAccessor::BeginRead(state.Get(), &observation);
    ASSERT_TRUE(version);
    EXPECT_TRUE(TStreamLimitUsageStateTestAccessor::FinishRead(state.Get(), &observation, *version));
    EXPECT_EQ(observation.Usage.CumulativeByteOut, 100);
    EXPECT_EQ(observation.MaxInflatedInflightBytes, 100);
    EXPECT_EQ(state->ReadAndResetUsageObservation().MaxInflatedInflightBytes, 0);
}

TEST(TStreamLimitUsageState, ConcurrentCombinedObservationsKeepCounterOrdering)
{
    auto state = New<TStreamLimitUsageState>(/*inflationPerMessage*/ 10);
    std::atomic<bool> stop = false;
    std::thread writer([state, stop = &stop] {
        for (int index = 1; index <= 100'000; ++index) {
            state->Update({.CumulativeByteIn = index * 100, .CumulativeByteOut = (index - 1) * 100, .CumulativeCountIn = index, .CumulativeCountOut = index - 1});
            state->Update({.CumulativeByteIn = index * 100, .CumulativeByteOut = index * 100, .CumulativeCountIn = index, .CumulativeCountOut = index});
        }
        stop->store(true, std::memory_order::release);
    });
    i64 previousCountIn = 0;
    while (true) {
        bool finished = stop.load(std::memory_order::acquire);
        auto observation = state->ReadAndResetUsageObservation();
        EXPECT_EQ(observation.Usage.CumulativeByteIn, observation.Usage.CumulativeCountIn * 100);
        EXPECT_EQ(observation.Usage.CumulativeByteOut, observation.Usage.CumulativeCountOut * 100);
        EXPECT_GE(observation.Usage.CumulativeCountIn, observation.Usage.CumulativeCountOut);
        EXPECT_LE(observation.MaxInflatedInflightBytes, 110);
        if (observation.Usage.CumulativeCountIn > previousCountIn) {
            EXPECT_EQ(observation.MaxInflatedInflightBytes, 110);
        }
        previousCountIn = observation.Usage.CumulativeCountIn;
        if (finished) {
            break;
        }
    }
    writer.join();
    EXPECT_EQ(previousCountIn, 100'000);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
