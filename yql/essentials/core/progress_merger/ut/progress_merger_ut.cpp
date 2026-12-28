#include <yql/essentials/core/progress_merger/progress_merger.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NProgressMerger {
namespace {

class TTestNodeProgress: public TNodeProgressBase {
public:
    using TNodeProgressBase::FinishedAt_;
    using TNodeProgressBase::Progress_;
    using TNodeProgressBase::StartedAt_;
    using TNodeProgressBase::TNodeProgressBase;
};

using EState = TOperationProgress::EState;

} // namespace

Y_UNIT_TEST_SUITE(TNodeProgressBaseTest) {
Y_UNIT_TEST(InitialStateDeterminesFinishTime) {
    for (const auto state : {EState::Started, EState::InProgress}) {
        TTestNodeProgress node(TOperationProgress("yt", 1, state));
        UNIT_ASSERT(node.IsUnfinished());
        UNIT_ASSERT(node.IsDirty());
        UNIT_ASSERT_VALUES_EQUAL(node.FinishedAt_, TInstant::Max());
    }

    for (const auto state : {EState::Finished, EState::Failed, EState::Aborted}) {
        TTestNodeProgress node(TOperationProgress("yt", 1, state));
        UNIT_ASSERT(!node.IsUnfinished());
        UNIT_ASSERT(node.IsDirty());
        UNIT_ASSERT(node.FinishedAt_ != TInstant::Max());
        UNIT_ASSERT_VALUES_EQUAL(node.FinishedAt_, node.StartedAt_);
    }
}

Y_UNIT_TEST(TerminalUpdateRecordsFinishTimeOnlyOnce) {
    for (const auto state : {EState::Finished, EState::Failed, EState::Aborted}) {
        TOperationProgress progress("yt", 1, EState::InProgress);
        const auto startedAt = TInstant::Seconds(10);
        TTestNodeProgress node(progress, startedAt, TInstant::Max(), {});
        node.SetDirty(false);

        progress.State = state;
        const auto before = TInstant::Now();
        UNIT_ASSERT(node.MergeWith(progress));
        UNIT_ASSERT(node.IsDirty());
        UNIT_ASSERT(!node.IsUnfinished());
        UNIT_ASSERT_VALUES_EQUAL(node.StartedAt_, startedAt);
        UNIT_ASSERT(node.FinishedAt_ >= before);
        UNIT_ASSERT(node.FinishedAt_ <= TInstant::Now());

        const auto finishedAt = node.FinishedAt_;
        UNIT_ASSERT(!node.MergeWith(progress));
        UNIT_ASSERT(!node.IsDirty());
        UNIT_ASSERT_VALUES_EQUAL(node.FinishedAt_, finishedAt);
    }
}

Y_UNIT_TEST(AbortFinishesUnfinishedNode) {
    for (const auto state : {EState::Started, EState::InProgress}) {
        TTestNodeProgress node(TOperationProgress("yt", 1, state));
        node.SetDirty(false);

        node.Abort();

        UNIT_ASSERT(node.Progress_.State == EState::Aborted);
        UNIT_ASSERT(!node.IsUnfinished());
        UNIT_ASSERT(node.IsDirty());
        UNIT_ASSERT(node.FinishedAt_ != TInstant::Max());
        UNIT_ASSERT(node.FinishedAt_ >= node.StartedAt_);
    }
}
} // Y_UNIT_TEST_SUITE(TNodeProgressBaseTest)

} // namespace NYql::NProgressMerger
