#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/io/frame_read_ahead.h>

namespace NYT::NTrigrep::NIO {
namespace {

using namespace NTrigrep::NIndex;

////////////////////////////////////////////////////////////////////////////////

using TAdvised = std::vector<std::pair<i64, i64>>;

class TFrameReadAheadTest
    : public ::testing::Test
{
protected:
    std::vector<TIndexedFrame> Frames_;
    TAdvised Advised_;

    void AddFrame(i64 size, bool selected)
    {
        i64 offset = Frames_.empty() ? 0 : Frames_.back().Offset + Frames_.back().Size;
        Frames_.push_back({.Offset = offset, .Size = size, .Selected = selected});
    }

    void AddFrames(int count, i64 size, bool selected)
    {
        for (int index = 0; index < count; ++index) {
            AddFrame(size, selected);
        }
    }

    TFrameReadAhead MakeReadAhead(i64 aheadSize)
    {
        return TFrameReadAhead(Frames_, aheadSize, [this] (i64 offset, i64 size) {
            Advised_.emplace_back(offset, size);
        });
    }

    std::pair<i64, i64> GetFrameSpan(int frame) const
    {
        return {Frames_[frame].Offset, Frames_[frame].Size};
    }
};

TEST_F(TFrameReadAheadTest, AdvisesSelectedFramesWithinWindow)
{
    struct TFrameSpec
    {
        i64 Size = 0;
        bool Selected = false;
    };

    struct TCase
    {
        std::string Name;
        std::vector<TFrameSpec> Frames;
        i64 AheadSize = 0;
        std::vector<int> Advised;
    };

    for (const auto& testCase : std::vector<TCase>{
        {
            .Name = "Only selected frames in order",
            .Frames = {{10, true}, {10, false}, {10, true}, {10, false}, {10, true}},
            .AheadSize = 1000,
            .Advised = {0, 2, 4},
        },
        {
            .Name = "Sparse selection reaches far past the window in file span",
            .Frames = {{10, true}, {1000, false}, {10, true}, {1000, false}, {10, true}, {1000, false}, {10, true}, {1000, false}},
            .AheadSize = 20,
            .Advised = {0, 2},
        },
        {
            .Name = "Small window advises the first selected frame after unselected ones",
            .Frames = {{10, false}, {10, false}, {1000, true}, {1000, true}},
            .AheadSize = 10,
            .Advised = {2},
        },
    }) {
        SCOPED_TRACE(testCase.Name);
        Frames_.clear();
        Advised_.clear();
        for (const auto& frame : testCase.Frames) {
            AddFrame(frame.Size, frame.Selected);
        }

        auto readAhead = MakeReadAhead(testCase.AheadSize);
        readAhead.AdviseFrom(/*firstFrame*/ 0);

        TAdvised expected;
        for (int frame : testCase.Advised) {
            expected.push_back(GetFrameSpan(frame));
        }
        EXPECT_EQ(expected, Advised_);
    }
}

TEST_F(TFrameReadAheadTest, AdvisesEachFrameOnce)
{
    AddFrames(/*count*/ 6, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 30);
    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 2);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2), GetFrameSpan(3), GetFrameSpan(4)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 2);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2), GetFrameSpan(3), GetFrameSpan(4)}), Advised_);
}

TEST_F(TFrameReadAheadTest, LaterFirstFrameExtendsWindow)
{
    AddFrames(/*count*/ 10, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 30);
    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 1);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2), GetFrameSpan(3)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 3);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2), GetFrameSpan(3), GetFrameSpan(4), GetFrameSpan(5)}), Advised_);
}

TEST_F(TFrameReadAheadTest, ReleasingUnselectedFrameFreesNoWindow)
{
    AddFrame(/*size*/ 10, /*selected*/ true);
    AddFrame(/*size*/ 10, /*selected*/ false);
    AddFrames(/*count*/ 3, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 20);
    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(2)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 2);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(2), GetFrameSpan(3)}), Advised_);
}

TEST_F(TFrameReadAheadTest, FramesBeforeFirstFrameAreNeverAdvisedLater)
{
    AddFrames(/*count*/ 10, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 30);
    readAhead.AdviseFrom(/*firstFrame*/ 0);
    readAhead.AdviseFrom(/*firstFrame*/ 6);

    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1), GetFrameSpan(2), GetFrameSpan(6), GetFrameSpan(7), GetFrameSpan(8)}), Advised_);
}

TEST_F(TFrameReadAheadTest, SmallerFirstFrameAdvisesNothingNew)
{
    AddFrames(/*count*/ 10, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 30);
    readAhead.AdviseFrom(/*firstFrame*/ 5);
    auto advised = Advised_;
    EXPECT_EQ((TAdvised{GetFrameSpan(5), GetFrameSpan(6), GetFrameSpan(7)}), advised);

    readAhead.AdviseFrom(/*firstFrame*/ 2);
    EXPECT_EQ(advised, Advised_);
}

TEST_F(TFrameReadAheadTest, FrameLargerThanWindowIsAdvisedOnce)
{
    AddFrame(/*size*/ 1000, /*selected*/ true);
    AddFrame(/*size*/ 1000, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 10);
    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 0);
    EXPECT_EQ((TAdvised{GetFrameSpan(0)}), Advised_);

    readAhead.AdviseFrom(/*firstFrame*/ 1);
    EXPECT_EQ((TAdvised{GetFrameSpan(0), GetFrameSpan(1)}), Advised_);
}

TEST_F(TFrameReadAheadTest, FirstFramePastEndAdvisesNothing)
{
    AddFrames(/*count*/ 3, /*size*/ 10, /*selected*/ true);

    auto readAhead = MakeReadAhead(/*aheadSize*/ 100);
    readAhead.AdviseFrom(/*firstFrame*/ 3);
    readAhead.AdviseFrom(/*firstFrame*/ 10);

    EXPECT_TRUE(Advised_.empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIO
