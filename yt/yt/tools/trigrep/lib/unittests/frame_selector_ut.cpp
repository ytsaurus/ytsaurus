#include <yt/yt/tools/trigrep/lib/unittests/lib/counting_invoker.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/deferring_invoker.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/holding_invoker.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/indexed_log.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/zstd_log.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/public.h>
#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/index/format.h>
#include <yt/yt/tools/trigrep/lib/index/frame_selector.h>
#include <yt/yt/tools/trigrep/lib/index/helpers.h>
#include <yt/yt/tools/trigrep/lib/index/trigram_query.h>
#include <yt/yt/tools/trigrep/lib/index/trindex_reader.h>

#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/string/format.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <library/cpp/yt/misc/variant.h>

#include <library/cpp/yt/assert/assert.h>

#include <util/folder/tempdir.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>

#include <util/system/file.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <utility>
#include <variant>

namespace NYT::NTrigrep::NIndex {
namespace {

using namespace NTrigrep::NTesting;
using namespace NConcurrency;
using namespace NTrigrep::NMatcher;

////////////////////////////////////////////////////////////////////////////////

constexpr i64 TextSize = 4_MB;
constexpr i64 FrameSize = 140_KB;
constexpr int FrameCount = 30;
constexpr i64 LongLineSize = 300_KB;

constexpr int MaxTrigramCount = 8192;
constexpr i64 MaxIndexChunkMemoryUsage = 32_MB;
constexpr i64 IndexSeekCost = 512_KB;

struct TPlant
{
    int Frame = 0;
    i64 OffsetInFrame = 0;
    std::string Message;
};

std::vector<TPlant> GetPlants()
{
    return {
        {3, 100_KB, "abc marker"},
        {4, 30_KB, "kafka consumer"},
        {6, 60_KB, "suffix only"},
        {9, 110_KB, "PLANTED upper"},
        {12, 50_KB, "\xE2\x84\xAA" "afka kelvin"},
        {17, 30_KB, "planted word with suffix"},
        {20, 120_KB, "a.b fixed"},
        {23, 70_KB, "Planted capital"},
        {26, 20_KB, "Kafka producer"},
    };
}

struct TPatternCase
{
    std::string Pattern;
    bool Fixed = false;
};

std::vector<TPatternCase> GetPatternCases()
{
    return {
        {.Pattern = "planted"},
        {.Pattern = "line"},
        {.Pattern = "zebrafish"},
        {.Pattern = "abc|planted"},
        {.Pattern = "(?i)planted"},
        {.Pattern = "planted.*suffix"},
        {.Pattern = "[Kk]afka"},
        {.Pattern = "a.b", .Fixed = true},
    };
}

std::string MakePlantedText()
{
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 1);
    auto plants = GetPlants();
    std::ranges::sort(plants, std::greater{}, &TPlant::Frame);
    for (const auto& plant : plants) {
        auto lineStart = text.find('\n', plant.Frame * FrameSize + plant.OffsetInFrame) + 1;
        text.insert(lineStart, Format("2026-06-19 10:30:00,000000\tD\tCat\t%v\n", plant.Message));
    }
    return text;
}

std::string MakeLongLinePlantedText()
{
    auto text = MakePlantedText();
    auto lineStart = text.find('\n', 13 * FrameSize + FrameSize / 2) + 1;
    text.insert(lineStart, MakeLongLineText(LongLineSize, 2));
    return text;
}

TTrigramQuery BuildQuery(const std::string& pattern, bool fixed = false)
{
    return BuildTrigramQuery(TLineMatcher({.IncludePatterns = {pattern}, .Literal = fixed}), MaxTrigramCount);
}

std::vector<std::string> Describe(const std::vector<TIndexedFrame>& frames)
{
    std::vector<std::string> descriptions;
    for (const auto& frame : frames) {
        descriptions.push_back(Format(
            "%v+%v lines %v selected %v [%v, %v)",
            frame.Offset,
            frame.Size,
            frame.LineCount,
            frame.Selected,
            frame.FirstLine,
            frame.EndLine));
    }
    return descriptions;
}

std::vector<int> GetSelectedIndexes(const std::vector<TIndexedFrame>& frames)
{
    std::vector<int> indexes;
    for (int index = 0; index < std::ssize(frames); ++index) {
        if (frames[index].Selected) {
            indexes.push_back(index);
        }
    }
    return indexes;
}

void SelectWhole(TNonNullPtr<TIndexedFrame> frame)
{
    frame->Selected = true;
    frame->FirstLine = 0;
    frame->EndLine = frame->LineCount;
}

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf EveryLinePattern = "2026-06-19 10:.*\tD\tCat\tline ";
constexpr TStringBuf FirstDisjointWord = "qwzxkvjq";
constexpr TStringBuf SecondDisjointWord = "jkvqxzwp";
constexpr i64 DisjointWordPeriod = 64_KB;

std::string MakeDisjointWordsText()
{
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 3);
    for (i64 offset = TextSize - DisjointWordPeriod; offset >= 0; offset -= DisjointWordPeriod) {
        for (const auto& [wordOffset, word] : {std::pair(offset + DisjointWordPeriod / 2, SecondDisjointWord), std::pair(offset, FirstDisjointWord)}) {
            auto lineStart = text.find('\n', wordOffset) + 1;
            text.insert(lineStart, Format("2026-06-19 10:30:00,000000\tD\tCat\t%v\n", word));
        }
    }
    return text;
}

std::string MakeLateWordText()
{
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 4);
    for (int frame : {28, 25, 22}) {
        auto lineStart = text.find('\n', frame * FrameSize) + 1;
        text.insert(lineStart, Format("2026-06-19 10:30:00,000000\tD\tCat\t%v\n", FirstDisjointWord));
    }
    return text;
}

constexpr int JoinedWordsFrameCount = 12;

std::string MakeJoinedThenDisjointWordsText()
{
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 5);
    for (i64 offset = TextSize - DisjointWordPeriod; offset >= 0; offset -= DisjointWordPeriod) {
        std::vector<std::pair<i64, std::string>> plants;
        if (offset < JoinedWordsFrameCount * FrameSize) {
            plants.emplace_back(offset, Format("%v %v", FirstDisjointWord, SecondDisjointWord));
        } else {
            plants.emplace_back(offset + DisjointWordPeriod / 2, SecondDisjointWord);
            plants.emplace_back(offset, FirstDisjointWord);
        }
        for (const auto& [wordOffset, message] : plants) {
            auto lineStart = text.find('\n', wordOffset) + 1;
            text.insert(lineStart, Format("2026-06-19 10:30:00,000000\tD\tCat\t%v\n", message));
        }
    }
    return text;
}

TTrigramQuery BuildDisjointWordsQuery()
{
    return BuildQuery(Format("%v.*%v.*\tD\tCat\tline ", FirstDisjointWord, SecondDisjointWord));
}

TTrigramQuery BuildBothWordsQuery()
{
    return BuildQuery(Format("%v.*%v", FirstDisjointWord, SecondDisjointWord));
}

bool HasTrigram(TStringBuf word, TTrigram trigram)
{
    for (int index = 0; index + 3 <= std::ssize(word); ++index) {
        if (PackTrigram(word.data() + index) == trigram) {
            return true;
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

using TAdvisedRange = std::pair<i64, i64>;

class TAdviceLog
{
public:
    void Record(i64 offset, i64 size)
    {
        auto guard = Guard(Lock_);
        Ranges_.emplace_back(offset, size);
    }

    std::vector<TAdvisedRange> GetAdvisedRanges()
    {
        auto guard = Guard(Lock_);
        return Ranges_;
    }

private:
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    std::vector<TAdvisedRange> Ranges_;
};

TTrindexReader OpenAdvisedLogIndex(
    const std::string& logPath,
    std::shared_ptr<TAdviceLog> adviceLog)
{
    return OpenLogIndex(logPath, [adviceLog = std::move(adviceLog)] (i64 offset, i64 size) {
        adviceLog->Record(offset, size);
    });
}

TAdvisedRange GetTablesAdvice(const TTrindexChunk& chunk)
{
    YT_VERIFY(!chunk.SegmentOffsets.empty());
    i64 offset = chunk.Offset + sizeof(TChunkIndexHeader);
    return {offset, chunk.SegmentOffsets[0] - offset};
}

TAdvisedRange GetSegmentAdvice(const TTrindexChunk& chunk, int segmentIndex)
{
    return {chunk.SegmentOffsets[segmentIndex], chunk.Segments[segmentIndex].ByteSize};
}

std::vector<int> ComputeEvaluationOrder(
    const TTrindexChunk& chunk,
    const TTrigramQuery& query)
{
    auto bound = BindQuery(query, chunk.Trigrams, chunk.Header.IndexedTrigramCount);
    if (std::holds_alternative<TNoneQuery>(bound.Node) || std::holds_alternative<TAllQuery>(bound.Node)) {
        return {};
    }
    if (const auto* leaf = std::get_if<TPositionLeaf>(&bound.Node)) {
        return {leaf->Position};
    }
    const auto* andQuery = std::get_if<TAndQuery<TPositionLeaf>>(&bound.Node);
    YT_VERIFY(andQuery);
    std::vector<int> order;
    for (const auto& child : andQuery->Children) {
        order.push_back(std::get<TPositionLeaf>(child.Node).Position);
    }
    std::ranges::sort(order);
    return order;
}

std::vector<TAdvisedRange> ComputeUsedSegmentRanges(
    const TTrindexChunk& chunk,
    const TTrigramQuery& query)
{
    std::set<int> segments;
    for (auto position : ComputeEvaluationOrder(chunk, query)) {
        segments.insert(TTrindexReader::FindSegment(chunk, position));
    }
    std::vector<TAdvisedRange> ranges;
    for (auto segment : segments) {
        ranges.push_back(GetSegmentAdvice(chunk, segment));
    }
    return ranges;
}

int CountAllChildren(const TTrindexChunk& /*chunk*/, const std::vector<int>& order)
{
    return std::ssize(order);
}

int CountChildrenUntilDisjointWords(const TTrindexChunk& chunk, const std::vector<int>& order)
{
    bool firstSeen = false;
    bool secondSeen = false;
    for (int index = 0; index < std::ssize(order); ++index) {
        auto trigram = chunk.Trigrams[order[index]];
        firstSeen = firstSeen || HasTrigram(FirstDisjointWord, trigram);
        secondSeen = secondSeen || HasTrigram(SecondDisjointWord, trigram);
        if (firstSeen && secondSeen) {
            return index + 1;
        }
    }
    return std::ssize(order);
}

using TEvaluatedChildCounter = std::function<int(const TTrindexChunk& chunk, const std::vector<int>& order)>;

struct TChunkAdviceModel
{
    std::vector<TAdvisedRange> Ranges;
    i64 UsedSize = 0;
    i64 ReadSize = 0;
};

TChunkAdviceModel ModelChunkAdvice(
    const TTrindexChunk& chunk,
    const std::vector<int>& order,
    EIndexIOPolicy policy,
    int evaluatedChildCount)
{
    TChunkAdviceModel model;
    std::set<int> advised;
    std::set<int> read;
    auto collectSegments = [&] (int begin, int end) {
        std::set<int> segments;
        for (int index = begin; index < std::min<int>(end, std::ssize(order)); ++index) {
            segments.insert(TTrindexReader::FindSegment(chunk, order[index]));
        }
        return segments;
    };
    auto advise = [&] (int begin, int end) {
        for (auto segment : collectSegments(begin, end)) {
            if (!read.contains(segment) && advised.insert(segment).second) {
                model.Ranges.push_back(GetSegmentAdvice(chunk, segment));
            }
        }
    };

    for (auto segment : collectSegments(0, std::ssize(order))) {
        model.UsedSize += chunk.Segments[segment].ByteSize;
    }
    if (policy == EIndexIOPolicy::Ssd) {
        advise(0, std::ssize(order));
    } else {
        advise(0, IndexAdviceWindowSize);
    }
    for (int index = 0; index < evaluatedChildCount; ++index) {
        if (policy == EIndexIOPolicy::Hdd && index > 0 && index % IndexAdviceWindowSize == 0) {
            advise(index, index + IndexAdviceWindowSize);
        }
        auto segment = TTrindexReader::FindSegment(chunk, order[index]);
        if (read.insert(segment).second) {
            model.ReadSize += chunk.Segments[segment].ByteSize;
        }
    }
    return model;
}

int CountSegmentRuns(const TTrindexChunk& chunk, const std::vector<int>& order)
{
    std::set<int> segments;
    for (auto position : order) {
        segments.insert(TTrindexReader::FindSegment(chunk, position));
    }
    int count = 0;
    for (auto segment : segments) {
        count += !segments.contains(segment - 1);
    }
    return count;
}

i64 ComputeSavedInputSize(const std::vector<TIndexedFrame>& frames, i64 seekCost)
{
    i64 savedSize = 0;
    i64 holeSize = 0;
    for (int index = 0; index <= std::ssize(frames); ++index) {
        if (index < std::ssize(frames) && !frames[index].Selected) {
            holeSize += frames[index].Size;
            continue;
        }
        savedSize += std::max<i64>(holeSize - seekCost, 0);
        holeSize = 0;
    }
    return savedSize;
}

struct TSelectionAdviceModel
{
    std::vector<TAdvisedRange> Ranges;
    bool AdviserRan = false;
    std::vector<int> UnreadChunks;
    std::vector<TIndexedFrame> Frames;
};

TSelectionAdviceModel ModelSelectionAdvice(
    const TTrindexReader& reader,
    const TTrigramQuery& query,
    EIndexIOPolicy policy,
    const TEvaluatedChildCounter& evaluatedChildCounter,
    i64 start = 0,
    i64 end = std::numeric_limits<i64>::max(),
    i64 seekCost = 0,
    const std::vector<TIndexedFrame>& oracleFrames = {})
{
    std::vector<TTrindexChunk> chunks;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        const auto& header = reader.GetChunkHeader(chunkIndex);
        if (header.InputStartOffset < end && header.InputStartOffset + header.InputSize > start) {
            chunks.push_back(reader.ReadChunk(chunkIndex));
        }
    }

    TSelectionAdviceModel selection;
    auto& ranges = selection.Ranges;
    for (const auto& chunk : chunks) {
        ranges.push_back(GetTablesAdvice(chunk));
    }
    bool payoffTracked = policy == EIndexIOPolicy::Hdd && seekCost > 0;
    auto oracleFrameIt = oracleFrames.begin();
    auto takeFrames = [&] (const TTrindexChunk& chunk) {
        std::vector<TIndexedFrame> frames;
        if (payoffTracked) {
            for (const auto& header : chunk.Frames) {
                if (header.InputStartOffset >= start && header.InputStartOffset < end) {
                    YT_VERIFY(oracleFrameIt != oracleFrames.end());
                    frames.push_back(*oracleFrameIt++);
                }
            }
        }
        return frames;
    };
    auto evaluateChunk = [&] (const TTrindexChunk& chunk, const std::vector<int>& order) {
        auto model = ModelChunkAdvice(chunk, order, policy, evaluatedChildCounter(chunk, order));
        ranges.insert(ranges.end(), model.Ranges.begin(), model.Ranges.end());
        return model;
    };

    int sampleCount = policy == EIndexIOPolicy::Hdd
        ? std::min<int>(PostingSampleChunkCount, std::ssize(chunks))
        : std::ssize(chunks);
    i64 usedSize = 0;
    i64 readSize = 0;
    i64 savedSize = 0;
    i64 cost = 0;
    for (int index = 0; index < sampleCount; ++index) {
        const auto& chunk = chunks[index];
        auto order = ComputeEvaluationOrder(chunk, query);
        auto frames = takeFrames(chunk);
        auto model = evaluateChunk(chunk, order);
        usedSize += model.UsedSize;
        readSize += model.ReadSize;
        savedSize += ComputeSavedInputSize(frames, seekCost);
        cost += CountSegmentRuns(chunk, order) * seekCost;
        selection.Frames.insert(selection.Frames.end(), frames.begin(), frames.end());
    }

    bool postingsPayOff = !payoffTracked || savedSize >= cost;
    selection.AdviserRan = sampleCount < std::ssize(chunks) &&
        postingsPayOff &&
        (usedSize - readSize) * 100 <= MaxSegmentAdviceWastePercent * usedSize;
    if (selection.AdviserRan) {
        for (int index = sampleCount; index < std::ssize(chunks); ++index) {
            auto usedRanges = ComputeUsedSegmentRanges(chunks[index], query);
            ranges.insert(ranges.end(), usedRanges.begin(), usedRanges.end());
        }
    }
    for (int index = sampleCount; index < std::ssize(chunks); ++index) {
        const auto& chunk = chunks[index];
        auto order = ComputeEvaluationOrder(chunk, query);
        auto frames = takeFrames(chunk);
        if (postingsPayOff || order.empty()) {
            evaluateChunk(chunk, order);
        } else {
            selection.UnreadChunks.push_back(index);
            for (auto& frame : frames) {
                SelectWhole(GetPtr(frame));
            }
        }
        selection.Frames.insert(selection.Frames.end(), frames.begin(), frames.end());
    }
    return selection;
}

std::vector<i64> CollectChunkOffsets(const TTrindexReader& reader)
{
    std::vector<i64> offsets;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        offsets.push_back(reader.ReadChunk(chunkIndex).Offset);
    }
    return offsets;
}

int FindAdvisedChunk(const std::vector<i64>& chunkOffsets, const TAdvisedRange& advice)
{
    return static_cast<int>(std::ranges::upper_bound(chunkOffsets, advice.first) - chunkOffsets.begin()) - 1;
}

int ComputeMaxEvaluationOrderSize(const TTrindexReader& reader, const TTrigramQuery& query)
{
    int maxSize = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        maxSize = std::max<int>(maxSize, std::ssize(ComputeEvaluationOrder(reader.ReadChunk(chunkIndex), query)));
    }
    return maxSize;
}

////////////////////////////////////////////////////////////////////////////////

void CollectTrigrams(const TTrigramQuery& query, TNonNullPtr<THashSet<TTrigram>> trigrams)
{
    Visit(
        query.Node,
        [&] (const TTrigramLeaf& leaf) {
            trigrams->insert(leaf.Trigram);
        },
        [&] (const TAndQuery<TTrigramLeaf>& andQuery) {
            for (const auto& child : andQuery.Children) {
                CollectTrigrams(child, trigrams);
            }
        },
        [&] (const TOrQuery<TTrigramLeaf>& orQuery) {
            for (const auto& child : orQuery.Children) {
                CollectTrigrams(child, trigrams);
            }
        },
        [] (const auto&) { });
}

struct TOracleSet
{
    bool All = false;
    std::set<TPosting> Postings;
};

struct TChunkPostings
{
    THashMap<TTrigram, int> Positions;
    int IndexedTrigramCount = 0;
    THashMap<TTrigram, std::set<TPosting>> Lists;
};

TOracleSet EvaluateOracle(const TTrigramQuery& query, const TChunkPostings& chunk)
{
    return Visit(
        query.Node,
        [] (const TAllQuery&) -> TOracleSet {
            return {.All = true};
        },
        [] (const TNoneQuery&) -> TOracleSet {
            return {};
        },
        [&] (const TTrigramLeaf& leaf) -> TOracleSet {
            auto it = chunk.Positions.find(leaf.Trigram);
            if (it == chunk.Positions.end()) {
                return {};
            }
            if (it->second >= chunk.IndexedTrigramCount) {
                return {.All = true};
            }
            return {.Postings = GetOrCrash(chunk.Lists, leaf.Trigram)};
        },
        [&] (const TAndQuery<TTrigramLeaf>& andQuery) {
            TOracleSet result{.All = true};
            for (const auto& child : andQuery.Children) {
                auto set = EvaluateOracle(child, chunk);
                if (set.All) {
                    continue;
                }
                if (!result.All) {
                    std::erase_if(set.Postings, [&] (TPosting posting) {
                        return !result.Postings.contains(posting);
                    });
                }
                result = std::move(set);
            }
            return result;
        },
        [&] (const TOrQuery<TTrigramLeaf>& orQuery) {
            TOracleSet result;
            for (const auto& child : orQuery.Children) {
                auto set = EvaluateOracle(child, chunk);
                result.All = result.All || set.All;
                result.Postings.insert(set.Postings.begin(), set.Postings.end());
            }
            return result;
        });
}

struct TBlockLines
{
    int Frame = -1;
    i64 FirstLine = std::numeric_limits<i64>::max();
    i64 EndLine = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TTestLog
{
    std::string Path;
    std::string Text;
    std::vector<i64> Cuts;
};

std::vector<TIndexedFrame> SelectByOracle(
    const TTestLog& log,
    const TTrigramQuery& query,
    i64 start = 0,
    i64 end = std::numeric_limits<i64>::max())
{
    auto reader = OpenLogIndex(log.Path);
    auto frameTexts = SplitFrames(log.Text, log.Cuts);
    THashSet<TTrigram> queryTrigrams;
    CollectTrigrams(query, GetPtr(queryTrigrams));
    std::vector<TIndexedFrame> expected;
    int firstFrame = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        TChunkPostings postings{.IndexedTrigramCount = chunk.Header.IndexedTrigramCount};
        for (int position = 0; position < std::ssize(chunk.Trigrams); ++position) {
            if (queryTrigrams.contains(chunk.Trigrams[position])) {
                postings.Positions[chunk.Trigrams[position]] = position;
            }
        }

        std::vector<TBlockLines> blockLines(chunk.Blocks.size());
        int block = 0;
        i64 blockLinesLeft = chunk.Blocks.empty() ? 0 : chunk.Blocks[0].LineCount;
        for (int frame = 0; frame < chunk.Header.FrameCount; ++frame) {
            YT_VERIFY(firstFrame + frame < std::ssize(frameTexts));
            i64 lineIndex = 0;
            for (auto line : SplitLines(frameTexts[firstFrame + frame])) {
                while (blockLinesLeft == 0) {
                    ++block;
                    YT_VERIFY(block < std::ssize(chunk.Blocks));
                    blockLinesLeft = chunk.Blocks[block].LineCount;
                }
                --blockLinesLeft;
                auto& lines = blockLines[block];
                lines.Frame = frame;
                lines.FirstLine = std::min(lines.FirstLine, lineIndex);
                lines.EndLine = lineIndex + 1;
                auto posting = MakePosting(block, GetLineFingerprint(line));
                for (int position = 0; position + 3 <= std::ssize(line); ++position) {
                    auto trigram = PackTrigram(line.data() + position);
                    if (queryTrigrams.contains(trigram)) {
                        postings.Lists[trigram].insert(posting);
                    }
                }
                ++lineIndex;
            }
        }

        auto selection = EvaluateOracle(query, postings);
        std::vector<TIndexedFrame> frames;
        for (const auto& header : chunk.Frames) {
            frames.push_back({
                .Offset = header.InputStartOffset,
                .Size = header.InputSize,
                .LineCount = header.LineCount,
            });
        }
        for (auto posting : selection.Postings) {
            const auto& lines = blockLines[BlockIndexFromPosting(posting)];
            auto& frame = frames[lines.Frame];
            frame.FirstLine = frame.Selected ? std::min(frame.FirstLine, lines.FirstLine) : lines.FirstLine;
            frame.EndLine = std::max(frame.EndLine, lines.EndLine);
            frame.Selected = true;
        }
        for (auto& frame : frames) {
            if (selection.All || frame.LineCount == 1) {
                SelectWhole(GetPtr(frame));
            }
            if (frame.Offset >= start && frame.Offset < end) {
                expected.push_back(frame);
            }
        }
        firstFrame += chunk.Header.FrameCount;
    }
    YT_VERIFY(firstFrame == std::ssize(frameTexts));
    return expected;
}

std::vector<std::string> FindUncoveredMatches(
    const TTestLog& log,
    const TLineMatcher& matcher,
    const std::vector<TIndexedFrame>& frames,
    TNonNullPtr<int> matchCount)
{
    YT_VERIFY(std::ssize(frames) == std::ssize(log.Cuts) + 1);
    auto findFrame = [&] (i64 offset) {
        return static_cast<int>(std::ranges::upper_bound(log.Cuts, offset) - log.Cuts.begin());
    };
    std::vector<std::string> uncovered;
    int currentFrame = -1;
    i64 lineIndex = 0;
    for (auto line : SplitLines(log.Text)) {
        i64 lineStart = line.data() - log.Text.data();
        auto firstFrame = findFrame(lineStart);
        if (firstFrame == currentFrame) {
            ++lineIndex;
        } else {
            i64 frameStart = firstFrame == 0 ? 0 : log.Cuts[firstFrame - 1];
            lineIndex = std::count(log.Text.begin() + frameStart, log.Text.begin() + lineStart, '\n');
            currentFrame = firstFrame;
        }
        if (!matcher.Matches(line)) {
            continue;
        }
        ++*matchCount;
        auto lastFrame = findFrame(lineStart + std::max<i64>(std::ssize(line), 1) - 1);
        if (firstFrame == lastFrame && frames[firstFrame].LineCount != 1) {
            const auto& frame = frames[firstFrame];
            if (!frame.Selected || lineIndex < frame.FirstLine || lineIndex >= frame.EndLine) {
                uncovered.push_back(Format("frame %v line %v", firstFrame, lineIndex));
            }
            continue;
        }
        bool hasSingleLineFrame = false;
        bool singleLineFramesSelected = true;
        for (int index = firstFrame; index <= lastFrame; ++index) {
            if (frames[index].LineCount == 1) {
                hasSingleLineFrame = true;
                singleLineFramesSelected = singleLineFramesSelected && frames[index].Selected;
            }
        }
        if (!hasSingleLineFrame || !singleLineFramesSelected) {
            uncovered.push_back(Format("frames %v-%v", firstFrame, lastFrame));
        }
    }
    return uncovered;
}

////////////////////////////////////////////////////////////////////////////////

class TFrameSelectorTest
    : public ::testing::TestWithParam<TIndexParams>
{
protected:
    const TTempDir TempDir_;
    const IThreadPoolPtr ThreadPool_ = CreateThreadPool(2, "FrameSelector");

    void TearDown() override
    {
        ThreadPool_->Shutdown();
    }

    TTestLog WriteLog(
        std::string text,
        std::optional<i64> chunkSize = {},
        std::optional<i64> segmentSize = {}) const
    {
        TTestLog log{
            .Path = TempDir_.Path().Child("node.debug.log.zst").GetPath(),
            .Text = std::move(text),
        };
        log.Cuts = MakeYtWriterCuts(log.Text, FrameSize);
        auto options = MakeSmallIndexOptions(GetParam().Format, GetParam().IndexSizeFactor);
        options.ChunkSize = chunkSize.value_or(options.ChunkSize);
        options.IndexSegmentSize = segmentSize.value_or(options.IndexSegmentSize);
        WriteIndexedLog(log.Path, log.Text, log.Cuts, options);
        return log;
    }

    std::vector<TIndexedFrame> Select(
        const TTestLog& log,
        const TTrigramQuery& query,
        EIndexIOPolicy policy = EIndexIOPolicy::Hdd,
        i64 seekCost = 0) const
    {
        return SelectWithReader(OpenLogIndex(log.Path), log, query, ThreadPool_->GetInvoker(), policy, seekCost);
    }

    static std::vector<TIndexedFrame> SelectWithReader(
        TTrindexReader reader,
        const TTestLog& log,
        const TTrigramQuery& query,
        const IInvokerPtr& invoker,
        EIndexIOPolicy policy,
        i64 seekCost = 0)
    {
        return SelectFrames(
            std::move(reader),
            query,
            /*start*/ 0,
            GetFileSize(log.Path),
            invoker,
            MaxIndexChunkMemoryUsage,
            policy,
            seekCost)
            .BlockingGet()
            .ValueOrThrow();
    }
};

class TIndexAdviceTest
    : public TFrameSelectorTest
{ };

TEST_P(TFrameSelectorTest, SelectsFrameOfPlantedWord)
{
    auto log = WriteLog(MakePlantedText());
    ASSERT_EQ(std::ssize(log.Cuts) + 1, FrameCount);
    auto offset = log.Text.find("planted");
    ASSERT_NE(offset, std::string::npos);
    ASSERT_EQ(log.Text.find("planted", offset + 1), std::string::npos);
    auto frameIndex = std::ranges::upper_bound(log.Cuts, static_cast<i64>(offset)) - log.Cuts.begin();
    ASSERT_EQ(frameIndex, 17);
    auto lineIndex = std::count(log.Text.begin() + log.Cuts[frameIndex - 1], log.Text.begin() + offset, '\n');

    auto query = BuildQuery("planted");
    auto frames = Select(log, query);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    ASSERT_EQ(std::ssize(frames), FrameCount);
    EXPECT_EQ(GetSelectedIndexes(frames), std::vector<int>{17});
    const auto& frame = frames[17];
    EXPECT_LE(frame.FirstLine, lineIndex);
    EXPECT_LT(lineIndex, frame.EndLine);
    EXPECT_LT(frame.EndLine - frame.FirstLine, frame.LineCount);
}

TEST_P(TFrameSelectorTest, SelectsEveryFrameOfCommonWord)
{
    auto log = WriteLog(MakePlantedText());
    auto query = BuildQuery("line");
    auto frames = Select(log, query);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    EXPECT_EQ(std::ssize(frames), FrameCount);
    for (const auto& frame : frames) {
        EXPECT_TRUE(frame.Selected);
        EXPECT_EQ(frame.FirstLine, 0);
        EXPECT_EQ(frame.EndLine, frame.LineCount);
    }
}

TEST_P(TFrameSelectorTest, MatchesOracleOnPatterns)
{
    struct TOracleCase
    {
        std::string Pattern;
        bool Fixed = false;
        std::vector<int> Frames;
    };
    std::vector<TOracleCase> cases = {
        {.Pattern = "zebrafish", .Frames = {}},
        {.Pattern = "abc|planted", .Frames = {3, 17}},
        {.Pattern = "(?i)planted", .Frames = {9, 17, 23}},
        {.Pattern = "planted.*suffix", .Frames = {17}},
        {.Pattern = "[Kk]afka", .Frames = {4, 26}},
        {.Pattern = "a.b", .Fixed = true, .Frames = {20}},
    };

    auto log = WriteLog(MakePlantedText());
    ASSERT_EQ(std::ssize(log.Cuts) + 1, FrameCount);
    for (const auto& testCase : cases) {
        auto query = BuildQuery(testCase.Pattern, testCase.Fixed);
        auto frames = Select(log, query);
        EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query))) << testCase.Pattern;
        EXPECT_EQ(GetSelectedIndexes(frames), testCase.Frames) << testCase.Pattern;
    }
}

TEST_P(TFrameSelectorTest, SelectsLongLineFramesWhole)
{
    auto log = WriteLog(MakeLongLinePlantedText());

    auto absentQuery = BuildQuery("zebrafish");
    auto absentFrames = Select(log, absentQuery);
    EXPECT_EQ(Describe(absentFrames), Describe(SelectByOracle(log, absentQuery)));
    std::vector<int> singleLineFrames;
    for (int index = 0; index < std::ssize(absentFrames); ++index) {
        if (absentFrames[index].LineCount == 1) {
            singleLineFrames.push_back(index);
        }
    }
    EXPECT_GE(std::ssize(singleLineFrames), 2);
    EXPECT_EQ(GetSelectedIndexes(absentFrames), singleLineFrames);

    auto plantedQuery = BuildQuery("planted");
    auto plantedFrames = Select(log, plantedQuery);
    EXPECT_EQ(Describe(plantedFrames), Describe(SelectByOracle(log, plantedQuery)));
    EXPECT_EQ(std::ssize(GetSelectedIndexes(plantedFrames)), std::ssize(singleLineFrames) + 1);
    for (auto index : singleLineFrames) {
        const auto& frame = plantedFrames[index];
        EXPECT_TRUE(frame.Selected) << index;
        EXPECT_EQ(frame.FirstLine, 0) << index;
        EXPECT_EQ(frame.EndLine, 1) << index;
    }
}

TEST_P(TFrameSelectorTest, SelectsFramesOfRange)
{
    auto log = WriteLog(MakePlantedText());
    auto zstdFrames = WalkZstdFrames(log.Path);
    ASSERT_EQ(std::ssize(zstdFrames), FrameCount);
    auto start = zstdFrames[5].Offset;
    auto end = zstdFrames[20].Offset;
    auto reader = OpenLogIndex(log.Path);
    auto query = BuildQuery("(?i:planted)|[Kk]afka|abc");

    auto fullInvoker = New<TCountingInvoker>(ThreadPool_->GetInvoker());
    auto full = SelectFrames(
        reader,
        query,
        /*start*/ 0,
        GetFileSize(log.Path),
        fullInvoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Ssd,
        /*seekCost*/ 0)
        .BlockingGet()
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(full), FrameCount);
    EXPECT_EQ(GetSelectedIndexes(full), (std::vector<int>{3, 4, 9, 17, 23, 26}));
    EXPECT_EQ(fullInvoker->GetInvokeCount(), reader.GetChunkCount());

    auto rangeInvoker = New<TCountingInvoker>(ThreadPool_->GetInvoker());
    auto frames = SelectFrames(
        reader,
        query,
        start,
        end,
        rangeInvoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Ssd,
        /*seekCost*/ 0)
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_EQ(Describe(frames), Describe(std::vector<TIndexedFrame>(full.begin() + 5, full.begin() + 20)));
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query, start, end)));

    int overlappingChunkCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        const auto& header = reader.GetChunkHeader(chunkIndex);
        overlappingChunkCount += header.InputStartOffset < end && start < header.InputStartOffset + header.InputSize;
    }
    EXPECT_LT(overlappingChunkCount, reader.GetChunkCount());
    EXPECT_EQ(rangeInvoker->GetInvokeCount(), overlappingChunkCount);
}

TEST_P(TFrameSelectorTest, LimitsChunkTasksInFlight)
{
    auto log = WriteLog(MakePlantedText());
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(reader.GetChunkCount(), MaxChunksInFlight);
    auto query = BuildQuery("(?i:planted)|[Kk]afka|abc");

    auto invoker = New<TDeferringInvoker>();
    auto selection = SelectFrames(
        reader,
        query,
        /*start*/ 0,
        GetFileSize(log.Path),
        invoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Ssd,
        /*seekCost*/ 0);
    int peakPendingCount = 0;
    while (invoker->GetPendingCount() > 0) {
        peakPendingCount = std::max(peakPendingCount, invoker->GetPendingCount());
        invoker->RunNext();
    }

    EXPECT_EQ(peakPendingCount, MaxChunksInFlight);
    ASSERT_TRUE(selection.IsSet());
    auto frames = selection
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
}

TEST_P(TFrameSelectorTest, ThrowsOnInconsistentChunk)
{
    auto log = WriteLog(MakePlantedText());
    BreakFirstFrameLineCount(log.Path, 1);

    auto reader = OpenLogIndex(log.Path);
    auto query = BuildQuery("planted");
    for (const auto& invoker : {GetSyncInvoker(), ThreadPool_->GetInvoker()}) {
        auto selection = SelectFrames(
            reader,
            query,
            /*start*/ 0,
            GetFileSize(log.Path),
            invoker,
            MaxIndexChunkMemoryUsage,
            EIndexIOPolicy::Hdd,
            /*seekCost*/ 0);
        EXPECT_THROW_WITH_SUBSTRING(
            selection.BlockingGet()
                .ThrowOnError(),
            "Log index chunk 1 is inconsistent");
    }
}

TEST_P(TFrameSelectorTest, FailsWithoutWaitingForQueuedTasksOnError)
{
    auto log = WriteLog(MakePlantedText());
    BreakFirstFrameLineCount(log.Path, 1);
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(reader.GetChunkCount(), MaxChunksInFlight + 1);
    auto query = BuildQuery("planted");

    auto queue = New<TActionQueue>("FrameSelector");
    auto holdingInvoker = New<THoldingInvoker>(queue->GetInvoker());
    auto held = holdingInvoker->Hold(/*passCount*/ MaxChunksInFlight, /*count*/ 1);
    auto selection = SelectFrames(
        reader,
        query,
        /*start*/ 0,
        GetFileSize(log.Path),
        holdingInvoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Hdd,
        /*seekCost*/ 0);
    auto error = selection.BlockingGet();
    EXPECT_TRUE(held.IsSet());
    holdingInvoker->Release();
    queue->Shutdown();

    EXPECT_THROW_WITH_SUBSTRING(error.ThrowOnError(), "Log index chunk 1 is inconsistent");
}

TEST_P(TFrameSelectorTest, FailsWhenChunkNeedsMoreThanMemoryLimit)
{
    auto log = WriteLog(MakePlantedText());
    auto reader = OpenLogIndex(log.Path);
    i64 maxChunkMemoryUsage = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        maxChunkMemoryUsage = std::max(
            maxChunkMemoryUsage,
            TTrindexReader::ComputeChunkMemoryUsage(reader.GetChunkHeader(chunkIndex)));
    }
    auto select = [&] (const TTrigramQuery& query, i64 maxMemoryUsage) {
        return SelectFrames(
            reader,
            query,
            /*start*/ 0,
            GetFileSize(log.Path),
            GetSyncInvoker(),
            maxMemoryUsage,
            EIndexIOPolicy::Hdd,
            /*seekCost*/ 0)
            .BlockingGet();
    };
    auto query = BuildQuery("line");

    EXPECT_THROW_WITH_SUBSTRING(
        select(query, maxChunkMemoryUsage - 1)
            .ThrowOnError(),
        Format("needs more than %v bytes", maxChunkMemoryUsage - 1));
    if (GetParam().IndexSizeFactor > 1) {
        EXPECT_THROW_WITH_SUBSTRING(
            select(query, maxChunkMemoryUsage)
                .ThrowOnError(),
            Format("needs more than %v bytes", maxChunkMemoryUsage));
    }
    EXPECT_EQ(
        Describe(
            select(query, MaxIndexChunkMemoryUsage)
                .ValueOrThrow()),
        Describe(SelectByOracle(log, query)));
}

TEST_P(TFrameSelectorTest, SelectionCoversEveryMatchingLine)
{
    for (const auto& text : {MakePlantedText(), MakeLongLinePlantedText()}) {
        auto log = WriteLog(text);
        for (const auto& testCase : GetPatternCases()) {
            TLineMatcher matcher({.IncludePatterns = {testCase.Pattern}, .Literal = testCase.Fixed});
            auto query = BuildTrigramQuery(matcher, MaxTrigramCount);
            for (auto seekCost : std::vector<i64>{0, 1, GetFileSize(log.Path)}) {
                SCOPED_TRACE(Format("Pattern: %v, SeekCost: %v", testCase.Pattern, seekCost));
                auto frames = Select(log, query, EIndexIOPolicy::Hdd, seekCost);
                int matchCount = 0;
                EXPECT_EQ(FindUncoveredMatches(log, matcher, frames, GetPtr(matchCount)), std::vector<std::string>{});
                if (testCase.Pattern == "zebrafish") {
                    EXPECT_EQ(matchCount, 0);
                } else {
                    EXPECT_GT(matchCount, 0);
                }
            }
        }
    }
}

TEST_P(TFrameSelectorTest, LeavesQueryTrigramsUnindexedOnlyAtSmallFactor)
{
    auto log = WriteLog(MakePlantedText());
    THashSet<TTrigram> queryTrigrams;
    for (const auto& testCase : GetPatternCases()) {
        CollectTrigrams(BuildQuery(testCase.Pattern, testCase.Fixed), GetPtr(queryTrigrams));
    }

    auto reader = OpenLogIndex(log.Path);
    int unindexedCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (int position = chunk.Header.IndexedTrigramCount; position < std::ssize(chunk.Trigrams); ++position) {
            unindexedCount += queryTrigrams.contains(chunk.Trigrams[position]);
        }
    }
    if (GetParam().IndexSizeFactor > 1) {
        EXPECT_EQ(unindexedCount, 0);
    } else {
        EXPECT_GT(unindexedCount, 0);
    }
}

TEST_P(TFrameSelectorTest, SelectsSameFramesUnderEveryIOPolicy)
{
    auto log = WriteLog(MakeLongLinePlantedText());
    for (const auto& testCase : GetPatternCases()) {
        auto query = BuildQuery(testCase.Pattern, testCase.Fixed);
        auto expected = Describe(SelectByOracle(log, query));
        for (auto policy : {EIndexIOPolicy::Hdd, EIndexIOPolicy::Ssd}) {
            SCOPED_TRACE(Format("Pattern: %v, Policy: %v", testCase.Pattern, policy));
            EXPECT_EQ(Describe(Select(log, query, policy)), expected);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    ,
    TFrameSelectorTest,
    ::testing::Values(
        TIndexParams{EIndexFormat::V2, 100.0},
        TIndexParams{EIndexFormat::V2, 0.001},
        TIndexParams{EIndexFormat::V3, 100.0},
        TIndexParams{EIndexFormat::V3, 0.001}));

////////////////////////////////////////////////////////////////////////////////

TEST_P(TIndexAdviceTest, AdvisesEverySegmentOfQueryOnSsd)
{
    auto log = WriteLog(MakePlantedText());
    auto query = BuildQuery(std::string(EveryLinePattern));
    auto reader = OpenLogIndex(log.Path);
    auto zstdFrames = WalkZstdFrames(log.Path);
    std::vector<std::pair<i64, i64>> ranges = {
        {0, GetFileSize(log.Path)},
        {zstdFrames[5].Offset, zstdFrames[20].Offset},
    };
    for (const auto& [start, end] : ranges) {
        SCOPED_TRACE(Format("Range: [%v, %v)", start, end));
        auto adviceLog = std::make_shared<TAdviceLog>();
        auto frames = SelectFrames(
            OpenAdvisedLogIndex(log.Path, adviceLog),
            query,
            start,
            end,
            GetSyncInvoker(),
            MaxIndexChunkMemoryUsage,
            EIndexIOPolicy::Ssd,
            IndexSeekCost)
            .BlockingGet()
            .ValueOrThrow();
        EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query, start, end)));
        auto expected = ModelSelectionAdvice(reader, query, EIndexIOPolicy::Ssd, CountAllChildren, start, end);
        EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    }
}

TEST_P(TIndexAdviceTest, AdvisesAndChildrenByWindowsOnHdd)
{
    auto log = WriteLog(MakePlantedText());
    auto query = BuildQuery(std::string(EveryLinePattern));
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(ComputeMaxEvaluationOrderSize(reader, query), 2 * IndexAdviceWindowSize);
    ASSERT_GT(reader.GetChunkCount(), PostingSampleChunkCount);

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(OpenAdvisedLogIndex(log.Path, adviceLog), log, query, GetSyncInvoker(), EIndexIOPolicy::Hdd);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    auto expected = ModelSelectionAdvice(reader, query, EIndexIOPolicy::Hdd, CountAllChildren);
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_TRUE(expected.AdviserRan);
}

TEST_P(TIndexAdviceTest, AdvisesUsedSegmentsOfRemainingChunksRightAfterSamplesOnHdd)
{
    auto log = WriteLog(MakePlantedText(), /*chunkSize*/ 1);
    auto query = BuildQuery(std::string(EveryLinePattern));
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(reader.GetChunkCount(), PostingSampleChunkCount);
    auto chunkOffsets = CollectChunkOffsets(reader);
    std::vector<TAdvisedRange> adviserRanges;
    for (int chunkIndex = PostingSampleChunkCount; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunkRanges = ComputeUsedSegmentRanges(reader.ReadChunk(chunkIndex), query);
        adviserRanges.insert(adviserRanges.end(), chunkRanges.begin(), chunkRanges.end());
    }

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(OpenAdvisedLogIndex(log.Path, adviceLog), log, query, GetSyncInvoker(), EIndexIOPolicy::Hdd);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    auto expected = ModelSelectionAdvice(reader, query, EIndexIOPolicy::Hdd, CountAllChildren);
    auto actual = adviceLog->GetAdvisedRanges();
    EXPECT_EQ(actual, expected.Ranges);
    EXPECT_TRUE(expected.AdviserRan);

    ASSERT_GT(std::ssize(actual), reader.GetChunkCount());
    auto isRemainingChunkAdvice = [&] (const TAdvisedRange& advice) {
        return FindAdvisedChunk(chunkOffsets, advice) >= PostingSampleChunkCount;
    };
    auto firstRemainingAdviceIt = std::find_if(
        actual.begin() + reader.GetChunkCount(),
        actual.end(),
        isRemainingChunkAdvice);
    ASSERT_GE(actual.end() - firstRemainingAdviceIt, std::ssize(adviserRanges));
    EXPECT_EQ(
        std::vector<TAdvisedRange>(firstRemainingAdviceIt, firstRemainingAdviceIt + std::ssize(adviserRanges)),
        adviserRanges);
}

TEST_P(TIndexAdviceTest, SkipsAdviserWhenSamplesLeaveSegmentsUnread)
{
    auto log = WriteLog(MakeDisjointWordsText(), /*chunkSize*/ {}, /*segmentSize*/ 64);
    auto query = BuildDisjointWordsQuery();
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(reader.GetChunkCount(), PostingSampleChunkCount);

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(OpenAdvisedLogIndex(log.Path, adviceLog), log, query, GetSyncInvoker(), EIndexIOPolicy::Hdd);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    auto expected = ModelSelectionAdvice(reader, query, EIndexIOPolicy::Hdd, CountChildrenUntilDisjointWords);
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_FALSE(expected.AdviserRan);
}

TEST_P(TIndexAdviceTest, AdviserAdvisesOnlyUsedSegments)
{
    auto log = WriteLog(MakeLateWordText());
    auto query = BuildQuery(std::string(FirstDisjointWord));
    auto reader = OpenLogIndex(log.Path);
    std::vector<TAdvisedRange> usedRanges;
    int usingChunkCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunkRanges = ComputeUsedSegmentRanges(reader.ReadChunk(chunkIndex), query);
        if (chunkIndex < PostingSampleChunkCount) {
            ASSERT_TRUE(chunkRanges.empty());
        }
        usingChunkCount += !chunkRanges.empty();
        usedRanges.insert(usedRanges.end(), chunkRanges.begin(), chunkRanges.end());
    }
    ASSERT_GT(usingChunkCount, 0);
    ASSERT_LT(usingChunkCount, reader.GetChunkCount() - PostingSampleChunkCount);

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(OpenAdvisedLogIndex(log.Path, adviceLog), log, query, GetSyncInvoker(), EIndexIOPolicy::Hdd);
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
    EXPECT_EQ(std::ssize(GetSelectedIndexes(frames)), 3);
    auto expected = ModelSelectionAdvice(reader, query, EIndexIOPolicy::Hdd, CountAllChildren);
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_TRUE(expected.AdviserRan);

    auto actual = adviceLog->GetAdvisedRanges();
    ASSERT_GE(std::ssize(actual), reader.GetChunkCount() + std::ssize(usedRanges));
    std::vector<TAdvisedRange> segmentRanges(actual.begin() + reader.GetChunkCount(), actual.end());
    EXPECT_EQ(
        std::set<TAdvisedRange>(segmentRanges.begin(), segmentRanges.end()),
        std::set<TAdvisedRange>(usedRanges.begin(), usedRanges.end()));
    EXPECT_EQ(
        std::vector<TAdvisedRange>(segmentRanges.begin(), segmentRanges.begin() + std::ssize(usedRanges)),
        usedRanges);
}

TEST_P(TIndexAdviceTest, AdvisesRemainingChunksOnceFromInvokerTask)
{
    auto log = WriteLog(MakePlantedText());
    auto query = BuildQuery(std::string(EveryLinePattern));
    auto reader = OpenLogIndex(log.Path);
    ASSERT_GT(reader.GetChunkCount(), PostingSampleChunkCount);
    auto chunkOffsets = CollectChunkOffsets(reader);
    std::vector<TAdvisedRange> adviserRanges;
    for (int chunkIndex = PostingSampleChunkCount; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunkRanges = ComputeUsedSegmentRanges(reader.ReadChunk(chunkIndex), query);
        adviserRanges.insert(adviserRanges.end(), chunkRanges.begin(), chunkRanges.end());
    }
    std::set<int> sampleChunks;
    for (int chunkIndex = 0; chunkIndex < PostingSampleChunkCount; ++chunkIndex) {
        sampleChunks.insert(chunkIndex);
    }

    auto invoker = New<TDeferringInvoker>();
    auto adviceLog = std::make_shared<TAdviceLog>();
    auto selection = SelectFrames(
        OpenAdvisedLogIndex(log.Path, adviceLog),
        query,
        /*start*/ 0,
        GetFileSize(log.Path),
        invoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Hdd,
        /*seekCost*/ 0);
    std::set<int> startedChunks;
    int taskCount = 0;
    int adviserTaskCount = 0;
    while (invoker->GetPendingCount() > 0) {
        auto previousCount = std::ssize(adviceLog->GetAdvisedRanges());
        invoker->RunNext();
        ++taskCount;
        auto all = adviceLog->GetAdvisedRanges();
        std::vector<TAdvisedRange> added(all.begin() + previousCount, all.end());
        std::set<int> advisedChunks;
        for (const auto& advice : added) {
            advisedChunks.insert(FindAdvisedChunk(chunkOffsets, advice));
        }
        if (std::ssize(advisedChunks) <= 1) {
            startedChunks.insert(advisedChunks.begin(), advisedChunks.end());
            continue;
        }
        ++adviserTaskCount;
        EXPECT_EQ(startedChunks, sampleChunks);
        EXPECT_EQ(added, adviserRanges);
    }

    EXPECT_EQ(adviserTaskCount, 1);
    EXPECT_EQ(taskCount, reader.GetChunkCount() + 1);
    ASSERT_TRUE(selection.IsSet());
    auto frames = selection
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_EQ(Describe(frames), Describe(SelectByOracle(log, query)));
}

TEST_P(TIndexAdviceTest, StopsAdviserWhenSelectionEnds)
{
    auto log = WriteLog(MakePlantedText());
    auto query = BuildQuery(std::string(EveryLinePattern));
    ASSERT_GT(OpenLogIndex(log.Path).GetChunkCount(), PostingSampleChunkCount + MaxChunksInFlight);

    auto invoker = New<TDeferringInvoker>();
    auto adviceLog = std::make_shared<TAdviceLog>();
    auto selection = SelectFrames(
        OpenAdvisedLogIndex(log.Path, adviceLog),
        query,
        /*start*/ 0,
        GetFileSize(log.Path),
        invoker,
        MaxIndexChunkMemoryUsage,
        EIndexIOPolicy::Hdd,
        /*seekCost*/ 0);
    while (invoker->GetPendingCount() < MaxChunksInFlight + 1) {
        ASSERT_GT(invoker->GetPendingCount(), 0);
        invoker->RunNext();
    }

    selection.Cancel(TError("Selection is canceled by the test"));
    ASSERT_TRUE(selection.IsSet());
    EXPECT_FALSE(selection.BlockingGet().IsOK());
    auto adviceCount = std::ssize(adviceLog->GetAdvisedRanges());
    invoker->RunAll();
    EXPECT_EQ(std::ssize(adviceLog->GetAdvisedRanges()), adviceCount);
}

TEST_P(TIndexAdviceTest, LeavesPostingsUnreadWhenHolesAreSmallerThanSeekCost)
{
    auto log = WriteLog(MakeDisjointWordsText(), /*chunkSize*/ {}, /*segmentSize*/ 64);
    auto query = BuildDisjointWordsQuery();
    auto reader = OpenLogIndex(log.Path);
    auto oracle = SelectByOracle(log, query);
    ASSERT_EQ(GetSelectedIndexes(oracle), std::vector<int>{});
    ASSERT_GT(reader.GetChunkCount(), PostingSampleChunkCount + 1);
    i64 seekCost = GetFileSize(log.Path);

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(
        OpenAdvisedLogIndex(log.Path, adviceLog),
        log,
        query,
        GetSyncInvoker(),
        EIndexIOPolicy::Hdd,
        seekCost);
    auto expected = ModelSelectionAdvice(
        reader,
        query,
        EIndexIOPolicy::Hdd,
        CountChildrenUntilDisjointWords,
        /*start*/ 0,
        /*end*/ std::numeric_limits<i64>::max(),
        seekCost,
        oracle);
    EXPECT_EQ(Describe(frames), Describe(expected.Frames));
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_FALSE(expected.AdviserRan);

    std::vector<int> unreadChunks(reader.GetChunkCount() - PostingSampleChunkCount);
    std::iota(unreadChunks.begin(), unreadChunks.end(), PostingSampleChunkCount);
    EXPECT_EQ(expected.UnreadChunks, unreadChunks);
    int readFrameCount = 0;
    for (int chunkIndex = 0; chunkIndex < PostingSampleChunkCount; ++chunkIndex) {
        readFrameCount += reader.GetChunkHeader(chunkIndex).FrameCount;
    }
    std::vector<int> unreadFrames(std::ssize(frames) - readFrameCount);
    std::iota(unreadFrames.begin(), unreadFrames.end(), readFrameCount);
    EXPECT_EQ(GetSelectedIndexes(frames), unreadFrames);
}

TEST_P(TIndexAdviceTest, ReadsPostingsWhileHolesExceedSeekCost)
{
    auto log = WriteLog(MakeDisjointWordsText(), /*chunkSize*/ {}, /*segmentSize*/ 64);
    auto query = BuildDisjointWordsQuery();
    auto reader = OpenLogIndex(log.Path);
    auto oracle = SelectByOracle(log, query);
    i64 seekCost = 1;

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(
        OpenAdvisedLogIndex(log.Path, adviceLog),
        log,
        query,
        GetSyncInvoker(),
        EIndexIOPolicy::Hdd,
        seekCost);
    auto expected = ModelSelectionAdvice(
        reader,
        query,
        EIndexIOPolicy::Hdd,
        CountChildrenUntilDisjointWords,
        /*start*/ 0,
        /*end*/ std::numeric_limits<i64>::max(),
        seekCost,
        oracle);
    EXPECT_EQ(Describe(frames), Describe(oracle));
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_EQ(
        expected.Ranges,
        ModelSelectionAdvice(reader, query, EIndexIOPolicy::Hdd, CountChildrenUntilDisjointWords).Ranges);
    EXPECT_TRUE(expected.UnreadChunks.empty());
}

TEST_P(TIndexAdviceTest, KeepsPostingsUnreadAfterDenseSampleChunks)
{
    auto log = WriteLog(MakeJoinedThenDisjointWordsText(), /*chunkSize*/ 1);
    auto query = BuildBothWordsQuery();
    auto reader = OpenLogIndex(log.Path);
    auto oracle = SelectByOracle(log, query);
    ASSERT_EQ(reader.GetChunkCount(), std::ssize(oracle));
    auto selectedFrames = GetSelectedIndexes(oracle);
    ASSERT_GE(std::ssize(selectedFrames), JoinedWordsFrameCount);
    ASSERT_LT(selectedFrames.back(), JoinedWordsFrameCount + 2);
    ASSERT_LT(PostingSampleChunkCount, JoinedWordsFrameCount);
    ASSERT_GT(reader.GetChunkCount(), JoinedWordsFrameCount + 2);
    i64 seekCost = 1;

    auto adviceLog = std::make_shared<TAdviceLog>();
    auto frames = SelectWithReader(
        OpenAdvisedLogIndex(log.Path, adviceLog),
        log,
        query,
        GetSyncInvoker(),
        EIndexIOPolicy::Hdd,
        seekCost);
    auto expected = ModelSelectionAdvice(
        reader,
        query,
        EIndexIOPolicy::Hdd,
        CountAllChildren,
        /*start*/ 0,
        /*end*/ std::numeric_limits<i64>::max(),
        seekCost,
        oracle);
    EXPECT_EQ(Describe(frames), Describe(expected.Frames));
    EXPECT_EQ(adviceLog->GetAdvisedRanges(), expected.Ranges);
    EXPECT_FALSE(expected.AdviserRan);

    std::vector<int> unreadChunks;
    for (int chunkIndex = PostingSampleChunkCount; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        if (!ComputeEvaluationOrder(reader.ReadChunk(chunkIndex), query).empty()) {
            unreadChunks.push_back(chunkIndex);
        }
    }
    ASSERT_FALSE(unreadChunks.empty());
    EXPECT_EQ(expected.UnreadChunks, unreadChunks);

    std::vector<int> selectedChunks(PostingSampleChunkCount);
    std::iota(selectedChunks.begin(), selectedChunks.end(), 0);
    selectedChunks.insert(selectedChunks.end(), unreadChunks.begin(), unreadChunks.end());
    EXPECT_EQ(GetSelectedIndexes(frames), selectedChunks);
    EXPECT_GT(unreadChunks.back(), selectedFrames.back());
    EXPECT_FALSE(oracle[unreadChunks.back()].Selected);
    EXPECT_TRUE(frames[unreadChunks.back()].Selected);
}

TEST_P(TIndexAdviceTest, LeavesSamePostingsUnreadOnEveryRun)
{
    auto log = WriteLog(MakeJoinedThenDisjointWordsText(), /*chunkSize*/ 1);
    auto query = BuildBothWordsQuery();
    i64 seekCost = 1;

    auto serialFrames = SelectWithReader(
        OpenLogIndex(log.Path),
        log,
        query,
        GetSyncInvoker(),
        EIndexIOPolicy::Hdd,
        seekCost);
    ASSERT_NE(Describe(serialFrames), Describe(SelectByOracle(log, query)));
    for (int run = 0; run < 50; ++run) {
        ASSERT_EQ(Describe(Select(log, query, EIndexIOPolicy::Hdd, seekCost)), Describe(serialFrames));
    }
}

INSTANTIATE_TEST_SUITE_P(
    ,
    TIndexAdviceTest,
    ::testing::Values(
        TIndexParams{EIndexFormat::V2, 100.0},
        TIndexParams{EIndexFormat::V3, 100.0}));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIndex
