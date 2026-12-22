#include "frame_selector.h"

#include "helpers.h"
#include "private.h"

#include <yt/yt/tools/trigrep/lib/private.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/bounded_concurrency_invoker.h>

#include <library/cpp/yt/memory/new.h>
#include <library/cpp/yt/memory/non_null_ptr.h>
#include <library/cpp/yt/memory/ref_counted.h>

#include <library/cpp/yt/misc/variant.h>

#include <library/cpp/yt/assert/assert.h>

#include <util/generic/hash.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <variant>

namespace NYT::NTrigrep::NIndex {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

constinit const auto Logger = TrigrepLogger;

int ComputeEvaluationRank(const TBoundQuery& query)
{
    if (const auto* leaf = std::get_if<TPositionLeaf>(&query.Node)) {
        return leaf->Position;
    }
    return std::numeric_limits<int>::max();
}

std::vector<const TBoundQuery*> ComputeEvaluationOrder(const TAndQuery<TPositionLeaf>& query)
{
    std::vector<const TBoundQuery*> children;
    for (const auto& child : query.Children) {
        children.push_back(&child);
    }
    std::ranges::stable_sort(
        children,
        std::less{},
        [] (const TBoundQuery* child) {
            return ComputeEvaluationRank(*child);
        });

    return children;
}

void CollectPositions(const TBoundQuery& query, int maxAndChildCount, TNonNullPtr<std::vector<int>> positions)
{
    Visit(
        query.Node,
        [&] (const TPositionLeaf& leaf) {
            positions->push_back(leaf.Position);
        },
        [&] (const TAndQuery<TPositionLeaf>& andQuery) {
            auto children = ComputeEvaluationOrder(andQuery);
            for (int index = 0; index < std::min<int>(maxAndChildCount, std::ssize(children)); ++index) {
                CollectPositions(*children[index], maxAndChildCount, positions);
            }
        },
        [&] (const TOrQuery<TPositionLeaf>& orQuery) {
            for (const auto& child : orQuery.Children) {
                CollectPositions(child, maxAndChildCount, positions);
            }
        },
        [] (const auto&) { });
}

std::vector<int> FindSegments(const TTrindexChunk& chunk, const std::vector<int>& positions)
{
    std::vector<int> segments;
    for (auto position : positions) {
        segments.push_back(TTrindexReader::FindSegment(chunk, position));
    }
    std::ranges::sort(segments);
    auto duplicates = std::ranges::unique(segments);
    segments.erase(duplicates.begin(), duplicates.end());

    return segments;
}

std::vector<int> FindUsedSegments(const TTrindexChunk& chunk, const TBoundQuery& bound)
{
    std::vector<int> positions;
    CollectPositions(bound, /*maxAndChildCount*/ std::numeric_limits<int>::max(), GetPtr(positions));
    return FindSegments(chunk, positions);
}

i64 ComputeSegmentsSize(const TTrindexChunk& chunk, const std::vector<int>& segments)
{
    i64 size = 0;
    for (auto segmentIndex : segments) {
        size += chunk.Segments[segmentIndex].ByteSize;
    }

    return size;
}

int CountSegmentRuns(const std::vector<int>& segments)
{
    int count = 0;
    for (int index = 0; index < std::ssize(segments); ++index) {
        if (index == 0 || segments[index] != segments[index - 1] + 1) {
            ++count;
        }
    }

    return count;
}

class TChunkMemoryBudget
{
public:
    TChunkMemoryBudget(int chunkIndex, i64 maxMemoryUsage)
        : ChunkIndex_(chunkIndex)
        , MaxMemoryUsage_(maxMemoryUsage)
    { }

    void Spend(i64 size)
    {
        MemoryUsage_ += size;
        if (MemoryUsage_ > MaxMemoryUsage_) {
            THROW_ERROR_EXCEPTION(
                "Log index chunk %v needs more than %v bytes of memory to evaluate the query",
                ChunkIndex_,
                MaxMemoryUsage_);
        }
    }

    void SpendPostings(i64 count)
    {
        Spend(count * static_cast<i64>(sizeof(TPosting)));
    }

private:
    const int ChunkIndex_;
    const i64 MaxMemoryUsage_;

    i64 MemoryUsage_ = 0;
};

class TPostingEvaluator
{
public:
    TPostingEvaluator(
        const TTrindexReader& reader,
        const TTrindexChunk& chunk,
        EIndexIOPolicy policy,
        TNonNullPtr<TChunkMemoryBudget> budget)
        : Reader_(reader)
        , Chunk_(chunk)
        , Policy_(policy)
        , Budget_(budget)
        , AdvisedSegments_(chunk.Header.SegmentCount)
    { }

    i64 GetReadSize() const
    {
        return ReadSize_;
    }

    void AdviseFirstSegments(const TBoundQuery& query)
    {
        int maxAndChildCount = Policy_ == EIndexIOPolicy::Ssd
            ? std::numeric_limits<int>::max()
            : IndexAdviceWindowSize;
        std::vector<int> positions;
        CollectPositions(query, maxAndChildCount, GetPtr(positions));
        AdvisePositionSegments(positions);
    }

    std::vector<TPosting> Evaluate(const TBoundQuery& query)
    {
        return Visit(
            query.Node,
            [&] (const TPositionLeaf& leaf) {
                return GetList(leaf.Position);
            },
            [&] (const TAndQuery<TPositionLeaf>& andQuery) {
                return EvaluateAnd(andQuery);
            },
            [&] (const TOrQuery<TPositionLeaf>& orQuery) {
                return EvaluateOr(orQuery);
            },
            [] (const auto&) -> std::vector<TPosting> {
                YT_ABORT();
            });
    }

private:
    const TTrindexReader& Reader_;
    const TTrindexChunk& Chunk_;
    const EIndexIOPolicy Policy_;
    const TNonNullPtr<TChunkMemoryBudget> Budget_;

    THashMap<int, TPostingSegment> Segments_;
    std::vector<bool> AdvisedSegments_;
    i64 ReadSize_ = 0;

    void AdvisePositionSegments(const std::vector<int>& positions)
    {
        for (auto segmentIndex : FindSegments(Chunk_, positions)) {
            if (!AdvisedSegments_[segmentIndex] && !Segments_.contains(segmentIndex)) {
                AdvisedSegments_[segmentIndex] = true;
                Reader_.AdviseSegment(Chunk_, segmentIndex);
            }
        }
    }

    void AdviseWindow(const std::vector<const TBoundQuery*>& children, int begin)
    {
        std::vector<int> positions;
        for (int index = begin; index < std::min<int>(begin + IndexAdviceWindowSize, std::ssize(children)); ++index) {
            CollectPositions(*children[index], IndexAdviceWindowSize, GetPtr(positions));
        }
        AdvisePositionSegments(positions);
    }

    std::vector<TPosting> GetList(int position)
    {
        if (Reader_.IsStopped()) {
            return {};
        }
        auto format = Reader_.GetFormat();
        auto segmentIndex = TTrindexReader::FindSegment(Chunk_, position);
        auto it = Segments_.find(segmentIndex);
        if (it == Segments_.end()) {
            const auto& header = Chunk_.Segments[segmentIndex];
            Budget_->Spend(TPostingSegment::ComputeMemoryUsage(header, format));
            it = Segments_.emplace(segmentIndex, Reader_.ReadSegment(Chunk_, segmentIndex)).first;
            ReadSize_ += header.ByteSize;
        }
        auto list = it->second.GetList(position - Chunk_.SegmentFirstTrigram[segmentIndex]);
        if (TPostingSegment::DecodesLazily(format)) {
            Budget_->SpendPostings(std::ssize(list));
        }
        Budget_->SpendPostings(std::ssize(list));
        return {list.begin(), list.end()};
    }

    std::vector<TPosting> EvaluateAnd(const TAndQuery<TPositionLeaf>& query)
    {
        auto children = ComputeEvaluationOrder(query);
        auto result = Evaluate(*children[0]);
        for (int index = 1; index < std::ssize(children) && !result.empty(); ++index) {
            if (Policy_ == EIndexIOPolicy::Hdd && index % IndexAdviceWindowSize == 0) {
                AdviseWindow(children, index);
            }
            auto list = Evaluate(*children[index]);
            auto maxSize = std::min(std::ssize(result), std::ssize(list));
            Budget_->SpendPostings(maxSize);
            std::vector<TPosting> intersection;
            intersection.reserve(maxSize);
            std::ranges::set_intersection(result, list, std::back_inserter(intersection));
            result = std::move(intersection);
        }
        return result;
    }

    std::vector<TPosting> EvaluateOr(const TOrQuery<TPositionLeaf>& query)
    {
        std::vector<std::vector<TPosting>> lists;
        i64 postingCount = 0;
        for (const auto& child : query.Children) {
            lists.push_back(Evaluate(child));
            postingCount += std::ssize(lists.back());
        }
        Budget_->SpendPostings(postingCount);
        std::vector<TPosting> result;
        result.reserve(postingCount);
        for (const auto& list : lists) {
            result.insert(result.end(), list.begin(), list.end());
        }
        std::ranges::sort(result);
        auto duplicates = std::ranges::unique(result);
        result.erase(duplicates.begin(), duplicates.end());
        return result;
    }
};

std::vector<bool> FindSelectedBlocks(
    const TTrindexChunk& chunk,
    const TBoundQuery& bound,
    TNonNullPtr<TPostingEvaluator> evaluator)
{
    std::vector<bool> selected(chunk.Header.BlockCount);
    if (std::holds_alternative<TAllQuery>(bound.Node) || std::holds_alternative<TNoneQuery>(bound.Node)) {
        return selected;
    }
    evaluator->AdviseFirstSegments(bound);
    for (auto posting : evaluator->Evaluate(bound)) {
        selected[BlockIndexFromPosting(posting)] = true;
    }
    return selected;
}

TIndexedFrame MakeIndexedFrame(
    const TFrameHeader& header,
    const TTrindexChunk& chunk,
    const std::vector<bool>& selectedBlocks,
    int firstBlock,
    bool whole)
{
    TIndexedFrame frame{
        .Offset = header.InputStartOffset,
        .Size = header.InputSize,
        .LineCount = header.LineCount,
    };
    if (whole || header.LineCount == 1) {
        frame.Selected = true;
        frame.EndLine = header.LineCount;
        return frame;
    }
    i64 line = 0;
    for (int block = firstBlock; block < firstBlock + header.BlockCount; ++block) {
        auto lineCount = chunk.Blocks[block].LineCount;
        if (selectedBlocks[block]) {
            if (!frame.Selected) {
                frame.Selected = true;
                frame.FirstLine = line;
            }
            frame.EndLine = line + lineCount;
        }
        line += lineCount;
    }
    return frame;
}

std::vector<TIndexedFrame> MakeChunkFrames(
    const TTrindexChunk& chunk,
    const std::vector<bool>& selectedBlocks,
    i64 start,
    i64 end,
    bool whole)
{
    std::vector<TIndexedFrame> frames;
    int firstBlock = 0;
    for (const auto& header : chunk.Frames) {
        if (header.InputStartOffset >= start && header.InputStartOffset < end) {
            frames.push_back(MakeIndexedFrame(header, chunk, selectedBlocks, firstBlock, whole));
        }
        firstBlock += header.BlockCount;
    }

    return frames;
}

i64 ComputeSavedInputSize(const std::vector<TIndexedFrame>& frames, i64 seekCost)
{
    i64 savedSize = 0;
    i64 holeSize = 0;
    for (const auto& frame : frames) {
        if (frame.Selected) {
            savedSize += std::max<i64>(holeSize - seekCost, 0);
            holeSize = 0;
        } else {
            holeSize += frame.Size;
        }
    }

    return savedSize + std::max<i64>(holeSize - seekCost, 0);
}

struct TChunkSelection
{
    std::vector<TIndexedFrame> Frames;
    int SegmentRunCount = 0;
    i64 UsedSegmentsSize = 0;
    i64 ReadSegmentsSize = 0;
};

TChunkSelection SelectChunkFrames(
    const std::shared_ptr<const TTrindexReader>& reader,
    const std::shared_ptr<const TTrigramQuery>& query,
    int chunkIndex,
    i64 start,
    i64 end,
    i64 maxMemoryUsage,
    EIndexIOPolicy policy,
    bool readPostings)
{
    TChunkMemoryBudget budget(chunkIndex, maxMemoryUsage);
    budget.Spend(TTrindexReader::ComputeChunkMemoryUsage(reader->GetChunkHeader(chunkIndex)));
    auto chunk = reader->ReadChunk(chunkIndex);
    if (reader->IsStopped()) {
        return {};
    }
    auto bound = BindQuery(*query, chunk.Trigrams, chunk.Header.IndexedTrigramCount);
    auto usedSegments = FindUsedSegments(chunk, bound);
    if (!readPostings && !usedSegments.empty()) {
        return {.Frames = MakeChunkFrames(chunk, /*selectedBlocks*/ {}, start, end, /*whole*/ true)};
    }
    TPostingEvaluator evaluator(*reader, chunk, policy, GetPtr(budget));
    auto selectedBlocks = FindSelectedBlocks(chunk, bound, GetPtr(evaluator));
    bool whole = std::holds_alternative<TAllQuery>(bound.Node);
    return {
        .Frames = MakeChunkFrames(chunk, selectedBlocks, start, end, whole),
        .SegmentRunCount = CountSegmentRuns(usedSegments),
        .UsedSegmentsSize = ComputeSegmentsSize(chunk, usedSegments),
        .ReadSegmentsSize = evaluator.GetReadSize(),
    };
}

std::vector<TIndexedFrame> ConcatenateChunkFrames(
    std::vector<TIndexedFrame> frames,
    const std::vector<TChunkSelection>& selections)
{
    for (const auto& selection : selections) {
        frames.insert(frames.end(), selection.Frames.begin(), selection.Frames.end());
    }
    return frames;
}

bool HavePostingsPaidOff(const std::vector<TChunkSelection>& samples, i64 seekCost)
{
    i64 savedSize = 0;
    i64 cost = 0;
    for (const auto& sample : samples) {
        savedSize += ComputeSavedInputSize(sample.Frames, seekCost);
        cost += sample.SegmentRunCount * seekCost;
    }

    return savedSize >= cost;
}

bool AreUsedSegmentsMostlyRead(const std::vector<TChunkSelection>& samples)
{
    i64 usedSize = 0;
    i64 readSize = 0;
    for (const auto& sample : samples) {
        usedSize += sample.UsedSegmentsSize;
        readSize += sample.ReadSegmentsSize;
    }

    return (usedSize - readSize) * 100 <= MaxSegmentAdviceWastePercent * usedSize;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TSegmentAdviser
    : public TRefCounted
{
public:
    TSegmentAdviser(
        std::shared_ptr<const TTrindexReader> reader,
        std::shared_ptr<const TTrigramQuery> query,
        std::vector<int> chunkIndexes,
        i64 maxChunkMemoryUsage)
        : Reader_(std::move(reader))
        , Query_(std::move(query))
        , ChunkIndexes_(std::move(chunkIndexes))
        , MaxChunkMemoryUsage_(maxChunkMemoryUsage)
    { }

    void Run() noexcept
    {
        try {
            for (auto chunkIndex : ChunkIndexes_) {
                if (Stopped_.load() || Reader_->IsStopped()) {
                    return;
                }
                AdviseUsedSegments(chunkIndex);
            }
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Stopped advising log index segments")
                .With(ex);
        }
    }

    void Stop(const TError& /*error*/) noexcept
    {
        Stopped_.store(true);
    }

private:
    const std::shared_ptr<const TTrindexReader> Reader_;
    const std::shared_ptr<const TTrigramQuery> Query_;
    const std::vector<int> ChunkIndexes_;
    const i64 MaxChunkMemoryUsage_;

    std::atomic<bool> Stopped_ = false;

    void AdviseUsedSegments(int chunkIndex)
    {
        TChunkMemoryBudget budget(chunkIndex, MaxChunkMemoryUsage_);
        budget.Spend(TTrindexReader::ComputeChunkMemoryUsage(Reader_->GetChunkHeader(chunkIndex)));
        auto chunk = Reader_->ReadChunk(chunkIndex);
        if (Reader_->IsStopped()) {
            return;
        }
        auto bound = BindQuery(*Query_, chunk.Trigrams, chunk.Header.IndexedTrigramCount);
        for (auto segmentIndex : FindUsedSegments(chunk, bound)) {
            Reader_->AdviseSegment(chunk, segmentIndex);
        }
    }
};

DEFINE_REFCOUNTED_TYPE(TSegmentAdviser)

////////////////////////////////////////////////////////////////////////////////

namespace {

class TFrameSelection
    : public TRefCounted
{
public:
    TFrameSelection(
        std::shared_ptr<const TTrindexReader> reader,
        std::shared_ptr<const TTrigramQuery> query,
        std::vector<int> chunkIndexes,
        i64 start,
        i64 end,
        IInvokerPtr invoker,
        i64 maxChunkMemoryUsage,
        EIndexIOPolicy policy,
        i64 seekCost)
        : Reader_(std::move(reader))
        , Query_(std::move(query))
        , ChunkIndexes_(std::move(chunkIndexes))
        , Start_(start)
        , End_(end)
        , Invoker_(std::move(invoker))
        , ChunkInvoker_(Invoker_ ? CreateBoundedConcurrencyInvoker(Invoker_, MaxChunksInFlight) : nullptr)
        , MaxChunkMemoryUsage_(maxChunkMemoryUsage)
        , Policy_(policy)
        , SeekCost_(seekCost)
    { }

    TFuture<std::vector<TIndexedFrame>> Run()
    {
        int chunkCount = std::ssize(ChunkIndexes_);
        int sampleCount = Policy_ == EIndexIOPolicy::Hdd
            ? std::min(PostingSampleChunkCount, chunkCount)
            : chunkCount;
        auto samples = SelectChunks(/*begin*/ 0, sampleCount, /*readPostings*/ true);
        if (samples.IsSet()) {
            const auto& result = samples.GetOrCrash();
            if (!result.IsOK()) {
                return MakeFuture<std::vector<TIndexedFrame>>(TError(result));
            }
            return SelectRemainingChunks(sampleCount, result.Value());
        }
        return samples.Apply(BIND(&TFrameSelection::SelectRemainingChunks, MakeStrong(this), sampleCount));
    }

private:
    const std::shared_ptr<const TTrindexReader> Reader_;
    const std::shared_ptr<const TTrigramQuery> Query_;
    const std::vector<int> ChunkIndexes_;
    const i64 Start_;
    const i64 End_;
    const IInvokerPtr Invoker_;
    const IInvokerPtr ChunkInvoker_;
    const i64 MaxChunkMemoryUsage_;
    const EIndexIOPolicy Policy_;
    const i64 SeekCost_;

    TFuture<std::vector<TChunkSelection>> SelectChunks(int begin, int end, bool readPostings)
    {
        std::vector<TFuture<TChunkSelection>> selections;
        for (int index = begin; index < end && !Reader_->IsStopped(); ++index) {
            auto select = BIND(
                &SelectChunkFrames,
                Reader_,
                Query_,
                ChunkIndexes_[index],
                Start_,
                End_,
                MaxChunkMemoryUsage_,
                Policy_,
                readPostings);
            TFuture<TChunkSelection> selection;
            if (ChunkInvoker_) {
                selection = select.AsyncVia(ChunkInvoker_).Run();
            } else {
                try {
                    selection = MakeFuture(select.Run());
                } catch (const std::exception& ex) {
                    return MakeFuture<std::vector<TChunkSelection>>(TError(ex));
                }
            }
            bool failed = selection.IsSet() && !selection.GetOrCrash().IsOK();
            selections.push_back(std::move(selection));
            if (failed) {
                break;
            }
        }

        return AllSucceeded(std::move(selections));
    }

    TFuture<std::vector<TIndexedFrame>> SelectRemainingChunks(
        int sampleCount,
        const std::vector<TChunkSelection>& samples)
    {
        auto frames = ConcatenateChunkFrames(/*frames*/ {}, samples);
        if (sampleCount == std::ssize(ChunkIndexes_)) {
            return MakeFuture(std::move(frames));
        }
        bool readPostings = HavePostingsPaidOff(samples, SeekCost_);
        TSegmentAdviserPtr adviser;
        if (Invoker_ && readPostings && AreUsedSegmentsMostlyRead(samples)) {
            adviser = New<TSegmentAdviser>(
                Reader_,
                Query_,
                std::vector<int>(ChunkIndexes_.begin() + sampleCount, ChunkIndexes_.end()),
                MaxChunkMemoryUsage_);
            Invoker_->Invoke(BIND_NO_PROPAGATE(&TSegmentAdviser::Run, adviser));
        }
        auto selections = SelectChunks(sampleCount, std::ssize(ChunkIndexes_), readPostings);
        if (adviser) {
            selections.AsVoid().Subscribe(BIND_NO_PROPAGATE(&TSegmentAdviser::Stop, adviser));
        }
        return selections.Apply(BIND(&ConcatenateChunkFrames, Passed(std::move(frames))));
    }
};

DEFINE_REFCOUNTED_TYPE(TFrameSelection)

} // namespace

////////////////////////////////////////////////////////////////////////////////

TFuture<std::vector<TIndexedFrame>> SelectFrames(
    TTrindexReader reader,
    const TTrigramQuery& query,
    i64 start,
    i64 end,
    const IInvokerPtr& invoker,
    i64 maxChunkMemoryUsage,
    EIndexIOPolicy policy,
    i64 seekCost)
{
    YT_VERIFY(!std::holds_alternative<TAllQuery>(query.Node));
    YT_VERIFY(policy != EIndexIOPolicy::Auto);
    YT_VERIFY(seekCost >= 0);

    auto sharedReader = std::make_shared<const TTrindexReader>(std::move(reader));
    auto sharedQuery = std::make_shared<const TTrigramQuery>(query);
    std::vector<int> chunkIndexes;
    for (int chunkIndex = 0; chunkIndex < sharedReader->GetChunkCount() && !sharedReader->IsStopped(); ++chunkIndex) {
        const auto& header = sharedReader->GetChunkHeader(chunkIndex);
        if (header.InputStartOffset < end && header.InputStartOffset + header.InputSize > start) {
            chunkIndexes.push_back(chunkIndex);
            sharedReader->AdviseTables(chunkIndex);
        }
    }
    return New<TFrameSelection>(
        std::move(sharedReader),
        std::move(sharedQuery),
        std::move(chunkIndexes),
        start,
        end,
        invoker,
        maxChunkMemoryUsage,
        policy,
        seekCost)
        ->Run();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
