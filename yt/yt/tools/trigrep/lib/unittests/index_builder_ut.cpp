#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/index/format.h>
#include <yt/yt/tools/trigrep/lib/index/index_builder.h>
#include <yt/yt/tools/trigrep/lib/index/posting_codec.h>
#include <yt/yt/tools/trigrep/lib/index/private.h>

#include <yt/yt/tools/trigrep/lib/io/uncompressed_reader.h>
#include <yt/yt/tools/trigrep/lib/io/zstd_reader.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/logging/appendable_compressed_file.h>
#include <yt/yt/core/logging/stream_output.h>
#include <yt/yt/core/logging/zstd_log_codec.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <util/folder/tempdir.h>

#include <util/generic/size_literals.h>

#include <util/stream/file.h>

#include <util/system/file.h>

#include <array>
#include <random>

namespace NYT::NTrigrep::NIndex {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TNullBuilderCallbacks
    : public IIndexBuilderCallbacks
{
public:
    void OnProgress(i64 /*bytesIndexed*/, i64 /*bytesTotal*/) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

// Splits text into lines exactly the way TLineReader does: lines are delimited
// by '\n', a trailing newline does not produce an extra empty line, and an empty
// input yields no lines.
std::vector<std::string> SplitLines(TStringBuf input)
{
    std::vector<std::string> lines;
    size_t position = 0;
    while (position < input.size()) {
        auto newlinePosition = input.find('\n', position);
        if (newlinePosition == TStringBuf::npos) {
            lines.emplace_back(input.substr(position));
            break;
        }
        lines.push_back(std::string(input.substr(position, newlinePosition - position)));
        position = newlinePosition + 1;
    }
    return lines;
}

std::vector<std::string> GrepReference(TStringBuf input, const std::vector<std::string>& patterns)
{
    std::vector<std::string> result;
    for (const auto& line : SplitLines(input)) {
        for (const auto& pattern : patterns) {
            if (line.find(pattern) != std::string::npos) {
                result.push_back(line);
                break;
            }
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TIndexBuilderTest
    : public ::testing::TestWithParam<EIndexFormat>
{
protected:
    TTempDir TempDir_;

    std::string InputPath() const
    {
        return std::string(TempDir_.Path().GetPath().c_str()) + "/input.log";
    }

    std::string IndexPath() const
    {
        return InputPath() + DefaultIndexExtension;
    }

    void WriteInput(TStringBuf input)
    {
        TString path(InputPath());
        TFileOutput output(path);
        output.Write(input.data(), input.size());
        output.Finish();
    }

    void WriteZstdInput(const std::vector<std::string>& frames)
    {
        TFile file(TString(InputPath()), CreateAlways);
        auto output = NLogging::CreateAppendableCompressedFile(
            std::move(file),
            NLogging::CreateZstdLogCodec(),
            GetSyncInvoker(),
            /*options*/ {});
        for (const auto& frame : frames) {
            output->Write(frame.data(), frame.size());
            output->Flush();
        }
    }

    void BuildIndexFile(TBuildIndexOptions options, i64 frameSize)
    {
        auto reader = NIO::CreateSequentialUncompressedReader(InputPath(), frameSize);
        BuildIndexFile(reader.get(), options);
    }

    void BuildIndexFile(NIO::ISequentialReader* reader, TBuildIndexOptions options)
    {
        options.Format = GetParam();
        TString path(IndexPath());
        TFileOutput output(path);
        TNullBuilderCallbacks callbacks;
        BuildIndex(reader, &output, options, &callbacks);
        output.Finish();
    }

    std::vector<std::string> Match(
        const std::vector<std::string>& patterns,
        EInputCodec codec = EInputCodec::Uncompressed)
    {
        std::vector<std::string> matches;
        auto session = CompileQuery({.IncludePatterns = patterns, .Literal = true})->CreateSession({
            .LineConsumer = [&] (const TSearchLine& line) {
                matches.emplace_back(line.Text.substr(0, line.Text.size() - 1));
                return true;
            },
        });
        auto path = InputPath();
        auto result = session->Search(TFile(path.c_str(), OpenExisting | RdOnly), path, {.Codec = codec});
        EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
        return matches;
    }

    std::vector<std::string> BuildAndMatch(
        TStringBuf input,
        const std::vector<std::string>& patterns,
        TBuildIndexOptions options = GetDefaultOptions(),
        i64 frameSize = 1_MB)
    {
        WriteInput(input);
        BuildIndexFile(options, frameSize);
        return Match(patterns);
    }

    void ExpectMatchesReference(
        TStringBuf input,
        const std::vector<std::string>& patterns,
        TBuildIndexOptions options = GetDefaultOptions(),
        i64 frameSize = 1_MB)
    {
        auto actual = BuildAndMatch(input, patterns, options, frameSize);
        auto expected = GrepReference(input, patterns);
        EXPECT_EQ(actual, expected);
    }

    // Options that fully index even small inputs (IndexSizeFactor is generous).
    static TBuildIndexOptions GetDefaultOptions()
    {
        return TBuildIndexOptions{
            .ChunkSize = 1_GB,
            .BlockSize = 1_MB,
            .IndexSegmentSize = 64_KB,
            .IndexSizeFactor = 100.0,
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TIndexBuilderTest, Smoke)
{
    auto input = TStringBuf(
        "the quick brown fox\n"
        "jumps over the lazy dog\n"
        "the end\n");

    EXPECT_EQ(
        BuildAndMatch(input, {"the"}),
        (std::vector<std::string>{
            "the quick brown fox",
            "jumps over the lazy dog",
            "the end",
        }));
}

TEST_P(TIndexBuilderTest, MatchesAnyPattern)
{
    auto input = TStringBuf(
        "alpha beta gamma\n"
        "alpha gamma\n"
        "beta gamma\n"
        "gamma\n"
        "alpha beta\n");

    EXPECT_EQ(
        BuildAndMatch(input, {"alpha", "beta"}),
        (std::vector<std::string>{
            "alpha beta gamma",
            "alpha gamma",
            "beta gamma",
            "alpha beta",
        }));
}

TEST_P(TIndexBuilderTest, AbsentPatternYieldsNoMatches)
{
    auto input = TStringBuf("hello world\nfoo bar baz\n");
    EXPECT_TRUE(BuildAndMatch(input, {"qux"}).empty());
}

TEST_P(TIndexBuilderTest, ShortPatterns)
{
    // Patterns shorter than a trigram cannot be filtered by the index and must
    // fall back to scanning candidate frames.
    auto input = TStringBuf(
        "ab cd ef\n"
        "xy\n"
        "a\n"
        "abc\n");
    ExpectMatchesReference(input, {"ab"});
    ExpectMatchesReference(input, {"a"});
    ExpectMatchesReference(input, {"xy"});
    ExpectMatchesReference(input, {"abc"});
}

TEST_P(TIndexBuilderTest, IndexesChunkWithoutTrigrams)
{
    EXPECT_EQ(BuildAndMatch("a\nbc\n\n", {"a"}), std::vector<std::string>{"a"});
}

TEST_P(TIndexBuilderTest, LineEdgeCases)
{
    auto input = TStringBuf(
        "\n"               // empty line
        "a\n"              // 1 char, no trigram
        "ab\n"             // 2 chars, no trigram
        "abc\n"            // exactly one trigram
        "\n"
        "trailing");       // no terminating newline
    ExpectMatchesReference(input, {"abc"});
    ExpectMatchesReference(input, {"trailing"});
    ExpectMatchesReference(input, {"a"});
}

TEST_P(TIndexBuilderTest, NoTrailingNewline)
{
    auto input = TStringBuf("first line\nsecond line");
    EXPECT_EQ(
        BuildAndMatch(input, {"line"}),
        (std::vector<std::string>{
            "first line",
            "second line",
        }));
}

TEST_P(TIndexBuilderTest, DuplicateLinesAllMatch)
{
    // Identical lines share a fingerprint and are deduplicated inside a block,
    // yet every occurrence must still be reported.
    std::string input;
    for (int i = 0; i < 100; ++i) {
        input += "needle in a haystack\n";
    }
    EXPECT_EQ(BuildAndMatch(input, {"needle"}), std::vector<std::string>(100, "needle in a haystack"));
}

TEST_P(TIndexBuilderTest, PostingGroupEncodingSizes)
{
    auto query = CompileQuery({.IncludePatterns = {"zzz"}, .Literal = true});
    // Drives every posting-list group-encoding branch (size 1, 2, 3..8, >=8,
    // bitmap fallback) by varying how many distinct lines contain one trigram.
    for (int matchingLineCount : {1, 2, 3, 5, 8, 9, 16, 64, 200}) {
        std::string input;
        for (int i = 0; i < matchingLineCount; ++i) {
            // A unique suffix gives each line a distinct fingerprint.
            input += "zzz filler line number " + std::to_string(i) + "\n";
        }
        // Some non-matching lines interleaved.
        input += "unrelated content\n";

        WriteInput(input);
        BuildIndexFile(GetDefaultOptions(), /*frameSize*/ 1_MB);
        i64 matchCount = 0;
        auto session = query->CreateSession({
            .LineConsumer = [&] (const TSearchLine& line) {
                matchCount += line.Kind == ESearchLineKind::Match;
                return true;
            },
        });
        auto path = InputPath();
        auto result = session->Search(TFile(path.c_str(), OpenExisting | RdOnly), path);
        EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
        EXPECT_TRUE(result.Warnings.empty()) << ToString(result.Warnings);
        EXPECT_EQ(matchCount, matchingLineCount) << "matchingLineCount=" << matchingLineCount;
    }
}

TEST_P(TIndexBuilderTest, MultipleSegments)
{
    // Tiny segment size forces the posting lists across many index segments.
    std::string input;
    for (int i = 0; i < 500; ++i) {
        input += "row " + std::to_string(i) + " token" + std::to_string(i % 37) + "\n";
    }
    auto options = GetDefaultOptions();
    options.IndexSegmentSize = 256;
    ExpectMatchesReference(input, {"token13"}, options);
    ExpectMatchesReference(input, {"row"}, options);
}

TEST_P(TIndexBuilderTest, MultipleFrames)
{
    std::string input;
    for (int i = 0; i < 200; ++i) {
        input += "frame line " + std::to_string(i) + "\n";
    }
    // Small frames: many line-aligned frames.
    ExpectMatchesReference(input, {"line"}, GetDefaultOptions(), /*frameSize*/ 64);
    ExpectMatchesReference(input, {"line 137"}, GetDefaultOptions(), /*frameSize*/ 64);
}

TEST_P(TIndexBuilderTest, SkipsNonMatchingFrames)
{
    std::string noise;
    for (int index = 0; index < 512; ++index) {
        noise += "ordinary log line\n";
    }
    WriteInput(noise + "alert7\n" + noise + noise);
    BuildIndexFile(GetDefaultOptions(), /*frameSize*/ 4_KB);

    auto path = InputPath();
    TFile file(path.c_str(), OpenExisting | RdOnly);
    std::array<i64, 2> inputBytesRead{};
    for (bool useIndex : {false, true}) {
        SCOPED_TRACE(useIndex);
        i64 matchCount = 0;
        auto session = CompileQuery({.IncludePatterns = {"alert[0-9]"}})->CreateSession({
            .UseIndex = useIndex,
            .ReadThrottler = [&] (EReadSource source, TReadCallback readCallback) {
                auto bytesRead = readCallback();
                if (source == EReadSource::Input) {
                    inputBytesRead[useIndex] += bytesRead;
                }
            },
            .LineConsumer = [&] (const TSearchLine& line) {
                matchCount += line.Kind == ESearchLineKind::Match;
                return true;
            },
        });
        auto result = session->Search(file, path);

        EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
        EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
        EXPECT_TRUE(result.Warnings.empty()) << ToString(result.Warnings);
        EXPECT_EQ(matchCount, 1);
    }
    EXPECT_GT(inputBytesRead[true], 0);
    EXPECT_GE(inputBytesRead[false], file.GetLength());
    EXPECT_LT(inputBytesRead[true], inputBytesRead[false]);
}

TEST_P(TIndexBuilderTest, NumberedSearchSkipsNonMatchingFrames)
{
    std::string noise;
    for (int index = 0; index < 512; ++index) {
        noise += "ordinary log line\n";
    }
    std::vector<std::string> frames{noise, "alert7\n" + noise, "alert8\n" + noise, noise, "alert9"};
    auto query = CompileQuery({.IncludePatterns = {"alert[0-9]"}});
    auto options = GetDefaultOptions();
    options.ChunkSize = 8_KB;

    for (auto codec : {EInputCodec::Uncompressed, EInputCodec::Zstd}) {
        SCOPED_TRACE(ToString(codec));
        if (codec == EInputCodec::Zstd) {
            WriteZstdInput(frames);
            auto reader = NIO::CreateSequentialZstdReader(InputPath());
            BuildIndexFile(reader.get(), options);
        } else {
            WriteInput(frames[0] + frames[1] + frames[2] + frames[3] + frames[4]);
            BuildIndexFile(options, /*frameSize*/ 4_KB);
        }

        auto path = InputPath();
        TFile file(path.c_str(), OpenExisting | RdOnly);
        std::array<i64, 2> inputBytesRead{};
        for (bool useIndex : {false, true}) {
            SCOPED_TRACE(useIndex);
            std::vector<i64> lineIndexes;
            auto session = query->CreateSession({
                .ComputeLineNumbers = true,
                .UseIndex = useIndex,
                .ReadThrottler = [&] (EReadSource source, TReadCallback readCallback) {
                    auto bytesRead = readCallback();
                    if (source == EReadSource::Input) {
                        inputBytesRead[useIndex] += bytesRead;
                    }
                },
                .LineConsumer = [&] (const TSearchLine& line) {
                    lineIndexes.push_back(line.LineIndex.value_or(-1));
                    return true;
                },
            });
            auto result = session->Search(file, path, {.Codec = codec});

            EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
            EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
            EXPECT_TRUE(result.Warnings.empty()) << ToString(result.Warnings);
            EXPECT_EQ(lineIndexes, (std::vector<i64>{512, 1025, 2050}));
        }
        EXPECT_GT(inputBytesRead[true], 0);
        EXPECT_GE(inputBytesRead[false], file.GetLength());
        EXPECT_LT(inputBytesRead[true], inputBytesRead[false]);
    }
}

TEST_P(TIndexBuilderTest, NumberedSearchReportsTruncatedZstdTail)
{
    auto path = InputPath();
    TFile file(path.c_str(), CreateAlways | RdWr);
    {
        TFileOutput output(file);
        TZstdCompress compressor(&output);
        std::mt19937 random(17);
        for (int index = 0; index < 10'000; ++index) {
            compressor.Write("ordinary log line " + std::to_string(random()) + "\n");
        }
        compressor.Finish();
        output.Finish();
    }
    auto reader = NIO::CreateSequentialZstdReader(path);
    BuildIndexFile(reader.get(), GetDefaultOptions());

    // Recreate the frame size recorded by legacy builders that accepted truncation.
    i64 truncatedSize = file.GetLength() - 1;
    file.Resize(truncatedSize);
    TFile indexFile(IndexPath().c_str(), OpenExisting | RdWr);
    TChunkIndexHeader chunkHeader;
    indexFile.Pload(&chunkHeader, sizeof(chunkHeader), /*offset*/ sizeof(TIndexFileHeader));
    ASSERT_EQ(chunkHeader.FrameCount, 1);
    indexFile.Pwrite(
        &truncatedSize,
        sizeof(truncatedSize),
        sizeof(TIndexFileHeader) + offsetof(TChunkIndexHeader, InputSize));
    indexFile.Pwrite(
        &truncatedSize,
        sizeof(truncatedSize),
        sizeof(TIndexFileHeader) + sizeof(TChunkIndexHeader) + 3 * chunkHeader.TrigramCount + offsetof(TFrameHeader, InputSize));

    auto session = CompileQuery({.IncludePatterns = {"needle"}})->CreateSession({
        .ComputeLineNumbers = true,
    });
    auto result = session->Search(file, path, {.Codec = EInputCodec::Zstd});

    EXPECT_FALSE(result.Complete);
    EXPECT_TRUE(result.Warnings.empty());
    ASSERT_FALSE(result.Error.IsOK());
    EXPECT_THAT(ToString(result.Error), ::testing::HasSubstr("Incomplete block"));
}

TEST_P(TIndexBuilderTest, MultipleBlocks)
{
    // A block only finishes after BlockSize + 64 KB of slack, so emit > 256 KB.
    std::string input;
    for (int i = 0; input.size() < 256_KB; ++i) {
        input += "block payload line " + std::to_string(i) + " marker" + std::to_string(i % 11) + "\n";
    }
    auto options = GetDefaultOptions();
    options.BlockSize = 1;
    ExpectMatchesReference(input, {"marker7"}, options);
    ExpectMatchesReference(input, {"payload"}, options);
}

TEST_P(TIndexBuilderTest, MultipleChunks)
{
    std::string input;
    for (int i = 0; input.size() < 512_KB; ++i) {
        input += "chunk row " + std::to_string(i) + " key" + std::to_string(i % 23) + "\n";
    }
    auto options = GetDefaultOptions();
    options.ChunkSize = 128_KB;
    ExpectMatchesReference(input, {"key19"}, options, /*frameSize*/ 4_KB);
    ExpectMatchesReference(input, {"chunk row 9000"}, options, /*frameSize*/ 4_KB);
}

TEST_P(TIndexBuilderTest, ChunkEndsAtMaxBlockCount)
{
    std::vector<std::string> frames(MaxBlocksPerChunk, "small frame\n");
    frames.front() = std::string(64_KB, 'a') + "\n" + std::string(64_KB, 'b') + "\nfirst frame tail\n";
    frames.back() = "last frame NEEDLE\n";

    WriteZstdInput(frames);
    auto options = GetDefaultOptions();
    options.BlockSize = 1;
    auto sequentialReader = NIO::CreateSequentialZstdReader(InputPath());
    BuildIndexFile(sequentialReader.get(), options);

    TFile indexFile(TString(IndexPath()), OpenExisting | RdOnly);
    TChunkIndexHeader chunkHeader;
    indexFile.Pload(&chunkHeader, /*len*/ sizeof(chunkHeader), /*offset*/ sizeof(TIndexFileHeader));
    EXPECT_EQ(chunkHeader.BlockCount, MaxBlocksPerChunk);

    EXPECT_EQ(Match({"NEEDLE"}, EInputCodec::Zstd), std::vector<std::string>{"last frame NEEDLE"});
}

TEST_P(TIndexBuilderTest, LongLinesAroundPrefetchThreshold)
{
    // The builder switches between scalar and pipelined trigram processing
    // around ~40 trigrams per line; cover lengths straddling the threshold.
    for (int length : {1, 2, 3, 38, 39, 40, 41, 48, 49, 100, 4096, 70000}) {
        std::string line(length, 'a');
        line += "NEEDLE";
        auto input = "prefix\n" + line + "\nsuffix\n";
        EXPECT_EQ(BuildAndMatch(input, {"NEEDLE"}), std::vector<std::string>{line}) << "length=" << length;
    }
}

TEST_P(TIndexBuilderTest, IndexSizeFactorTruncationStillCorrect)
{
    // A tiny IndexSizeFactor leaves most trigrams unindexed; the matcher must
    // fall back to scanning and still return exact results.
    std::string input;
    for (int i = 0; i < 300; ++i) {
        input += "log entry " + std::to_string(i) + " status=" + (i % 5 ? "ok" : "fail") + "\n";
    }
    auto options = GetDefaultOptions();
    options.IndexSizeFactor = 0.001;
    ExpectMatchesReference(input, {"status=fail"}, options);
    ExpectMatchesReference(input, {"entry 250"}, options);
}

TEST_P(TIndexBuilderTest, IndexHeaderSignature)
{
    WriteInput("some indexable content here\n");
    BuildIndexFile(GetDefaultOptions(), /*frameSize*/ 1_MB);
    TFile indexFile(TString(IndexPath()), OpenExisting | RdOnly);
    TIndexFileHeader header;
    indexFile.Load(&header, sizeof(header));
    EXPECT_EQ(header.Signature, GetIndexFormatSignature(GetParam()));
}

TEST_P(TIndexBuilderTest, BuildIsDeterministic)
{
    auto input = TStringBuf(
        "deterministic builds produce identical bytes\n"
        "deterministic builds produce identical bytes\n"
        "another line with some other tokens\n");

    auto build = [&] {
        WriteInput(input);
        BuildIndexFile(GetDefaultOptions(), /*frameSize*/ 64);
        return TUnbufferedFileInput(TString(IndexPath())).ReadAll();
    };

    auto first = build();
    auto second = build();
    EXPECT_EQ(first, second);
    EXPECT_FALSE(first.empty());
}

TEST_P(TIndexBuilderTest, UnknownSignatureFallsBackToScan)
{
    WriteInput("some indexable content here\n");
    BuildIndexFile(GetDefaultOptions(), /*frameSize*/ 1_MB);
    {
        TFile indexFile(TString(IndexPath()), OpenExisting | WrOnly);
        ui64 badSignature = 0;
        indexFile.Pwrite(&badSignature, sizeof(badSignature), /*offset*/ 0);
    }

    i64 matchCount = 0;
    auto session = CompileQuery({.IncludePatterns = {"content"}, .Literal = true})->CreateSession({
        .LineConsumer = [&] (const TSearchLine& line) {
            matchCount += line.Kind == ESearchLineKind::Match;
            return true;
        },
    });
    auto path = InputPath();
    auto result = session->Search(TFile(path.c_str(), OpenExisting | RdOnly), path);
    EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
    EXPECT_EQ(matchCount, 1);
    ASSERT_EQ(std::ssize(result.Warnings), 1);
    EXPECT_THAT(ToString(result.Warnings.front()), ::testing::HasSubstr("Invalid index file signature"));
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeRandomLog(ui32 seed)
{
    std::mt19937 rng(seed);
    static constexpr TStringBuf Alphabet = "abcdef .:=/"_sb;
    int lineCount = 5 + rng() % 80;
    std::string result;
    for (int i = 0; i < lineCount; ++i) {
        int length = rng() % 30;
        for (int j = 0; j < length; ++j) {
            result += Alphabet[rng() % Alphabet.size()];
        }
        result += '\n';
    }
    // Occasionally drop the trailing newline.
    if ((seed & 1) && !result.empty()) {
        result.pop_back();
    }
    return result;
}

std::vector<std::string> MakeRandomPatterns(ui32 seed, const std::string& log)
{
    std::mt19937 rng(seed * 2654435761u + 12345u);
    auto lines = SplitLines(log);
    std::vector<std::string> patterns;
    int patternCount = 1 + rng() % 2;
    for (int i = 0; i < patternCount; ++i) {
        // Bias towards substrings actually present in the corpus.
        if (!lines.empty() && rng() % 4 != 0) {
            const auto& line = lines[rng() % lines.size()];
            if (!line.empty()) {
                int start = rng() % line.size();
                int length = 1 + rng() % (line.size() - start);
                patterns.push_back(line.substr(start, length));
                continue;
            }
        }
        static constexpr auto Alphabet = "abcdefg"_sb;
        std::string pattern;
        int length = 1 + rng() % 4;
        for (int j = 0; j < length; ++j) {
            pattern += Alphabet[rng() % Alphabet.size()];
        }
        patterns.push_back(pattern);
    }
    return patterns;
}

TEST_P(TIndexBuilderTest, MatchesReferenceRandomized)
{
    for (ui32 seed = 1; seed <= 100; ++seed) {
        auto log = MakeRandomLog(seed);
        auto patterns = MakeRandomPatterns(seed, log);

        auto options = GetDefaultOptions();
        options.IndexSegmentSize = 256;
        // Exercise both the fully-indexed and the truncated/fallback paths.
        options.IndexSizeFactor = (seed % 3 == 0) ? 0.01 : 100.0;

        auto actual = BuildAndMatch(log, patterns, options, /*frameSize*/ 48);
        auto expected = GrepReference(log, patterns);

        EXPECT_EQ(actual, expected) << "seed=" << seed;
    }
}

INSTANTIATE_TEST_SUITE_P(
    Formats,
    TIndexBuilderTest,
    ::testing::Values(EIndexFormat::V2, EIndexFormat::V3));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIndex
