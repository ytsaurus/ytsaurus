#include <yt/yt/tools/trigrep/lib/index/index_builder.h>

#include <yt/yt/tools/trigrep/lib/io/uncompressed_reader.h>
#include <yt/yt/tools/trigrep/lib/io/zstd_reader.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/library/log_parser/codec.h>

#include <yt/yt/library/program/program.h>

#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/fs.h>

#include <library/cpp/yt/system/exit.h>

#include <util/stream/file.h>

#include <util/system/file.h>
#include <util/system/tempfile.h>

#include <unistd.h>

namespace NYT::NTrigrep {

using namespace NLogParser;
using namespace NTrigrep::NIndex;
using namespace NTrigrep::NIO;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsStdoutTerminal()
{
    return isatty(fileno(stdout));
}

DEFINE_ENUM(EHighlighting,
    ((Reset)              ( 0))
    ((Bold)               ( 1))
    ((RedForeground)      (31))
    ((GreenForeground)    (32))
    ((MagentaForeground)  (35))
    ((CyanForeground)     (36))
);

static constexpr auto ResetHighlightings = std::array{EHighlighting::Reset};

struct IHighlighter
{
    virtual ~IHighlighter() = default;

    virtual void Highlight(TRange<EHighlighting> highlightings) = 0;
};

class TAnsiHighlighter
    : public IHighlighter
{
public:
    ~TAnsiHighlighter() = default;

    void Highlight(TRange<EHighlighting> highlightings) final
    {
        std::string ansi = "\033[";
        ansi.reserve(16);
        for (int index = 0; index < std::ssize(highlightings); ++index) {
            if (index > 0) {
                ansi += ";";
            }
            ansi += std::to_string(ToUnderlying(highlightings[index]));
        }
        ansi += "m";
        Cout << ansi;
    }
};

class TNullHighlighter
    : public IHighlighter
{
public:
    ~TNullHighlighter() = default;

    void Highlight(TRange<EHighlighting> /*highlightings*/) final
    { }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TProgram
    : public NYT::TProgram
{
public:
    TProgram()
    {
        Opts_.SetTitle("trigrep: TRIGRam-Empowered Pattern matcher and indexer");
        Opts_.SetCmdLineDescr(
            "[OPTIONS] PATTERN FILE... | [OPTIONS] -e PATTERN [-e PATTERN]... FILE... | --build-index [OPTIONS] FILE");

        Opts_
            .AddLongOption(
                "build-index",
                "Build index file")
            .AddShortName('b')
            .StoreTrue(&BuildIndexFlag_);
        Opts_
            .AddLongOption(
                "frame-size",
                Format("Frame size estimate in MB (for uncompressed input only; defaults to %v)", DefaultUncompressedFrameSize / 1_MBs))
            .StoreResult(&FrameSizeMB_);
        Opts_
            .AddLongOption(
                "chunk-size",
                Format("Chunk size estimate in MB (defaults to %v)", DefaultChunkSize / 1_MBs))
            .StoreResult(&ChunkSizeMB_);
        Opts_
            .AddLongOption(
                "block-size",
                Format("Block size estimate in MB (defaults to %v)", DefaultBlockSize / 1_MBs))
            .StoreResult(&BlockSizeMB_);
        Opts_
            .AddLongOption(
                "index-segment-size",
                Format("Index segment size in KB (defaults to %v)", DefaultIndexSegmentSize / 1_KBs))
            .StoreResult(&IndexSegmentSizeKB_);
        Opts_
            .AddLongOption(
                "index-size-factor",
                Format("Index size estimate relative to the input size (defaults to %v)", DefaultIndexSizeFactor))
            .StoreResult(&IndexSizeFactor_);
        Opts_
            .AddLongOption(
                "format",
                Format("Posting-list format to write (supported options are: v2, v3; defaults to %lv)",
                    DefaultIndexFormat))
            .StoreMappedResultT<TStringBuf>(&Format_, &ParseEnumArgMapper<EIndexFormat>);
        Opts_
            .AddLongOption(
                "line-number",
                "Print line number with output lines")
            .AddShortName('n')
            .StoreTrue(&PrintLineNumbersFlag_);
        Opts_
            .AddLongOption(
                "codec",
                "Input compression codec (uncompressed, zstd, gzip)")
            .StoreMappedResultT<TStringBuf>(&Codec_, &ParseEnumArgMapper<EInputCodec>);
        Opts_
            .AddLongOption("no-fast-zstd-decoder", "Use libzstd to verify Zstd frame checksums")
            .StoreFalse(&UseFastZstdDecoder_);
        Opts_
            .AddLongOption(
                "no-terminal",
                "Suppress terminal features (e.g. highlighting and progress reporting)")
            .StoreTrue(&NoTerminalFlag_);
        Opts_
            .AddLongOption(
                "literal",
                "Match literal strings instead of RE2 regular expressions")
            .AddShortName('F')
            .StoreTrue(&LiteralFlag_);
        Opts_
            .AddLongOption("regexp", "Specify a search pattern (repeatable)")
            .AddShortName('e')
            .AppendTo(&Patterns_);

        Opts_.SetFreeArgsMin(0);
        Opts_.SetFreeArgsMax(NLastGetopt::TOpts::UNLIMITED_ARGS);
    }

private:
    bool BuildIndexFlag_ = false;
    i64 FrameSizeMB_ = DefaultUncompressedFrameSize / 1_MBs;
    i64 ChunkSizeMB_ = DefaultChunkSize / 1_MBs;
    i64 BlockSizeMB_ = DefaultBlockSize / 1_MBs;
    i64 IndexSegmentSizeKB_ = DefaultIndexSegmentSize / 1_KBs;
    double IndexSizeFactor_ = DefaultIndexSizeFactor;
    EIndexFormat Format_ = DefaultIndexFormat;
    bool PrintLineNumbersFlag_ = false;
    std::optional<EInputCodec> Codec_;
    bool UseFastZstdDecoder_ = true;
    bool NoTerminalFlag_ = false;
    bool LiteralFlag_ = false;
    std::vector<std::string> Patterns_;

    void DoRun() override
    {
        Configure();

        const auto& parseResult = GetOptsParseResult();
        if (parseResult.GetFreeArgCount() == 0) {
            parseResult.PrintUsage();
            Exit(EProcessExitCode::ArgumentsError);
        }

        if (BuildIndexFlag_) {
            BuildIndex();
        } else {
            Search();
        }
    }

    void Configure()
    {
        NoTerminalFlag_ |= !IsStdoutTerminal();

        if (NLogging::TLogManager::Get()->IsConfiguredFromEnv()) {
            // Disable terminal features when logging is configured.
            NoTerminalFlag_ = true;
        } else {
            // Log warnings to stderr unless explicitly configured.
            NLogging::TLogManager::Get()->Configure(
                NLogging::TLogManagerConfig::CreateStderrLogger(NLogging::ELogLevel::Warning));
        }
    }

    EInputCodec GetIndexInputCodec(const std::string& path)
    {
        if (Codec_) {
            return *Codec_;
        }
        return DetectInputCodec(path);
    }

    std::unique_ptr<ISequentialReader> CreateSequentialReader(
        const std::string& path,
        EInputCodec codec)
    {
        switch (codec) {
            case EInputCodec::Uncompressed:
                return CreateSequentialUncompressedReader(path, FrameSizeMB_ * 1_MBs);

            case EInputCodec::Zstd:
                return CreateSequentialZstdReader(path);

            case EInputCodec::Gzip:
                THROW_ERROR_EXCEPTION("Cannot build an index for gzip input");
        }
        YT_ABORT();
    }

    void WriteProgressLine(TStringBuf message)
    {
        if (NoTerminalFlag_) {
            return;
        }
        Cout << "\r" << message;
        Cout.Flush();
    }

    void ClearProgressLine()
    {
        WriteProgressLine(std::string(64, ' '));
        WriteProgressLine("");
    }

    class TIndexBuilderCallbacks
        : public IIndexBuilderCallbacks
    {
    public:
        explicit TIndexBuilderCallbacks(TProgram* program)
            : Program_(program)
        { }

        void OnProgress(i64 bytesIndexed, i64 bytesTotal) final
        {
            if (bytesTotal == 0) {
                return;
            }

            Program_->WriteProgressLine(Format("Building index: %v%% done...", bytesIndexed * 100 / bytesTotal));
        }

    private:
        TProgram* const Program_;
    };

    void BuildIndex()
    {
        const auto& parseResult = GetOptsParseResult();
        if (!Patterns_.empty()) {
            THROW_ERROR_EXCEPTION("Cannot use --regexp with --build-index");
        }
        if (parseResult.GetFreeArgCount() != 1) {
            THROW_ERROR_EXCEPTION("Must specify exactly one free argument, i.e. the input file path");
        }

        auto inputPath = parseResult.GetFreeArgs()[0];
        auto codec = GetIndexInputCodec(inputPath);
        auto reader = CreateSequentialReader(inputPath, codec);

        TBuildIndexOptions options{
            .ChunkSize = ChunkSizeMB_ * 1_MBs,
            .BlockSize = BlockSizeMB_ * 1_MBs,
            .IndexSegmentSize = IndexSegmentSizeKB_ * 1_KBs,
            .IndexSizeFactor = IndexSizeFactor_,
            .Format = Format_,
        };
        TIndexBuilderCallbacks callbacks(this);
        auto finallyGuard = Finally([this] { ClearProgressLine(); });

        auto indexPath = inputPath + DefaultIndexExtension;
        auto tempIndexPath = indexPath + std::string(NFS::TempFileSuffix);
        TTempFile tempIndex{TString(tempIndexPath)};
        {
            TFileOutput output{TString(tempIndexPath)};
            NTrigrep::NIndex::BuildIndex(reader.get(), &output, options, &callbacks);
            output.Finish();
        }
        NFS::Rename(tempIndexPath, indexPath);
    }

    class TMatchPrinter
    {
    public:
        explicit TMatchPrinter(bool noTerminal)
            : Highlighter_(noTerminal
                ? std::unique_ptr<IHighlighter>(std::make_unique<TNullHighlighter>())
                : std::unique_ptr<IHighlighter>(std::make_unique<TAnsiHighlighter>()))
        { }

        void Print(const TSearchLine& line, TStringBuf path)
        {
            if (!path.empty()) {
                Highlighter_->Highlight(FileNameHighlightings);
                Cout << path;
                PrintSeparator();
            }
            if (line.LineIndex) {
                Highlighter_->Highlight(LineNumberHighlightings);
                Cout << *line.LineIndex + 1;
                PrintSeparator();
            }

            i64 position = 0;
            for (const auto& range : line.MatchRanges) {
                Cout << line.Text.substr(position, range.Begin - position);
                Highlighter_->Highlight(MatchHighlightings);
                Cout << line.Text.substr(range.Begin, range.End - range.Begin);
                Highlighter_->Highlight(ResetHighlightings);
                position = range.End;
            }
            Cout << line.Text.substr(position);
            Cout.Flush();
        }

    private:
        const std::unique_ptr<IHighlighter> Highlighter_;

        static constexpr auto FileNameHighlightings = std::array{EHighlighting::MagentaForeground};
        static constexpr auto SeparatorHighlightings = std::array{EHighlighting::CyanForeground};
        static constexpr auto LineNumberHighlightings = std::array{EHighlighting::GreenForeground};
        static constexpr auto MatchHighlightings = std::array{EHighlighting::Bold, EHighlighting::RedForeground};

        void PrintSeparator()
        {
            Highlighter_->Highlight(SeparatorHighlightings);
            Cout << ":";
            Highlighter_->Highlight(ResetHighlightings);
        }
    };

    void Search()
    {
        const auto& parseResult = GetOptsParseResult();
        auto freeArgs = parseResult.GetFreeArgs();
        auto patterns = std::move(Patterns_);
        int firstInput = patterns.empty() ? 1 : 0;
        if (std::ssize(freeArgs) <= firstInput) {
            THROW_ERROR_EXCEPTION("Must specify at least one search pattern and input file");
        }
        if (patterns.empty()) {
            patterns.emplace_back(freeArgs[0]);
        }

        auto query = CompileQuery({
            .IncludePatterns = std::move(patterns),
            .Literal = LiteralFlag_,
        });
        TMatchPrinter printer(NoTerminalFlag_);
        bool printPath = std::ssize(freeArgs) - firstInput > 1;
        std::vector<TError> errors;
        for (int index = firstInput; index < std::ssize(freeArgs); ++index) {
            const auto& path = freeArgs[index];
            TError error;
            try {
                auto session = query->CreateSession({
                    .ComputeLineNumbers = PrintLineNumbersFlag_,
                    .ComputeMatchRanges = !NoTerminalFlag_,
                    .UseFastZstdDecoder = UseFastZstdDecoder_,
                    .LineConsumer = [&] (const TSearchLine& line) {
                        printer.Print(line, printPath ? TStringBuf(path) : TStringBuf());
                        return true;
                    },
                });
                auto result = session->Search(TFile(path.c_str(), OpenExisting | RdOnly | CloseOnExec), path, {.Codec = Codec_});
                for (const auto& warning : result.Warnings) {
                    Cerr << path << ": " << ToString(warning) << Endl;
                }
                error = std::move(result.Error);
            } catch (const std::exception& ex) {
                error = TError(ex);
            }
            if (!error.IsOK()) {
                errors.push_back(TError("Cannot search %v", path).With(std::move(error)));
            }
        }
        if (!errors.empty()) {
            THROW_ERROR_EXCEPTION(EErrorCode::SearchFailed, "Search failed")
                .With(std::move(errors));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep

int main(int argc, const char** argv)
{
    return NYT::NTrigrep::TProgram().Run(argc, argv);
}
