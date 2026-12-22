#pragma once

#include <yt/yt/library/log_parser/range_decoder.h>

#include <util/datetime/base.h>

#include <util/generic/size_literals.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <util/stream/output.h>

#include <util/system/file.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace NYT::NLogSlice {

////////////////////////////////////////////////////////////////////////////////

//! Parses a CLI codec name. "auto" selects filename detection.
std::optional<NLogParser::EInputCodec> ParseCompressionCodec(TStringBuf name);

////////////////////////////////////////////////////////////////////////////////

//! Sliced lines are cut to this length.
constexpr i64 MaxLineLength = 16_MB;

using TDecodeOptions = NLogParser::TDecodeOptions;

//! A pluggable engine that extracts the lines of a log file within a time window.
struct ILogSliceEngine
{
    virtual ~ILogSliceEngine() = default;

    //! Writes every plain-text log line whose timestamp lies within the inclusive
    //! window [from, to] to [output]. The file is searched and decoded from
    //! [seekMargin] before [from] to [seekMargin] after [to], so lines written out
    //! of order by up to [seekMargin] are found too. Lines are cut to 16 MiB; a line
    //! whose timestamp falls past the cut (a long JSON record) is dropped. Writes
    //! nothing if FindRange returns null.
    virtual void Slice(const TFile& file, TInstant from, TInstant to, TDuration seekMargin, IOutputStream& output) = 0;

    //! Returns the byte range [first, second) of [file] that Slice decodes for the
    //! window [from, to] and [seekMargin]. It starts at a block boundary; second is
    //! never less than first. Returns null if neither the head nor the tail of a
    //! nonempty file has a timestamped line, as in a log of a format we cannot parse.
    virtual std::optional<std::pair<i64, i64>> FindRange(const TFile& file, TInstant from, TInstant to, TDuration seekMargin) = 0;

    //! Decodes the byte range [start, end) of [file] and passes the decoded text to
    //! |textConsumer| in order, in chunks of any size; a chunk is valid only during the call.
    //! With tail recovery enabled, a decode error ends the text after the last decodable byte.
    void Decode(
        const TFile& file,
        i64 start,
        i64 end,
        const std::function<void(TStringBuf)>& textConsumer,
        const TDecodeOptions& options = {});

    //! Decoding ends when |textConsumer| returns false.
    virtual void DecodeWhile(
        const TFile& file,
        i64 start,
        i64 end,
        const std::function<bool(TStringBuf)>& textConsumer,
        const TDecodeOptions& options = {}) = 0;

    //! Returns the timestamps of the first and last timestamped log lines of [file],
    //! or null if the file is empty or no line near its start or end has a timestamp.
    virtual std::optional<std::pair<TInstant, TInstant>> GetTimeRange(const TFile& file) = 0;

    //! Returns the first timestamp of GetTimeRange without looking for the last one.
    virtual std::optional<TInstant> FindFirstTime(const TFile& file) = 0;
};

using ILogSliceEnginePtr = std::unique_ptr<ILogSliceEngine>;

//! If |codec| is unset, detects it from |fileName|.
ILogSliceEnginePtr CreateLogSliceEngine(
    TStringBuf fileName,
    std::optional<NLogParser::EInputCodec> codec = {});

////////////////////////////////////////////////////////////////////////////////

//! Splits a single command-line string into argv-style tokens, honoring single
//! and double quotes (so a multi-word grep pattern can be passed as one -g value)
//! and backslash escapes. Throws on an unbalanced quote.
std::vector<std::string> SplitCommandLine(TStringBuf line);

//! Runs the system `grep` with [grepArgs], streaming the producer's output through
//! grep's stdin and grep's stdout into [output]. The slice is never materialized in
//! memory: |inputProducer| is invoked with grep's stdin as it writes, while grep's matches
//! are pumped to [output] concurrently. An empty result (grep exit code 1, "no
//! match") is fine; a genuine grep failure (exit code >= 2, or a launch failure)
//! throws.
void FilterWithGrep(
    const std::vector<std::string>& grepArgs,
    const std::function<void(IOutputStream&)>& inputProducer,
    IOutputStream& output);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogSlice
