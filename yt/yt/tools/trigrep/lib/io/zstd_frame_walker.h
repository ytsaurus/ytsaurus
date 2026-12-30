#pragma once

#include <yt/yt/tools/trigrep/lib/search.h>

#include <util/generic/size_literals.h>
#include <util/generic/strbuf.h>

#include <util/system/file.h>

#include <optional>
#include <string>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

constexpr i64 MaxZstdFrameContentSize = 8_MB;
constexpr i64 ZstdFrameWalkWindowSize = 8_MB;
constexpr i64 ReadAheadSize = 128_MB;

struct TZstdFrame
{
    i64 Offset = 0;
    i64 Size = 0;
    i64 ContentSize = 0;

    bool operator==(const TZstdFrame& other) const = default;
};

std::optional<i64> FindZstdFrameContentSize(TStringBuf bytes);

class TZstdFrameWalker
{
public:
    TZstdFrameWalker(
        TFile file,
        i64 start,
        i64 end,
        i64 windowSize = ZstdFrameWalkWindowSize,
        TReadThrottler readThrottler = {},
        TStopChecker stopChecker = {});

    std::optional<TZstdFrame> Next();
    i64 GetOffset() const;

private:
    const TFile File_;
    const i64 End_;
    const i64 WindowSize_;
    const TReadThrottler ReadThrottler_;
    const TStopChecker StopChecker_;

    i64 Offset_;
    std::string Window_;
    i64 WindowOffset_;
    i64 LastRefillOffset_ = -1;

    i64 AdvisedEnd_ = 0;

    TStringBuf GetAvailableBytes() const;
    void Refill();
    void ReadAhead();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
