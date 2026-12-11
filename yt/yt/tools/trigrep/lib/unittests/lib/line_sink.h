#pragma once

#include <yt/yt/tools/trigrep/lib/search.h>

#include <util/generic/strbuf.h>

#include <ostream>
#include <string>
#include <vector>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

struct ILineSink
{
    virtual ~ILineSink() = default;

    virtual void WriteLine(TStringBuf line, bool separated) = 0;
};

struct TWrite
{
    std::string Line;
    bool Separated = false;

    bool operator==(const TWrite& other) const = default;
};

void PrintTo(const TWrite& write, std::ostream* stream);

class TRecordingSink
    : public ILineSink
{
public:
    std::vector<TWrite> Writes;
    i64 MatchCount = 0;

    void WriteLine(TStringBuf line, bool separated) final;
    TLineConsumer GetLineConsumer();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
