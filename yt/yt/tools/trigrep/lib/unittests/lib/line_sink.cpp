#include "line_sink.h"

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

void PrintTo(const TWrite& write, std::ostream* stream)
{
    *stream << (write.Separated ? "--|" : "") << write.Line.substr(0, 200);
}

void TRecordingSink::WriteLine(TStringBuf line, bool separated)
{
    Writes.push_back({.Line = std::string(line), .Separated = separated});
}

TLineConsumer TRecordingSink::GetLineConsumer()
{
    return [this] (const TSearchLine& line) {
        WriteLine(line.Text, line.StartsNewGroup && !Writes.empty());
        MatchCount += line.Kind == ESearchLineKind::Match;
        return true;
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
