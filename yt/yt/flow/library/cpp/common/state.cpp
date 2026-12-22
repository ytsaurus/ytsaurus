#include "state.h"

#include <yt/yt/core/yson/consumer.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void ValidateStateName(const TStateName& name)
{
    const auto value = name.Underlying();
    if (value.empty()) {
        THROW_ERROR_EXCEPTION("State name is empty")
            .With("name", name);
    }
    if (value == "/") {
        THROW_ERROR_EXCEPTION("State name is root")
            .With("name", name);
    }
    if (value.back() == '/') {
        THROW_ERROR_EXCEPTION("State name ends with '/'")
            .With("name", name);
    }
    if (value.front() != '/') {
        THROW_ERROR_EXCEPTION("State name does not start with '/'")
            .With("name", name);
    }
    if (auto position = value.find("//"); position != std::string_view::npos) {
        THROW_ERROR_EXCEPTION("State name contains two adjacent '/'")
            .With("name", name)
            .With("position", position);
    }
}

TStateName CanonicalizeStateName(const TStateName& name)
{
    const auto value = name.Underlying();
    if (value.starts_with('/')) {
        ValidateStateName(name);
        return name;
    }

    return ExtendStateNamePrefix({}, value);
}

TStateName ExtendStateNamePrefix(const TStateName& prefix, TStringBuf segment)
{
    auto prefixValue = prefix.Underlying();
    std::string result;
    result.reserve(prefixValue.size() + segment.size() + 1);
    result.append(prefixValue);
    if (!segment.StartsWith('/')) {
        result.push_back('/');
    }
    result.append(segment.data(), segment.size());
    TStateName name(result);
    ValidateStateName(name);
    return name;
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(NYson::IYsonConsumer* consumer, const TNullState& /*state*/)
{
    consumer->OnEntity();
}

void Deserialize(TNullState& /*state*/, NYson::TYsonPullParserCursor* cursor)
{
    cursor->SkipComplexValue();
}

////////////////////////////////////////////////////////////////////////////////

void IStateHolder::AdvanceTimestamp(TSystemTimestamp timestamp)
{
    if (timestamp > GetTimestamp()) {
        SetTimestamp(timestamp);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
