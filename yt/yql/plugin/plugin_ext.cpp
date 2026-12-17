#include "plugin.h"

namespace NYT::NYqlPlugin {

////////////////////////////////////////////////////////////////////////////////

bool TUserContext::IsExternal() const
{
    return false;
}

bool TUserContext::IsAgent() const
{
    return false;
}

std::optional<TString> TUserContext::GetAgentOwner() const
{
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin
