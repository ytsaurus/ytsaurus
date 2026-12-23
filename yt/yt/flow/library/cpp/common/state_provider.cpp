#include "state_provider.h"

#include "external_state_manager.h"

#include <yt/yt/core/misc/error.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void IMutableStateKeyProvider::EraseKeyState(const TKey& key)
{
    THROW_ERROR_EXCEPTION("Erasing a key state without loading it is not supported by this store")
        .With("key", key);
}

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

void ValidateExternalStateClass(const IMutableStateKeyProvider* provider, const std::type_info& expectedStateType)
{
    if (const auto* manager = dynamic_cast<const IExternalStateManager*>(provider)) {
        manager->ValidateStateClass(expectedStateType);
    }
}

void ValidateExternalStateClass(const IJoinedStateKeyProvider* provider, const std::type_info& expectedStateType)
{
    if (const auto* joiner = dynamic_cast<const IExternalStateJoiner*>(provider)) {
        joiner->ValidateStateClass(expectedStateType);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
