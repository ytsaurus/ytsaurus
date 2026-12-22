#pragma once

#include "public.h"

#include "config.h"
#include "medium_base.h"

#include <library/cpp/yt/misc/property.h>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

/// Represents a storage type (e.g. HDD, SSD, RAM).
class TDomesticMedium
    : public TMedium
{
public:
    DEFINE_BYVAL_RW_PROPERTY(bool, Transient, false);

    // TODO(savrus): Switch to BYVAL when generic property getter will return reference.
    DEFINE_BYREF_RW_PROPERTY(TDomesticMediumConfigPtr, Config, New<TDomesticMediumConfig>());

    DEFINE_BYREF_RW_PROPERTY(std::optional<std::vector<std::string>>, DiskFamilyWhitelist);

public:
    using TMedium::TMedium;

    bool IsDomestic() const override;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TDomesticMedium, 0x2e81d6a4);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TDomesticMedium);
};

DEFINE_MASTER_OBJECT_TYPE(TDomesticMedium)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
