#pragma once

#include "private.h"

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/security_server/acl.h>

#include <library/cpp/yt/memory/ref_tracked.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

// Represents a storage type which is either subset of disks in YT
// or external storage system.
class TMedium
    : public NObjectServer::TObject
    , public TRefTracked<TMedium>
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);
    DEFINE_BYVAL_RW_PROPERTY(int, Index, -1);
    DEFINE_BYVAL_RW_PROPERTY(int, Priority, MediumDefaultPriority);

    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccessControlDescriptor, Acd);

public:
    explicit TMedium(TMediumId id);

    virtual bool IsDomestic() const = 0;
    bool IsOffshore() const;

    TDomesticMedium* AsDomestic();
    const TDomesticMedium* AsDomestic() const;

private:
    PHOENIX_DECLARE_VIRTUAL_TYPE(TMedium, 0x7c3a5f12);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TMedium);
};

DEFINE_MASTER_OBJECT_TYPE(TMedium)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
