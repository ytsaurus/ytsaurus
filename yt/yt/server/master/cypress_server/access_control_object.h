#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/security_server/acl.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

class TAccessControlObject
    : public NObjectServer::TObject
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);
    DEFINE_BYREF_RW_PROPERTY(TAccessControlObjectNamespacePtr, Namespace);
    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccessControlDescriptor, Acd);
    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccessControlDescriptor, PrincipalAcd);

    explicit TAccessControlObject(TAccessControlObjectId id);

private:
    PHOENIX_DECLARE_TYPE(TAccessControlObject, 0x8481ab79);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TAccessControlObject);
};

DEFINE_MASTER_OBJECT_TYPE(TAccessControlObject)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
