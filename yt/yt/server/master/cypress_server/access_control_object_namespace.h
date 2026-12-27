#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/security_server/acl.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

class TAccessControlObjectNamespace
    : public NObjectServer::TObject
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);
    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccessControlDescriptor, Acd);
    using TMembers = THashMap<std::string, TAccessControlObject*>;
    DEFINE_BYREF_RW_PROPERTY(TMembers, Members);

public:
    explicit TAccessControlObjectNamespace(TAccessControlObjectNamespaceId id);

    TAccessControlObject* FindMember(const std::string& memberName) const;

    void RegisterMember(TAccessControlObject* member);
    void UnregisterMember(TAccessControlObject* member);

private:
    PHOENIX_DECLARE_TYPE(TAccessControlObjectNamespace, 0x892ffb80);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TAccessControlObjectNamespace);
};

DEFINE_MASTER_OBJECT_TYPE(TAccessControlObjectNamespace)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
