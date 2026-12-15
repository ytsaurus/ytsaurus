#pragma once

#include "node_detail.h"
#include "node_proxy_detail.h"

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

class TScionNode
    : public TSequoiaMapNode
{
public:
    using TSequoiaMapNode::TSequoiaMapNode;

    DEFINE_BYVAL_RW_PROPERTY(NObjectClient::TObjectId, RootstockId);

    DEFINE_BYREF_RW_PROPERTY(std::optional<TPersistentAttributes>, EffectiveInheritableAttributes);
    DEFINE_BYREF_RW_PROPERTY(std::optional<NYPath::TYPath>, EffectiveAnnotationPath);

    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccessControlDescriptor, DirectAcd);

public:
    explicit TScionNode(TVersionedNodeId nodeId);

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TScionNode, 0xee803894);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TScionNode);
};

DEFINE_MASTER_OBJECT_TYPE(TScionNode)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
