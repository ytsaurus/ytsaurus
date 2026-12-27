#pragma once

#include "node_detail.h"

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/server/master/cell_master/public.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

class TDocumentNode
    : public TCypressNode
{
public:
    DEFINE_BYVAL_RW_PROPERTY(NYTree::INodePtr, Value);

public:
    using TCypressNode::TCypressNode;
    explicit TDocumentNode(TVersionedNodeId id);

    NYTree::ENodeType GetNodeType() const override;

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TDocumentNode, 0xc9cced8c);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TDocumentNode);
};

DEFINE_MASTER_OBJECT_TYPE(TDocumentNode)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
