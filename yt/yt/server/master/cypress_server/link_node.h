#pragma once

#include "node.h"

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/server/master/cell_master/public.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

class TLinkNode
    : public TCypressNode
{
public:
    //! For UserLink nodes, stores the fallback if the user's @user_links map has no nonempty override.
    DEFINE_BYVAL_RW_PROPERTY(NYPath::TYPath, TargetPath);
    //! UserLink selector, fixed at creation. Empty for ordinary links.
    DEFINE_BYVAL_RW_PROPERTY(std::string, UserLinks);

public:
    using TCypressNode::TCypressNode;

    NYTree::ENodeType GetNodeType() const override;

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TLinkNode, 0x3db6051b);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TLinkNode);
};

DEFINE_MASTER_OBJECT_TYPE(TLinkNode)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
