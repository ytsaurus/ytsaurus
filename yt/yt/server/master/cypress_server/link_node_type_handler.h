#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ELinkType,
    ((Cypress) (0))
    ((Sequoia) (1))
    ((User) (2))
);

INodeTypeHandlerPtr CreateLinkNodeTypeHandler(NCellMaster::TBootstrap* bootstrap, ELinkType type);

//! Only the primary root shard and portal shards contribute Cypress links to Sequoia.
bool ShouldMirrorCypressLink(NCellMaster::TBootstrap* bootstrap, const TLinkNode* node);

//! Requires a mutation context and immutable Sequoia properties initialized.
void EnqueueCypressLinkResolveRows(NCellMaster::TBootstrap* bootstrap, TLinkNode* node);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
