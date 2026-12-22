#ifndef GOSSIP_VALUE_HELPERS_INL_H_
#error "Direct inclusion of this file is not allowed, include gossip_value_helpers.h"
// For the sake of sane code completion.
#include "gossip_value_helpers.h"
#endif

#include "bootstrap.h"
#include "config.h"
#include "config_manager.h"

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

template <class TValue>
void InitializeGossipValue(TGossipValue<TValue>* gossipValue, TBootstrap* bootstrap)
{
    gossipValue->Initialize(
        bootstrap->GetCellTag(),
        bootstrap->GetPrimaryCellTag(),
        bootstrap->GetSecondaryCellTags(),
        bootstrap->GetConfigManager()->GetConfig()->MulticellManager->Testing->AllowMasterCellRemoval);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster
