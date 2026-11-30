#pragma once

#include "gossip_value.h"

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

template <class TValue>
void InitializeGossipValue(TGossipValue<TValue>* gossipValue, TBootstrap* bootstrap);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster

#define GOSSIP_VALUE_HELPERS_INL_H_
#include "gossip_value_helpers-inl.h"
#undef GOSSIP_VALUE_HELPERS_INL_H_
