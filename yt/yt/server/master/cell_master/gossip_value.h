#pragma once

#include "public.h"

#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_decl.h>

#include <util/generic/hash.h>

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

template <class TValue>
class TGossipValue
{
public:
    using TMulticellValue = THashMap<NObjectClient::TCellTag, TValue>;
    DEFINE_BYREF_RW_PROPERTY(TValue, Cluster);
    DEFINE_BYREF_RW_PROPERTY(TMulticellValue, Multicell);
    DEFINE_BYVAL_RW_PROPERTY(TValue*, LocalPtr);
    DECLARE_BYREF_RW_PROPERTY(TValue, Local);

public:
    TGossipValue();

    TValue* Remote(NObjectClient::TCellTag cellTag);
    void Initialize(
        NObjectClient::TCellTag cellTag,
        NObjectClient::TCellTag primaryCellTag,
        const NObjectClient::TCellTagSet& secondaryCellTags,
        bool allowMasterCellRemoval);

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TEMPLATE_TYPE(TGossipValue, 0xebb9de9d);
};

template <class TValue>
void Serialize(const TGossipValue<TValue>& value, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster

#define GOSSIP_VALUE_INL_H_
#include "gossip_value-inl.h"
#undef GOSSIP_VALUE_INL_H_
