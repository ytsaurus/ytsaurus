#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object_detail.h>

#include <library/cpp/yt/memory/ref_tracked.h>

#include <library/cpp/yt/misc/property.h>

#include <string_view>

namespace NYT::NNodeTrackerServer {

////////////////////////////////////////////////////////////////////////////////

class TRack
    : public NObjectServer::TObject
    , public TRefTracked<TRack>
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);
    DEFINE_BYVAL_RW_PROPERTY(int, Index, -1);
    DEFINE_BYVAL_RW_PROPERTY(TDataCenterRawPtr, DataCenter);

public:
    using TObject::TObject;

    std::string_view GetNameView() const Y_LIFETIME_BOUND;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

private:
    PHOENIX_DECLARE_TYPE(TRack, 0x75c4ba4a);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TRack);
};

DEFINE_MASTER_OBJECT_TYPE(TRack)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerServer
