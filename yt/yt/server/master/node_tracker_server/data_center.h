#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object_detail.h>

#include <library/cpp/yt/memory/ref_tracked.h>

#include <library/cpp/yt/misc/property.h>

#include <string_view>

namespace NYT::NNodeTrackerServer {

////////////////////////////////////////////////////////////////////////////////

class TDataCenter
    : public NObjectServer::TObject
    , public TRefTracked<TDataCenter>
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);

public:
    using TObject::TObject;

    std::string_view GetNameView() const Y_LIFETIME_BOUND;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

private:
    PHOENIX_DECLARE_TYPE(TDataCenter, 0x774b2785);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TDataCenter);
};

DEFINE_MASTER_OBJECT_TYPE(TDataCenter)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerServer
