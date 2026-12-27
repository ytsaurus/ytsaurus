#include "data_center.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NNodeTrackerServer {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

std::string_view TDataCenter::GetNameView() const
{
    return Name_;
}

std::string TDataCenter::GetLowercaseObjectName() const
{
    return Format("data center %Qv", GetName());
}

std::string TDataCenter::GetCapitalizedObjectName() const
{
    return Format("Data center %Qv", GetName());
}

TYPath TDataCenter::GetObjectPath() const
{
    return Format("//sys/data_centers/%v", NYPath::ToYPathLiteral(GetName()));
}

void TDataCenter::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TObject>();

    PHOENIX_REGISTER_FIELD(1, Name_);
}

PHOENIX_DEFINE_TYPE(TDataCenter);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TDataCenter);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerServer
