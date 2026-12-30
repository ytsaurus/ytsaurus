#include "master.h"
#include "object.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NObjectServer {

////////////////////////////////////////////////////////////////////////////////

void TMasterObject::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TObject>();
}

std::string TMasterObject::GetLowercaseObjectName() const
{
    return "master";
}

std::string TMasterObject::GetCapitalizedObjectName() const
{
    return "Master";
}

PHOENIX_DEFINE_TYPE(TMasterObject);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TMasterObject);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
