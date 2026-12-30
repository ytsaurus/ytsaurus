#include "hunk_tablet.h"

#include <yt/yt/server/master/chunk_server/chunk_list.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NTabletServer {

////////////////////////////////////////////////////////////////////////////////

void THunkTablet::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TTabletBase>();
}

std::string THunkTablet::GetLowercaseObjectName() const
{
    return Format("hunk tablet %v", GetId());
}

std::string THunkTablet::GetCapitalizedObjectName() const
{
    return Format("Hunk tablet %v", GetId());
}

TTabletStatistics THunkTablet::GetTabletStatistics(bool /*fromAuxiliaryCell*/) const
{
    // TODO(akozhikhov): We cannot account chunk statistics here as they depend on whether
    // each chunk is sealed which is racy with regard to tablet manager logic.
    TTabletStatistics tabletStatistics;
    tabletStatistics.TabletCount = 1;
    return tabletStatistics;
}

void THunkTablet::ValidateReshard() const
{
    TBase::ValidateReshard();

    YT_VERIFY(!GetHunkChunkList());

    auto* chunkList = GetChunkList();
    if (!chunkList->Children().empty()) {
        THROW_ERROR_EXCEPTION("Non-empty hunk tablet %v cannot participate in reshard",
            chunkList->GetId());
    }
}

PHOENIX_DEFINE_TYPE(THunkTablet);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(THunkTablet);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
