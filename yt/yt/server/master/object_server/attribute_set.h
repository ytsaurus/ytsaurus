#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/core/phoenix/type_decl.h>
#include <yt/yt/core/phoenix/yson_decl.h>

#include <yt/yt/core/yson/string.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NObjectServer {

////////////////////////////////////////////////////////////////////////////////

class TAttributeSet
{
public:
    using TAttributeMap = THashMap<std::string, NYson::TYsonString, THash<std::string_view>, TEqualTo<std::string_view>>;
    DEFINE_BYREF_RO_PROPERTY(TAttributeMap, Attributes);
    DEFINE_BYVAL_RO_PROPERTY(i64, MasterMemoryUsage);

public:
    bool TryInsert(TStringBuf key, const NYson::TYsonString& value);
    void Set(TStringBuf key, const NYson::TYsonString& value);
    bool TryRemove(TStringBuf key);
    NYson::TYsonString Find(TStringBuf key) const;

private:
    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TAttributeSet, 0x2cd16d2b);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TAttributeSet);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
