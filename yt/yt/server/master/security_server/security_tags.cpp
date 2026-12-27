#include "security_tags.h"

#include <yt/yt/client/security_client/helpers.h>

#include <yt/yt/core/misc/intern_registry.h>
#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <yt/yt/core/ytree/serialize.h>

#include <library/cpp/yt/misc/hash.h>

#include <util/generic/algorithm.h>

namespace NYT::NSecurityServer {

using namespace NSecurityClient;

using NYTree::Serialize;

////////////////////////////////////////////////////////////////////////////////

bool TSecurityTags::IsEmpty() const
{
    return Items.empty();
}

TSecurityTags::operator size_t() const
{
    size_t result = 0;
    for (const auto& tag : Items) {
        HashCombine(result, tag);
    }
    return result;
}

void TSecurityTags::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Items);
}

void TSecurityTags::Normalize()
{
    SortUnique(Items);
}

void TSecurityTags::Validate()
{
    for (const auto& tag : Items) {
        ValidateSecurityTag(tag);
    }
}

PHOENIX_DEFINE_TYPE(TSecurityTags);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TSecurityTags);

////////////////////////////////////////////////////////////////////////////////

TSecurityTags operator+(const TSecurityTags& a, const TSecurityTags& b)
{
    if (a.Items.empty()) {
        return b;
    }
    if (b.Items.empty()) {
        return a;
    }
    TSecurityTags result;
    result.Items.reserve(a.Items.size() + b.Items.size());
    result.Items.insert(result.Items.end(), a.Items.begin(), a.Items.end());
    result.Items.insert(result.Items.end(), b.Items.begin(), b.Items.end());
    result.Normalize();
    return result;
}

void Serialize(const TInternedSecurityTags& tags, NYson::IYsonConsumer* consumer)
{
    Serialize(tags->Items, consumer);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
