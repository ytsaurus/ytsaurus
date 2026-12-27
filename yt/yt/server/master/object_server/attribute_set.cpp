#include "attribute_set.h"
#include "yson_intern_registry.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NObjectServer {

////////////////////////////////////////////////////////////////////////////////

using TAttributeSetSerializer = TMapSerializer<
    TDefaultSerializer,
    NCellMaster::TInternedYsonStringSerializer
>;

void TAttributeSet::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Attributes_,
        .template Serializer<TAttributeSetSerializer>());

    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        for (const auto& [key, value] : this_->Attributes_) {
            this_->MasterMemoryUsage_ += key.size();
            if (value) {
                this_->MasterMemoryUsage_ += value.AsStringBuf().size();
            }
        }
    });
}

void TAttributeSet::Set(TStringBuf key, const NYson::TYsonString& value)
{
    if (auto it = Attributes_.find(key); it != Attributes_.end()) {
        MasterMemoryUsage_ -= std::ssize(it->first);
        if (it->second) {
            MasterMemoryUsage_ -= std::ssize(it->second.AsStringBuf());
        }
    }
    Attributes_[key] = value;
    MasterMemoryUsage_ += key.size();
    if (value) {
        MasterMemoryUsage_ += value.AsStringBuf().size();
    }
}

bool TAttributeSet::TryInsert(TStringBuf key, const NYson::TYsonString& value)
{
    if (Attributes_.find(key) != Attributes_.end()) {
        return false;
    }
    YT_VERIFY(Attributes_.emplace(key, value).second);
    MasterMemoryUsage_ += key.size();
    if (value) {
        MasterMemoryUsage_ += value.AsStringBuf().size();
    }
    return true;
}

bool TAttributeSet::TryRemove(TStringBuf key)
{
    auto it = Attributes_.find(key);
    if (it == Attributes_.end()) {
        return false;
    }
    MasterMemoryUsage_ -= std::ssize(it->first);
    if (it->second) {
        MasterMemoryUsage_ -= std::ssize(it->second.AsStringBuf());
    }
    Attributes_.erase(it);
    return true;
}

NYson::TYsonString TAttributeSet::Find(TStringBuf key) const
{
    auto it = Attributes_.find(key);
    if (it == Attributes_.end()) {
        return {};
    } else {
        return it->second;
    }
}

PHOENIX_DEFINE_TYPE(TAttributeSet);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TAttributeSet);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
