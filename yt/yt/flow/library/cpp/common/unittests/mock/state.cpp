#include "state.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

IYsonSerializable& AsSerializable(const IStateHolderPtr& state)
{
    auto* serializable = dynamic_cast<IYsonSerializable*>(state.Get());
    YT_VERIFY(serializable);
    return *serializable;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool TStateManagerMock::Contains(const TStateName& name) const
{
    return Storage_.contains(name);
}

NYson::TYsonString TStateManagerMock::Get(const TStateName& name) const
{
    return Storage_.at(name);
}

std::optional<NYson::TYsonString> TStateManagerMock::TryGet(const TStateName& name) const
{
    if (auto iter = Storage_.find(name); iter != Storage_.end()) {
        return iter->second;
    }
    return std::nullopt;
}

void TStateManagerMock::Set(const TStateName& name, const NYson::TYsonString& value)
{
    Storage_[name] = value;
    States_.erase(name);
}

void TStateManagerMock::Erase(const TStateName& name)
{
    Storage_.erase(name);
    States_.erase(name);
}

THashMap<TStateName, NYson::TYsonString> TStateManagerMock::GetStorage() const
{
    return Storage_;
}

void TStateManagerMock::SetStorage(THashMap<TStateName, NYson::TYsonString>&& storage)
{
    Storage_ = std::move(storage);
}

IInitContextPtr TStateManagerMock::CreateContext(TStateName prefix)
{
    if (prefix != "") {
        prefix = CanonicalizeStateName(prefix);
    }
    return New<TInitContextMock>(MakeStrong(this), std::move(prefix));
}

void TStateManagerMock::Sync()
{
    for (auto iter = States_.begin(); iter != States_.end();) {
        if (auto strongState = iter->second.Lock()) {
            if (auto serialized = AsSerializable(strongState).Serialize()) {
                Storage_[iter->first] = *serialized;
            } else {
                Storage_.erase(iter->first);
            }
            ++iter;
        } else {
            States_.erase(iter++);
        }
    }
}

IStateHolderPtr TStateManagerMock::CreateState(const TStateName& name, std::function<IStateHolderPtr()> ctor)
{
    YT_VERIFY(!States_.contains(name) || States_[name].IsExpired());

    auto state = ctor();
    if (const auto serialized = TryGet(name)) {
        AsSerializable(state).Deserialize(*serialized);
    }
    States_[name] = state;

    return state;
}

////////////////////////////////////////////////////////////////////////////////

TMutableStateProviderMock::TMutableStateProviderMock(
    TStateManagerMockPtr storage,
    TStateName name,
    std::function<IStateHolderPtr()> ctor)
    : State_(storage->CreateState(name, ctor))
{ }

IStateHolderPtr TMutableStateProviderMock::GetState()
{
    return State_;
}

////////////////////////////////////////////////////////////////////////////////

TInitContextMock::TInitContextMock(
    TStateManagerMockPtr storage,
    TStateName prefix)
    : Storage_(std::move(storage))
    , Prefix_(std::move(prefix))
{ }

IInitContextPtr TInitContextMock::WithPrefix(TStringBuf prefix) const
{
    return New<TInitContextMock>(Storage_, ExtendStateNamePrefix(Prefix_, prefix));
}

const TStateName& TInitContextMock::GetPrefix() const
{
    return Prefix_;
}

TFuture<IMutableStateProviderPtr> TInitContextMock::CreateMutableStateProvider(std::function<IStateHolderPtr()> ctor) const
{
    return MakeFuture<IMutableStateProviderPtr>(New<TMutableStateProviderMock>(Storage_, GetPrefix(), std::move(ctor)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
