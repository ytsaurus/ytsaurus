#pragma once

#include <contrib/ydb/core/statistics/service_id.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/event_local.h>

namespace NKikimr::NStat {

struct TStatServiceSettings {
    TStatServiceSettings() = default;
};

THolder<NActors::IActor> CreateStatService(const TStatServiceSettings& settings = TStatServiceSettings());

} // NKikimr::NStat
