#pragma once

#include <contrib/ydb/core/scheme/scheme_pathid.h>
#include <contrib/ydb/core/protos/statistics.pb.h>
#include <contrib/ydb/core/statistics/events.h>
#include <contrib/ydb/library/actors/core/actor.h>

namespace NKikimr::NStat {

inline constexpr TStringBuf StatisticsTablePath = ".metadata/statistics_v2";

NActors::IActor* CreateStatisticsTableCreator(std::unique_ptr<NActors::IEventBase> event, const TString& database);

NActors::IActor* CreateSaveStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, std::vector<TStatisticsItem>&& items, ui64 attemptId = 0);

void DispatchLoadStatisticsQuery(
    const NActors::TActorId& replyActorId, ui64 queryId,
    const TString& database, const TPathId& pathId, EStatType statType, const TColumnTags& columnTags,
    bool acceptSampledStatistics = false);

NActors::IActor* CreateDeleteStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, ui64 attemptId = 0);

};
