#pragma once

#include <contrib/ydb/core/kqp/common/events/events.h>
#include <contrib/ydb/core/kqp/common/simple/services.h>
#include <contrib/ydb/public/lib/deprecated/kicli/kicli.h>
#include <contrib/ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <contrib/ydb/library/actors/core/actor.h>


namespace NKikimr::NSQS {

    void RunYqlQuery(
        const TString& query,
        std::optional<NYdb::TParams> params,
        bool readonly,
        TDuration sendAfter,
        const TActorContext& ctx
    );

} // namespace NKikimr::NSQS
