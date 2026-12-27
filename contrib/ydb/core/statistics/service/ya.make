LIBRARY()

SRCS(
    http_request.h
    http_request.cpp
    service.h
    service_impl.cpp 
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/protos
    contrib/ydb/core/statistics
    contrib/ydb/core/statistics/database
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    yql/essentials/core/histogram
    yql/essentials/core/minsketch
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)

