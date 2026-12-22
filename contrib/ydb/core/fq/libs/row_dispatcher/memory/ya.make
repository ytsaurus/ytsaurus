YQL_LIBRARY()

SRCS(
    memory_quota.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/library/yql/dq/actors/compute
    yql/essentials/minikql
    yql/essentials/public/purecalc/interface
)

END()
