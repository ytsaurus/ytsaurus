YQL_LIBRARY()

SRCS(
    kqp_compute_scheduler_service.cpp
    service.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/cms/console
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/rm_service
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/services/workload_manager
    contrib/ydb/services/workload_manager/common
)

END()

RECURSE_FOR_TESTS(
    ut
)
