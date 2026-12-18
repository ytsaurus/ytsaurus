YQL_LIBRARY()

SRCS(
    kqp_compute_context.cpp
    kqp_program_builder.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet_flat
    contrib/ydb/library/aclib
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/comp_nodes
    contrib/ydb/library/yql/dq/runtime
    yql/essentials/minikql
)

END()
