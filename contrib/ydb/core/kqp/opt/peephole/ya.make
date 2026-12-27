YQL_LIBRARY()

SRCS(
    kqp_opt_peephole_streaming.cpp
    kqp_opt_peephole_wide_read.cpp
    kqp_opt_peephole_write_constraint.cpp
    kqp_opt_peephole.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/opt/physical
    contrib/ydb/library/accessor
    contrib/ydb/library/naming_conventions
    contrib/ydb/library/yql/dq/opt
    contrib/ydb/library/yverify_stream
)

END()
