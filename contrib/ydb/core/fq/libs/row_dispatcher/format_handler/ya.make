YQL_LIBRARY()

SRCS(
    data_packer.cpp
    format_handler.cpp
)

PEERDIR(
    contrib/ydb/core/fq/libs/row_dispatcher/common
    contrib/ydb/core/fq/libs/row_dispatcher/events
    contrib/ydb/core/fq/libs/row_dispatcher/format_handler/common
    contrib/ydb/core/fq/libs/row_dispatcher/format_handler/filters
    contrib/ydb/core/fq/libs/row_dispatcher/format_handler/parsers
    contrib/ydb/core/fq/libs/row_dispatcher/memory

    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/providers/abstract/message_stream
    contrib/ydb/library/actors/util

    contrib/ydb/library/yql/dq/common
    contrib/ydb/library/yverify_stream
)

END()

RECURSE_FOR_TESTS(
    ut
)
