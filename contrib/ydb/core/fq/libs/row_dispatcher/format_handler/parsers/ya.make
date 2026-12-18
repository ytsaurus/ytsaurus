YQL_LIBRARY()

SRCS(
    parser_abstract.cpp
    parser_base.cpp
    json_parser.cpp
    raw_parser.cpp
)

PEERDIR(
    contrib/libs/simdjson

    library/cpp/containers/absl

    contrib/ydb/core/fq/libs/row_dispatcher/common
    contrib/ydb/core/fq/libs/row_dispatcher/events
    contrib/ydb/core/fq/libs/row_dispatcher/format_handler/common
    contrib/ydb/core/fq/libs/row_dispatcher/memory

    contrib/ydb/library/yql/providers/abstract/message_stream

    yql/essentials/minikql
    yql/essentials/minikql/dom
    yql/essentials/public/purecalc/interface
    yql/essentials/providers/common/schema
)

CFLAGS(
    -Wno-assume
)

END()
