LIBRARY()

SRCS(
    base_otel_log_sink.cpp
    full_otel_log_sink.cpp
)

PEERDIR(
    contrib/proto/opentelemetry
    library/cpp/svnversion
    util/charset
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/struct_log
)

END()
