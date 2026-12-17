LIBRARY()

SRCS(
    dq_ydb_external_read_actor.cpp
    read_stream.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/library/sql_identifier
    contrib/ydb/library/yql/providers/native
    contrib/ydb/library/yql/providers/ydb_external/common
    contrib/ydb/library/yql/providers/ydb_external/proto
    contrib/ydb/library/yql/providers/common/token_accessor/client
    contrib/ydb/public/sdk/cpp/src/client/arrow
    contrib/ydb/public/sdk/cpp/src/client/query
    yql/essentials/public/udf/arrow
)

ADDINCL(contrib/libs/flatbuffers/include)

YQL_LAST_ABI_VERSION()
END()

RECURSE_FOR_TESTS(ut)
