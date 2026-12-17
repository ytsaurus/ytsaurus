YQL_LIBRARY()

SRCS(
    mkql_compile_service.cpp
    mkql_compile_service.h
    yql_db_scheme_resolver.h
    yql_db_scheme_resolver.cpp
)

PEERDIR(
    contrib/libs/protobuf
    contrib/ydb/library/actors/core
    contrib/ydb/public/sdk/cpp/src/library/grpc/client
    library/cpp/threading/future
    contrib/ydb/core/base
    contrib/ydb/core/client/minikql_compile
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet
    contrib/ydb/core/tx
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/core/tx/scheme_cache
)

END()
