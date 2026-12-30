LIBRARY()

SRCS(
    registry.cpp
    program.cpp
    builder.cpp
    resolver.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/formats/arrow/filter
    contrib/ydb/core/formats/arrow/printer
    contrib/ydb/core/formats/arrow/program
    contrib/ydb/core/protos
    contrib/ydb/library/formats/arrow/protos
    contrib/ydb/library/conclusion/verify
    contrib/ydb/core/tablet_flat
    yql/essentials/minikql/comp_nodes
    yql/essentials/core/arrow_kernels/registry
)

YQL_LAST_ABI_VERSION()

END()
