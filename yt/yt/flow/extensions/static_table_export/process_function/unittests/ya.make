GTEST(unittester-flow-static-table-export-process-function)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    static_table_export_ut.cpp
)

PEERDIR(
    yt/yt/flow/extensions/static_table_export/process_function
    yt/yt/flow/library/cpp/process_function/testing
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/core/test_framework
)

SIZE(SMALL)

END()
