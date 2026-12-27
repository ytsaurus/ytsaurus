LIBRARY()

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/formats/arrow/accessor/plain
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/protos
    contrib/ydb/core/testlib
    contrib/ydb/core/tx/columnshard
    contrib/ydb/core/tx/columnshard/blobs_action/bs
    contrib/ydb/core/tx/columnshard/engines/protos
    contrib/ydb/core/tx/columnshard/engines/scheme/versions
    contrib/ydb/core/tx/columnshard/engines/storage/chunks
    contrib/ydb/core/tx/long_tx_service/public
    contrib/ydb/core/wrappers
    contrib/ydb/library/actors/core
    contrib/ydb/library/formats/arrow/protos
    contrib/ydb/public/lib/value
    yql/essentials/core/arrow_kernels/request
    yql/essentials/minikql
    yql/essentials/minikql/invoke_builtins
)

SRCS(
    inflight_test_enums.h
    helper.cpp
    controllers.cpp
    columnshard_ut_common.cpp
    shard_reader.cpp
    shard_writer.cpp
    kernels_wrapper.cpp
    program_constructor.cpp
)

GENERATE_ENUM_SERIALIZATION(inflight_test_enums.h)

IF (OS_WINDOWS)
    CFLAGS(
        -DKIKIMR_DISABLE_S3_OPS
    )
ELSE()
    PEERDIR(
        contrib/ydb/core/tx/columnshard/blobs_action/tier
    )
ENDIF()

YQL_LAST_ABI_VERSION()

END()

