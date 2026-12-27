UNITTEST_WITH_CUSTOM_ENTRY_POINT()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)
INCLUDE(${ARCADIA_ROOT}/yt/cpp/mapreduce/tests/native/misc/misc_sources.make.inc)

EXPLICIT_DATA()

IF (OPENSOURCE)
    TAG(ya:not_autocheck)
ENDIF()

ENV(
    YT_TESTS_USE_RPC_CLIENT="yes"
)

SRCS(
    ${MISC_SRCS}
    raw_table_reader_statistics.cpp
    # NB(achains): Enable after r21543439
    # table_reader_timing.cpp
)

PEERDIR(
    yt/cpp/mapreduce/client
    yt/cpp/mapreduce/common
    yt/cpp/mapreduce/interface
    yt/cpp/mapreduce/rpc_client
    yt/cpp/mapreduce/tests/native/proto_lib
    yt/cpp/mapreduce/tests/yt_unittest_lib
    yt/cpp/mapreduce/tests/gtest_main
    yt/cpp/mapreduce/util
)

SIZE(MEDIUM)

FORK_TESTS()
FORK_SUBTESTS()
SPLIT_FACTOR(2)

# Dummy signature generation for distributed write API
SET(YT_CONFIG_PATCH {rpc_proxy_count=1;rpc_proxy_config={signature_components={generation={generator={};cypress_key_writer={owner_id="test"};key_rotator={}};validation={cypress_key_reader={}}}};})

INCLUDE(${ARCADIA_ROOT}/yt/recipe/basic/recipe.inc)

END()
