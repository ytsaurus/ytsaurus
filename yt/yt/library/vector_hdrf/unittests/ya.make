GTEST(unittester-fair-share-update)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    discrete_demand_ut.cpp
    discrete_fair_share_ut.cpp
    fair_share_update_test.cpp
    fair_share_update_ut.cpp
    resource_vector_ut.cpp
)

SET(TEST_DATA_DIR ${ARCADIA_ROOT}/yt/yt/library/vector_hdrf/unittests/data)

RESOURCE(
    # Build by fetch_scheduling_data script with production GPU tree.
    ${TEST_DATA_DIR}/gpu_tree_elements.yson /data/gpu_tree_elements.yson
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/library/vector_hdrf
    yt/yt/library/vector_hdrf/unittests/mock
    yt/yt/core/test_framework
)

END()

RECURSE(
    fetch_scheduling_data
    mock
)
