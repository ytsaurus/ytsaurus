LIBRARY()

SRCS(
    overload_manager_actor.cpp
    overload_manager_service.cpp
    overload_subscribers.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/predictor
    contrib/ydb/core/protos
    contrib/ydb/core/tx/columnshard/flow_control_manager
    contrib/ydb/core/tx/data_events
    contrib/ydb/library/actors/interconnect
)

END()
