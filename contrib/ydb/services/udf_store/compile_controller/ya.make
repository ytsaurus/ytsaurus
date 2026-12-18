LIBRARY()

SRCS(
    compile_controller.h
    controller_impl.cpp
    controller_impl.h
    events.h
    private_events.h
    reconcile_actor.cpp
    reconcile_actor.h
    schema.h
    tx_assign.cpp
    tx_finish.cpp
    tx_init.cpp
    tx_init_schema.cpp
    tx_register_worker.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/cms/console
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/services/metadata
    contrib/ydb/services/metadata/request
    contrib/ydb/services/udf_store
    contrib/ydb/services/udf_store/compile_controller/protos
)

YQL_LAST_ABI_VERSION()

END()
