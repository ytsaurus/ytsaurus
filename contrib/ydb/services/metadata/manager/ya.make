YQL_LIBRARY()

SRCS(
    abstract.cpp
    alter.cpp
    alter_impl.cpp
    table_record.cpp
    restore.cpp
    modification.cpp
    generic_manager.cpp
    preparation_controller.cpp
    restore_controller.cpp
    common.cpp
    ydb_value_operator.cpp
    modification_controller.cpp
    object.cpp
    fetch_database.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/retry
    library/cpp/threading/future
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/scheme_types
    contrib/ydb/core/tx/locks
    contrib/ydb/library/accessor
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion
    contrib/ydb/library/services
    contrib/ydb/library/table_creator
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/scheme_types
    contrib/ydb/services/bg_tasks/abstract
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/initializer
    contrib/ydb/services/metadata/request
    yql/essentials/sql/settings
)

GENERATE_ENUM_SERIALIZATION(abstract.h)

END()
