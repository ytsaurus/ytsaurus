LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    access_control.cpp
    acd_fetcher.cpp
    actions.cpp
    action_helpers.cpp
    bootstrap.cpp
    ban_service.cpp
    cypress_proxy_service_base.cpp
    cypress_transaction_service.cpp
    dynamic_config_manager.cpp
    embedded_api_service.cpp
    helpers.cpp
    internal_api_service.cpp
    master_connector.cpp
    master_proxy.cpp
    node_proxy.cpp
    node_proxy_base.cpp
    object_service.cpp
    path_resolver.cpp
    per_user_and_workload_request_queue_provider.cpp
    program.cpp
    rootstock_proxy.cpp
    response_keeper.cpp
    sequoia_attribute_fetcher.cpp
    sequoia_service.cpp
    sequoia_session.cpp
    sequoia_tree_visitor.cpp
    user_directory_synchronizer.cpp
    user_directory.cpp
)

PEERDIR(
    library/cpp/yt/phdr_cache
    library/cpp/iterator

    library/cpp/getopt

    yt/yt/library/dynamic_config
    yt/yt/library/monitoring
    yt/yt/library/orchid
    yt/yt/library/server_program

    yt/yt/ytlib

    yt/yt/server/lib/admin
    yt/yt/server/lib/misc
    yt/yt/server/lib/object_server
    yt/yt/server/lib/cypress_proxy
    yt/yt/server/lib/api_service
    yt/yt/server/lib/security_server
    yt/yt/server/lib/sequoia
    yt/yt/server/lib/table_server
    yt/yt/server/lib/cross_cluster_replicated_state
)

END()
