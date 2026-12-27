YQL_LIBRARY()

ADDINCL(
    contrib/ydb/public/sdk/cpp
)

SRCS(
    db_metadata_cache.h
    grpc_mon.cpp
    grpc_publisher_service_actor.cpp
    grpc_request_proxy.cpp
    grpc_request_proxy_simple.cpp
    # Own TU: this file reaches into ydb/core/client/server, which already
    # PEERDIRs this library. Joining it would force every grpc_services
    # dependent to resolve msgbus symbols.
    legacy/rpc_legacy.cpp
    query/rpc_execute_script.cpp
    query/service_query.h
    rpc_alter_coordination_node.cpp
    rpc_alter_table.cpp
    rpc_begin_transaction.cpp
    rpc_bridge.cpp
    rpc_bridge_get_cluster_state.cpp
    rpc_bridge_storage.cpp
    rpc_bridge_mode.cpp
    rpc_cluster_state.cpp
    rpc_cms.cpp
    rpc_config.cpp
    rpc_copy_table.cpp
    rpc_copy_tables.cpp
    rpc_create_coordination_node.cpp
    rpc_create_table.cpp
    rpc_describe_coordination_node.cpp
    rpc_describe_external_data_source.cpp
    rpc_describe_external_table.cpp
    rpc_describe_path.cpp
    rpc_describe_secret.cpp
    rpc_describe_system_view.cpp
    rpc_describe_table.cpp
    rpc_describe_table_options.cpp
    rpc_drop_coordination_node.cpp
    rpc_drop_table.cpp
    rpc_execute_scheme_query.cpp
    rpc_execute_yql_script.cpp
    rpc_explain_data_query.cpp
    rpc_explain_yql_script.cpp
    rpc_export.cpp
    rpc_fq.cpp
    rpc_fq_internal.cpp
    rpc_keep_alive.cpp
    rpc_keyvalue.cpp
    rpc_kh_describe.cpp
    rpc_kh_snapshots.cpp
    rpc_list_objects_in_s3_export.cpp
    rpc_list_operations.cpp
    rpc_load_rows.cpp
    rpc_rate_limiter_api.cpp
    rpc_read_columns.cpp
    rpc_read_rows.cpp
    rpc_read_secret.cpp
    rpc_read_table.cpp
    rpc_remove_directory.cpp
    rpc_rename_tables.cpp
    rpc_replication.cpp
    rpc_rollback_transaction.cpp
    rpc_stream_execute_scan_query.cpp
    rpc_stream_execute_yql_script.cpp
)

JOIN_SRCS(
    all_audit.cpp
    audit_dml_operations.cpp
    audit_log.cpp
    audit_logins.cpp
)

JOIN_SRCS(
    all_execute_m1.cpp
    query/rpc_execute_query.cpp
    rpc_execute_data_query.cpp
)

JOIN_SRCS(
    all_get.cpp
    rpc_get_operation.cpp
    rpc_get_scale_recommendation.cpp
    rpc_get_shard_locations.cpp
)

JOIN_SRCS(
    all_grpc_m1.cpp
    grpc_endpoint_publish_actor.cpp
    grpc_helper.cpp
)

JOIN_SRCS(
    all_import.cpp
    rpc_import.cpp
    rpc_import_data.cpp
)

JOIN_SRCS(
    all_kqp.cpp
    query/rpc_kqp_tx.cpp
    rpc_kqp_base.cpp
)

JOIN_SRCS(
    all_misc_1_m1.cpp
    query/rpc_attach_session.cpp
    rpc_backup.cpp
    rpc_calls.cpp
    rpc_cancel_operation.cpp
)

JOIN_SRCS(
    all_misc_2_m1.cpp
    rpc_commit_transaction.cpp
    rpc_discovery.cpp
)

JOIN_SRCS(
    all_misc_2_m2.cpp
    rpc_common/rpc_common_kqp_session.cpp
    rpc_distributed_storage.cpp
)

JOIN_SRCS(
    all_misc_2_m4.cpp
    query/rpc_fetch_script_results.cpp
    rpc_dynamic_config.cpp
)

JOIN_SRCS(
    all_misc_3_m1.cpp
    fs_path_validation.cpp
    local_rate_limiter.cpp
    rpc_forget_operation.cpp
)

JOIN_SRCS(
    all_misc_3_m4.cpp
    rpc_log_store.cpp
    rpc_login.cpp
)

JOIN_SRCS(
    all_misc_4_m1.cpp
    operation_helpers.cpp
    rpc_maintenance.cpp
    rpc_monitoring.cpp
    rpc_node_registration.cpp
)

JOIN_SRCS(
    all_misc_4_m2.cpp
    rpc_make_directory.cpp
    rpc_object_storage.cpp
)

JOIN_SRCS(
    all_misc_4_m3.cpp
    rpc_modify_permissions.cpp
    rpc_ping.cpp
)

JOIN_SRCS(
    all_misc_5_m1.cpp
    resolve_local_db_table.cpp
    rpc_prepare_data_query.cpp
    rpc_scheme_base.cpp
)

JOIN_SRCS(
    all_misc_6_m1.cpp
    rpc_test_shard.cpp
    rpc_topic_deferred_publish.cpp
    table_settings.cpp
)

JOIN_SRCS(
    all_misc_6_m2.cpp
    rpc_view.cpp
    rpc_whoami.cpp
)

PEERDIR(
    contrib/libs/xxhash
    library/cpp/cgiparam
    library/cpp/digest/old_crc
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/audit
    contrib/ydb/core/backup/common
    contrib/ydb/core/backup/regexp
    contrib/ydb/core/base
    contrib/ydb/core/control/lib
    contrib/ydb/core/counters_info
    contrib/ydb/core/discovery
    contrib/ydb/core/engine
    contrib/ydb/core/formats
    contrib/ydb/core/fq/libs/audit
    contrib/ydb/core/fq/libs/control_plane_proxy/events
    contrib/ydb/core/fq/libs/events
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/cancelation
    contrib/ydb/core/grpc_services/counters
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/core/grpc_streaming
    contrib/ydb/core/health_check
    contrib/ydb/core/io_formats/ydb_dump
    contrib/ydb/core/kesus/tablet
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/common/stats
    contrib/ydb/core/kqp/executer_actor/shards_resolver
    contrib/ydb/core/kqp/query_plan
    contrib/ydb/core/kqp/script_executions/common
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/persqueue/deferred_publish
    contrib/ydb/core/protos
    contrib/ydb/core/quoter/public
    contrib/ydb/core/scheme
    contrib/ydb/core/scheme/mkql
    contrib/ydb/core/security
    contrib/ydb/core/security/ldap_auth_provider
    contrib/ydb/core/security/sasl
    contrib/ydb/core/statistics
    contrib/ydb/core/sys_view/scan_factory
    contrib/ydb/core/tx
    contrib/ydb/core/tx/data_events
    contrib/ydb/core/tx/datashard
    contrib/ydb/core/tx/schemeshard/olap/bg_tasks/events
    contrib/ydb/core/tx/sharding
    contrib/ydb/core/util
    contrib/ydb/core/ydb_convert
    contrib/ydb/library/aclib
    contrib/ydb/library/cloud_permissions
    contrib/ydb/library/mkql_proto
    contrib/ydb/library/naming_conventions
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/library/protobuf_printer
    contrib/ydb/library/services
    contrib/ydb/library/yaml_config
    contrib/ydb/library/yaml_json
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/fq
    contrib/ydb/public/sdk/cpp/src/client/resources
    contrib/ydb/public/sdk/cpp/src/library/operation_id
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/public/issue
    yql/essentials/public/types
    yql/essentials/types/binary_json
    yql/essentials/types/dynumber
)


DEFAULT(YDB_EMBEDDED_NBS_ENABLED yes)

IF (OS_LINUX AND YDB_EMBEDDED_NBS_ENABLED)
    CFLAGS(
        -DYDB_EMBEDDED_NBS_ENABLED
    )
    SRCS(
        rpc_nbs.cpp
        rpc_nbs_io.cpp
    )
    PEERDIR(
        contrib/ydb/core/nbs/cloud/blockstore/libs/common
        contrib/ydb/core/nbs/cloud/blockstore/libs/service
        contrib/ydb/core/nbs/cloud/blockstore/libs/storage/ss_proxy
        contrib/ydb/core/nbs/cloud/blockstore/public/api/protos
        contrib/ydb/core/nbs/cloud/storage/core/libs/common
    )
ENDIF()

END()

RECURSE(
    base
    counters
    local_grpc
    local_rpc
    tablet
    ydb_over_fq
)

RECURSE_FOR_TESTS(
    grpc_request_check_actor_ut
    grpc_request_tracing_ut
    ut
    ut_cms
    ut_read_rows_bench
)
