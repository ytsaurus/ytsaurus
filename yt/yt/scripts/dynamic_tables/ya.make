RECURSE(
    build_secondary_index
    bundle_controller_tools
)

IF (NOT OPENSOURCE)
    RECURSE(
        add_table_replica
        bulk_compare_chaos_data_replicas
        bundle_hotfix
        check_chaos_hive
        check_tablet_cell_snapshot_convergence
        compare_chaos_data_replicas
        drop_allocations
        find_tables_on_master_cell
        gradual_remount
        i_want_to_dryrun_tamed_cell
        migrate_dynamic_tables
        pack_tablet_nodes
        remount_old_tablets
        run_dyntable_remote_copy
        sequoia_bundle_configuration
        suspend_resume_tablet_cells
        tablet_balancer_dry_run_snapshot_maker
        zone_supervisor
    )
ENDIF()
