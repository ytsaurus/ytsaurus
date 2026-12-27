from yt_env_setup import YTEnvSetup, Restarter, SCHEDULERS_SERVICE, MASTERS_SERVICE

from yt_commands import (
    authors, wait, wait_no_assert, events_on_fs,
    create, create_table, get, set, remove, exists, ls, start_transaction, lock, unlock,
    lookup_rows, write_table,
    map, list_operations, get_operation, get_operation_cypress_path, sync_create_cells, clean_operations, run_test_vanilla,
    sync_mount_table, sync_unmount_table,
    with_breakpoint, wait_breakpoint, release_breakpoint,
    update_scheduler_config, update_controller_agent_config, print_debug)

import yt.environment.init_operations_archive as init_operations_archive

from yt.common import uuid_to_parts, YT_DATETIME_FORMAT_STRING, YtError

from yt_helpers import profiler_factory, read_structured_log, write_log_barrier

import pytest

from datetime import datetime, timedelta
import builtins

import time

##################################################################

CLEANER_ORCHID = "//sys/scheduler/orchid/scheduler/operations_cleaner"
CLEANER_CONFIG = "//sys/scheduler/config/operations_cleaner"
LONG_MAX_OPERATION_AGE_MS = 6 * 60 * 60 * 1000


def _try_track(op, expect_fail=False):
    try:
        op.track()
        if expect_fail:
            raise AssertionError("Operation was expected to fail but completed successfully")
    except YtError as e:
        # The operations cleaner may remove the finished operation from Cypress before
        # we manage to read its result (max_operation_count_per_user is small and the
        # cleaner runs aggressively). The operation has certainly finished in this case,
        # so there is nothing left to verify.
        if e.is_resolve_error():
            return
        if expect_fail:
            assert "Failed jobs limit exceeded" in str(e), \
                'Raised error does not match "Failed jobs limit exceeded": {}'.format(e)
        else:
            raise


def _run_maps_parallel(count, command, expect_fail=False, max_failed_job_count=1):
    create("table", "//tmp/input", ignore_existing=True)
    write_table("//tmp/input", [{"foo": "bar"}, {"foo": "baz"}, {"foo": "qux"}])
    ops = []
    for i in range(count):
        create("table", "//tmp/output_{}".format(i), ignore_existing=True)
        op = map(
            in_="//tmp/input",
            out="//tmp/output_{}".format(i),
            track=False,
            spec={"max_failed_job_count": max_failed_job_count},
            command=command,
        )
        ops.append(op)
    for op in ops:
        _try_track(op, expect_fail=expect_fail)
    return [op.id for op in ops]


class TestSchedulerOperationsCleaner(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "operations_cleaner": {
                "enable": True,
                # Analyze all operations each 100ms
                "analysis_period": 100,
                # Wait each batch to remove not more than 100ms
                "remove_batch_timeout": 100,
                # Subbatch to test.
                "remove_subbatch_size": 2,
                # Wait each batch to archive not more than 100ms
                "archive_batch_timeout": 100,
                # Retry sleeps
                "min_archivation_retry_sleep_delay": 100,
                "max_archivation_retry_sleep_delay": 110,
                # Leave no more than 5 completed operations
                "soft_retained_operation_count": 3,
                # Operations older than 50ms can be considered for removal
                "clean_delay": 50,
                # If more than this count of operations are enqueued and archivation
                # can't succeed then operations will be just removed.
                "max_operation_count_enqueued_for_archival": 5,
                "max_operation_count_per_user": 3,
                "max_removal_sleep_delay": 100,
                "max_operation_age": 5000,
            },
            "static_orchid_cache_update_period": 100,
            "alerts_update_period": 100,
            "enable_operation_heavy_attributes_archivation": True,
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            # Drop finished operations from the CA orchid immediately.
            "zombie_operation_orchids": {
                "enable": False,
            },
        },
    }

    @classmethod
    def modify_scheduler_config(cls, config, cluster_index):
        config["logging"]["rules"].append({
            "family": "plain_text",
            "min_level": "debug",
            "include_categories": ["OperationsCleaner"],
            "writers": ["json-scheduler-0"],
        })

    def setup_method(self, method):
        super(TestSchedulerOperationsCleaner, self).setup_method(method)
        sync_create_cells(1)

    def teardown_method(self, method):
        remove("//sys/operations_archive", force=True)
        super(TestSchedulerOperationsCleaner, self).teardown_method(method)

        # Drain archive queue
        with Restarter(self.Env, SCHEDULERS_SERVICE):
            remove("//sys/operations/*")

    def _lookup_ordered_by_id_row(self, op_id):
        id_hi, id_lo = uuid_to_parts(op_id)
        rows = lookup_rows("//sys/operations_archive/ordered_by_id", [{"id_hi": id_hi, "id_lo": id_lo}])
        assert len(rows) == 1
        return rows[0]

    def _operation_exist(self, op_id):
        return exists(get_operation_cypress_path(op_id))

    def _get_removed_operations(self, ops):
        removed = []
        for op in ops:
            if not self._operation_exist(op):
                removed.append(op)
        return removed

    @authors("asaitgalin", "eshcherbin")
    def test_basic_sanity(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner/max_operation_age", LONG_MAX_OPERATION_AGE_MS)
        ops = _run_maps_parallel(7, "cat")

        wait(lambda: len(self._get_removed_operations(ops)) == 4)
        archived_operations = self._get_removed_operations(ops)
        for op in archived_operations:
            row = self._lookup_ordered_by_id_row(op)
            assert row["state"] == "completed"
            assert op in row["filter_factors"]
            assert "//tmp/input" in row["filter_factors"]
            assert "//tmp/output" in row["filter_factors"]
            assert row["progress"]["jobs"]["failed"] == 0
            assert row["authenticated_user"] == "root"
            assert "finish_time" in row
            assert "start_time" in row
            assert "alerts" in row
            assert row["runtime_parameters"]["scheduling_options_per_pool_tree"]["default"]["pool"] == "root"
            assert row["full_spec"] != {}

    @authors("bystrovserg")
    def test_progress_archived_through_scheduler(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        sync_unmount_table("//sys/operations_archive/ordered_by_id")

        op = run_test_vanilla("true", track=True)

        orchid_path = op.get_orchid_path()
        wait(lambda: not exists(orchid_path))

        sync_mount_table("//sys/operations_archive/ordered_by_id")

        @wait_no_assert
        def check_progress():
            row = self._lookup_ordered_by_id_row(op.id)
            assert row["progress"]["jobs"]["completed"]["total"] == 1

    @authors("bystrovserg")
    def test_no_cypress_fallback_when_archive_exists(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner/enable", False)
        update_controller_agent_config("operations_update_period", 100)

        op = run_test_vanilla(with_breakpoint("BREAKPOINT"), track=False)
        wait_breakpoint(op)

        # While the operation runs, brief_progress and progress are served from the controller orchid
        # (include_runtime): they reflect the running jobs even though the archive (not Cypress) is the sink.
        wait(lambda: get_operation(op.id, attributes=["brief_progress"], include_runtime=True)
             .get("brief_progress", {}).get("jobs", {}).get("running") == 1)
        wait(lambda: get_operation(op.id, attributes=["progress"], include_runtime=True)
             .get("progress", {}).get("jobs", {}).get("running") == 1)
        # Running progress is not written to Cypress: the archive exists, so there is no Cypress fallback.
        assert not exists(get_operation_cypress_path(op.id) + "/@progress")
        assert not exists(get_operation_cypress_path(op.id) + "/@brief_progress")

        release_breakpoint()
        op.track()

        # Final brief progress remains available in Cypress after the controller is unregistered.
        wait(lambda: get(get_operation_cypress_path(op.id) + "/@brief_progress/state") == "completed", ignore_exceptions=True)

        # controller_features are computed at commit and archived; they are retrievable via get_operation
        # (from the archive) but must not be written to Cypress either.
        wait(lambda: "controller_features" in get_operation(op.id, attributes=["controller_features"]))
        assert not exists(get_operation_cypress_path(op.id) + "/@controller_features")

    @authors("bystrovserg")
    def test_final_brief_progress_written_to_cypress_on_abort(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner/enable", False)
        update_controller_agent_config("operations_update_period", 100)

        op = run_test_vanilla(with_breakpoint("BREAKPOINT"), track=False)
        wait_breakpoint(op)

        wait(lambda: get_operation(op.id, attributes=["brief_progress"], include_runtime=True)
             .get("brief_progress", {}).get("jobs", {}).get("running") == 1)

        brief_progress_path = get_operation_cypress_path(op.id) + "/@brief_progress"
        assert not exists(brief_progress_path)

        op.abort()
        wait(lambda: get(brief_progress_path + "/state") == "aborted", ignore_exceptions=True)

    @authors("bystrovserg")
    def test_incomplete_archivation_sensor(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        # Unmount the archive so the controller agent cannot write progress into it.
        sync_unmount_table("//sys/operations_archive/ordered_by_id")

        # Disabled operations cleaner does not remove operations from Cypress.
        update_scheduler_config("operations_cleaner/enable", False)

        op = run_test_vanilla("true", track=True)
        assert self._operation_exist(op.id)

        failed_op = run_test_vanilla(
            "true",
            task_patch={"file_paths": ["//tmp/missing_file"]},
        )
        failed_op.track(raise_on_failed=False)
        assert failed_op.get_state() == "failed"
        assert all(event["state"] != "running" for event in get(failed_op.get_path() + "/@events"))

        with Restarter(self.Env, SCHEDULERS_SERVICE):
            pass

        sync_mount_table("//sys/operations_archive/ordered_by_id")

        incomplete_info_counter = profiler_factory().at_scheduler().counter(
            "operations_cleaner/operations_archived_with_incomplete_info")

        # Fetch operations from Cypress, progress is lost.
        update_scheduler_config("operations_cleaner/enable", True)

        wait(lambda: not self._operation_exist(op.id) and not self._operation_exist(failed_op.id))
        wait(lambda: incomplete_info_counter.get_delta() == 1)

    @authors("bystrovserg")
    def test_operations_archive_is_not_initialized(self):
        incomplete_info_counter = profiler_factory().at_scheduler().counter(
            "operations_cleaner/operations_archived_with_incomplete_info")

        # Exercise count-based retention without expiring operations by age.
        update_scheduler_config("operations_cleaner/max_operation_age", LONG_MAX_OPERATION_AGE_MS)

        ops = _run_maps_parallel(7, "cat")

        wait(lambda: get(CLEANER_ORCHID + "/archive_pending") >= 4)

        _run_maps_parallel(3, "cat")

        # Earliest operations should be removed
        wait(lambda: len(self._get_removed_operations(ops)) == 7)
        assert builtins.set(self._get_removed_operations(ops)) == builtins.set(ops[:7])

        @wait_no_assert
        def scheduler_alert_set():
            assert any("archivation" in alert["message"] for alert in get("//sys/scheduler/@alerts"))

        # Operations dropped because the archive is not initialized are not counted as archived
        # with incomplete info.
        assert incomplete_info_counter.get_delta() == 0

    def _test_start_stop_impl(self, command, lookup_timeout=None, max_failed_job_count=1, operation_count=7, min_removed_operations=7):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        config = {"enable": False}
        if lookup_timeout is not None:
            config["finished_operations_archive_lookup_timeout"] = int(lookup_timeout.total_seconds() * 1000)
        set("//sys/scheduler/config", {"operations_cleaner": config})
        wait(lambda: not get(CLEANER_ORCHID + "/enable"))
        wait(lambda: not get(CLEANER_ORCHID + "/enable_operation_archivation"))

        ops = _run_maps_parallel(operation_count, command, max_failed_job_count=max_failed_job_count)

        assert get(CLEANER_ORCHID + "/archive_pending") == 0
        set("//sys/scheduler/config/operations_cleaner/enable", True)

        wait(lambda: len(self._get_removed_operations(ops)) >= min_removed_operations)
        return ops

    @authors("asaitgalin", "eshcherbin")
    def test_start_stop(self):
        self._test_start_stop_impl("cat")

    @authors("bystrovserg")
    @pytest.mark.parametrize("restart_scheduler", [False, True])
    def test_operation_removed_while_fetching_ops(self, restart_scheduler):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner", {
            "enable": False,
            "soft_retained_operation_count": 0,
            "clean_delay": 0,
            "parse_operation_attributes_batch_size": 2,
            # A reconnect could hide the failure by listing the surviving operations again.
            "disconnect_on_finished_operation_fetch_failure": False,
        })
        wait(lambda: not get(CLEANER_ORCHID + "/enable"))

        ops = _run_maps_parallel(4, "cat")
        wait(lambda: all(
            not exists("//sys/scheduler/orchid/scheduler/operations/{}".format(op))
            for op in ops
        ))
        specs = {op: get(get_operation_cypress_path(op) + "/@spec") for op in ops}

        scheduler_address = ls("//sys/scheduler/instances")[0]
        log_path = self.path_to_run + "/logs/scheduler-0.json.log"
        from_barrier = write_log_barrier(scheduler_address)

        def cleaner_has_logged(message, operation_id=None):
            return bool(read_structured_log(
                log_path,
                from_barrier=from_barrier,
                category_filter={"OperationsCleaner"},
                row_filter=lambda event: (
                    message in event.get("message", "")
                    and (operation_id is None or operation_id in event.get("message", ""))
                ),
            ))

        fetch_delay_path = "testing_options/operations_cleaner_fetch_delay"
        update_scheduler_config(fetch_delay_path, {"duration": 30000, "type": "async"})
        if restart_scheduler:
            with Restarter(self.Env, SCHEDULERS_SERVICE, sync=False):
                update_scheduler_config(
                    "operations_cleaner/enable", True, wait_for_orchid=False)
        else:
            update_scheduler_config("operations_cleaner/enable", True, wait_for_orchid=False)

        wait(lambda: cleaner_has_logged("Making test delay"), timeout=60)
        remove(get_operation_cypress_path(ops[0]))

        wait(lambda: cleaner_has_logged("Operation node is missing in Cypress", ops[0]), timeout=60)
        wait(lambda: all(not self._operation_exist(op) for op in ops[1:]))

        for op in ops[1:]:
            row = self._lookup_ordered_by_id_row(op)
            assert row["state"] == "completed"
            assert row["spec"] == specs[op]

    @authors("asaitgalin", "eshcherbin")
    def test_revive(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner/max_operation_age", LONG_MAX_OPERATION_AGE_MS)

        _run_maps_parallel(7, "cat")

        wait(lambda: get(CLEANER_ORCHID + "/submitted") == 3)

        with Restarter(self.Env, SCHEDULERS_SERVICE):
            pass

        wait(lambda: get(CLEANER_ORCHID + "/submitted") == 3)

    @authors("asaitgalin", "eshcherbin")
    def test_max_operation_count_per_user(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        update_scheduler_config("operations_cleaner/max_operation_age", LONG_MAX_OPERATION_AGE_MS)
        ops = _run_maps_parallel(5, "false", expect_fail=True)
        wait(lambda: len(self._get_removed_operations(ops)) == 2)

    @staticmethod
    def list_op_format(t):
        return t.strftime(YT_DATETIME_FORMAT_STRING)

    @authors("asaitgalin", "eshcherbin")
    def test_archive_lookup(self):
        before_start_time = datetime.utcnow()
        ops = self._test_start_stop_impl(
            'if [ "$YT_JOB_INDEX" -eq 0 ]; then exit 1; fi; cat',
            max_failed_job_count=2,
            min_removed_operations=4,
        )

        # We expect to get all the operations by "with_failed_jobs" filter
        # as brief_progress is reported only to archive and must be fetched
        # by cleaner on startup.
        @wait_no_assert
        def wait_for_failed_ops():
            res = list_operations(
                include_archive=True,
                from_time=self.list_op_format(before_start_time),
                to_time=self.list_op_format(datetime.utcnow()),
                with_failed_jobs=True,
            )
            assert res["failed_jobs_count"] == len(ops)
            assert list(reversed(ops)) == [op["id"] for op in res["operations"]]

    @authors("bystrovserg")
    def test_archive_lookup_failure(self):
        before_start_time = datetime.utcnow()
        ops = self._test_start_stop_impl(
            'if [ "$YT_JOB_INDEX" -eq 0 ]; then exit 1; fi; cat',
            lookup_timeout=timedelta(milliseconds=1),
            max_failed_job_count=2,
            min_removed_operations=4,
        )

        # brief_progress is always in Cypress, so a failed archive lookup does not lose it
        # (nor the derived has_failed_jobs).
        @wait_no_assert
        def check():
            res = list_operations(
                include_archive=True,
                from_time=self.list_op_format(before_start_time),
                to_time=self.list_op_format(datetime.utcnow()),
                with_failed_jobs=True,
            )
            assert res["failed_jobs_count"] == len(ops)
            assert list(reversed(ops)) == [op["id"] for op in res["operations"]]

    @authors("asaitgalin", "eshcherbin")
    def test_get_original_path(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        input_table_name = "//tmp/input"
        input_table_id = create_table(input_table_name)
        write_table(input_table_name, [{"foo": "bar"}, {"foo": "baz"}, {"foo": "qux"}])
        output_table_name = "//tmp/output"
        output_table_id = create_table(output_table_name)
        op = map(
            in_="<original_path=\"{}\">#{}".format(input_table_name, input_table_id),
            out="<original_path=\"{}\">#{}".format(output_table_name, output_table_id),
            command="cat",
        )

        clean_operations()

        row = self._lookup_ordered_by_id_row(op.id)
        assert row["state"] == "completed"
        assert op.id in row["filter_factors"]
        assert input_table_name in row["filter_factors"]
        assert output_table_name in row["filter_factors"]

    @authors("bystrovserg")
    def test_profiling(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        # Restart cleaner several times to check that FuncGauges are counted once.
        for i in range(5):
            update_scheduler_config("operations_cleaner", {"enable": False})
            wait(lambda: not get(CLEANER_ORCHID + "/enable"))

            update_scheduler_config("operations_cleaner", {"enable": True})
            wait(lambda: get(CLEANER_ORCHID + "/enable"))

        config = {
            "analysis_period": 1 * 1000,
            "max_operation_age": LONG_MAX_OPERATION_AGE_MS,
            "min_archivation_retry_sleep_delay": 1 * 1000,
            "max_archivation_retry_sleep_delay": 2 * 1000,
            "max_removal_sleep_delay": 1 * 1000,

            "archive_batch_size": 3,
            "archive_batch_timeout": 1000 * 1000,

            "remove_batch_size": 4,
            "remove_batch_timeout": 1000 * 1000,
        }
        update_scheduler_config("operations_cleaner", config)

        profiler = profiler_factory().at_scheduler()
        remove_pending = profiler.gauge("operations_cleaner/remove_pending", fixed_tags={"locked": "false"})
        remove_pending_locked = profiler.gauge("operations_cleaner/remove_pending", fixed_tags={"locked": "true"})
        submitted = profiler.gauge("operations_cleaner/submitted")
        archive_pending = profiler.gauge("operations_cleaner/archive_pending")

        transaction_id = start_transaction(timeout=300 * 1000)
        op = run_test_vanilla("sleep 1")
        lock(
            op.get_path(),
            mode="shared",
            transaction_id=transaction_id,
        )
        run_test_vanilla("sleep 1")
        run_test_vanilla(events_on_fs().wait_event_cmd("should_archive_operations", timeout=timedelta(seconds=1000)))
        run_test_vanilla(events_on_fs().wait_event_cmd("should_remove_operations", timeout=timedelta(seconds=1000)))

        wait(lambda: submitted.get() == 2.0)
        update_scheduler_config("operations_cleaner/max_operation_age", 0)
        wait(lambda: archive_pending.get() == 2.0)

        events_on_fs().notify_event("should_archive_operations")

        wait(lambda: remove_pending_locked.get() == 0.0 and remove_pending.get() == 3.0)

        events_on_fs().notify_event("should_remove_operations")
        run_test_vanilla("sleep 1")
        run_test_vanilla("sleep 1")

        wait(lambda: remove_pending_locked.get() == 1.0 and remove_pending.get() == 2.0)

    @authors("asaitgalin", "eshcherbin")
    def test_locked_operations(self):
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        config = {
            "locked_operation_wait_timeout": 1000 * 1000,
            "max_operation_age": 100,
            "max_removal_sleep_delay": 100,

            "remove_batch_size": 3,
            "remove_batch_timeout": 1000 * 1000,
            "lock_count_fetch_subbatch_size": 1,
        }
        update_scheduler_config("operations_cleaner", config)

        transaction_id = start_transaction(timeout=300 * 1000)
        unlocked_op = run_test_vanilla("sleep 1")
        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1)

        op = run_test_vanilla("sleep 1")
        lock(
            op.get_path(),
            mode="shared",
            transaction_id=transaction_id,
        )
        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 2 and get(CLEANER_ORCHID + "/remove_pending_locked") == 0)
        run_test_vanilla("sleep 1")
        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1 and get(CLEANER_ORCHID + "/remove_pending_locked") == 1)
        wait(lambda: exists(op.get_path()) and not exists(unlocked_op.get_path()))

        unlock(
            op.get_path(),
            tx=transaction_id,
        )

        run_test_vanilla("sleep 1")

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 2 and get(CLEANER_ORCHID + "/remove_pending_locked") == 1)

        config = {
            "locked_operation_wait_timeout": 100
        }
        update_scheduler_config("operations_cleaner", config)

        # We run 2 more operations to flush remove batcher with size 3.
        for _ in range(2):
            run_test_vanilla("sleep 1")

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 0 and get(CLEANER_ORCHID + "/remove_pending_locked") == 0)

    @authors("bystrovserg")
    def test_removal_failed(self):
        config = {
            "remove_batch_size": 2,
            # Big batch timeout, so we would not divide batches into smaller one.
            "remove_batch_timeout": 1000 * 1000,
            # 5 minute threshold.
            "operation_removal_stuck_timeout": 5 * 60 * 1000,
            "enable_operation_archivation": False,
            # Try remove operations every second.
            "max_removal_sleep_delay": 1000,
        }
        update_scheduler_config("operations_cleaner", config)
        op = run_test_vanilla("sleep 1", track=True)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

        path = op.get_path()
        op_value = get(path, is_raw=True)

        # Remove operation from Cypress manually so operations cleaner's removal fails.
        print_debug("Remove operation from Cypress")
        remove(path)

        set(CLEANER_CONFIG + "/remove_batch_size", 1)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1)

        # Wait a bit to check that we have not set alert yet.
        time.sleep(5)
        assert len(get("//sys/scheduler/@alerts")) == 0

        set(CLEANER_CONFIG + "/operation_removal_stuck_timeout", 3 * 1000)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        alert = get("//sys/scheduler/@alerts")[0]
        print_debug("Fetched alert: {}".format(alert))

        assert alert["attributes"]["alert_type"] == "operation_stuck_in_removal"
        assert alert["attributes"]["failed_operation_count"] == 1
        assert len(alert["attributes"]["failed_operation_ids"]) == 1
        assert alert["attributes"]["failed_operation_ids"][0] == op.id

        print_debug("Return operation to Cypress")
        set(path, op_value)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 0)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

    @authors("bystrovserg")
    def test_removal_drop_timeout(self):
        config = {
            "remove_batch_size": 2,
            # Big batch timeout, so we would not divide batches into smaller one.
            "remove_batch_timeout": 1000 * 1000,
            # 5 minute threshold.
            "operation_removal_stuck_timeout": 5 * 60 * 1000,
            "operation_removal_drop_timeout": 10 * 60 * 1000,
            "enable_operation_archivation": False,
            # Try remove operations every second.
            "max_removal_sleep_delay": 1000,
        }
        update_scheduler_config("operations_cleaner", config)
        op = run_test_vanilla("sleep 1", track=True)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)

        path = op.get_path()

        # Remove operation from Cypress manually so operations cleaner's removal fails.
        print_debug("Remove operation from Cypress")
        remove(path)

        set(CLEANER_CONFIG + "/remove_batch_size", 1)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1)

        # No alerts because of operation_removal_stuck_timeout
        assert len(get("//sys/scheduler/@alerts")) == 0

        set(CLEANER_CONFIG + "/operation_removal_stuck_timeout", 3 * 1000)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 1)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 1)

        print_debug("Set small operation_removal_drop_timeout")
        set(CLEANER_CONFIG + "/operation_removal_drop_timeout", 4 * 1000)

        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 0)
        wait(lambda: len(get("//sys/scheduler/@alerts")) == 0)


class TestSchedulerOperationsCleanerNoRetries(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "operations_cleaner": {
                "enable": True,
                # Removal
                "remove_batch_timeout": 100,
                "remove_subbatch_size": 2,
                "max_removal_sleep_delay": 100,
                # Archive
                "archive_batch_timeout": 100,
                "min_archivation_retry_sleep_delay": 100,
                "max_archivation_retry_sleep_delay": 110,
                "max_operation_count_enqueued_for_archival": 5,
                # General
                "analysis_period": 100,
                "soft_retained_operation_count": 3,
                "clean_delay": 50,
                "max_operation_count_per_user": 3,
                "max_operation_age": 5000,

            },
            "static_orchid_cache_update_period": 100,
            "alerts_update_period": 100,
            "enable_operation_heavy_attributes_archivation": True,
        },
        "cluster_connection": {
            "cypress_proxy": {
                "enable_exponential_retry_backoffs": False,
                "retry_attempts": 1,
            },
        }
    }

    def setup_method(self, method):
        super(TestSchedulerOperationsCleanerNoRetries, self).setup_method(method)

    def teardown_method(self, method):
        super(TestSchedulerOperationsCleanerNoRetries, self).teardown_method(method)

        # Drain archive queue
        with Restarter(self.Env, SCHEDULERS_SERVICE):
            remove("//sys/operations/*")

    @authors("bystrovserg")
    def test_removal_batch_request_failed(self):
        config = {
            "analysis_period": 100,
            "min_archivation_retry_sleep_delay": 100,
            "max_archivation_retry_sleep_delay": 200,

            "archive_batch_size": 1,
            "archive_batch_timeout": 100,

            "remove_batch_size": 2,
            "remove_batch_timeout": 1000,
            "enable_operation_archivation": False,
            # Try remove operations every 200 ms.
            "max_removal_sleep_delay": 200,
        }

        update_scheduler_config("operations_cleaner", config)

        run_test_vanilla("sleep 1", track=True)

        with Restarter(self.Env, [MASTERS_SERVICE]):
            print_debug("Kill master")
            # Master is dead so we wait here to make sure operations cleaner has made attempts to remove operation.
            time.sleep(5)

        # Check that orchid (and therefore scheduler) is alive.
        wait(lambda: get(CLEANER_ORCHID + "/remove_pending") == 0)
