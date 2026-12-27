import copy
import json
import logging
import time
from pathlib import Path

import pytest
import yatest

from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config

from yt import yson
from yt.common import wait

from .yt_sync import run_yt_sync, INPUT_QUEUE_SCHEMA

##################################################################

_WAIT_TIMEOUT = 180 if yatest.common.context.sanitize is not None else 60

PIPELINE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/../pipeline.yson")
NODE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/../node_config.yson")

##################################################################


class TestTableInjectorBase(FlowTestBase):
    FLOW_BINARY_PATH = yatest.common.binary_path(f"{yatest.common.context.project_path}/../table_injector")
    USE_REMOTE_INPUT_QUEUE = False

    def setup_method(self, method):
        super(TestTableInjectorBase, self).setup_method(method)

        self.input_queue_cluster_name = self.remote_cluster_names[0] if self.USE_REMOTE_INPUT_QUEUE else "primary"
        self.input_queue_path = self.work_yt_path + "/t_input"
        self.input_consumer_path = self.work_yt_path + "/t_input_consumer"
        self.output_queue_path = self.work_yt_path + "/t_output"
        self.output_producer_path = self.work_yt_path + "/t_output_producer"

        run_yt_sync("primary", self.work_yt_path, skip_input_queue=self.USE_REMOTE_INPUT_QUEUE)

        if self.USE_REMOTE_INPUT_QUEUE:
            self._setup_remote_input_queue()

    def _setup_remote_input_queue(self):
        remote_client = self.cluster_name_to_client[self.input_queue_cluster_name]

        remote_client.create(
            "table",
            self.input_queue_path,
            attributes={
                "dynamic": True,
                "schema": INPUT_QUEUE_SCHEMA,
            },
        )
        remote_client.mount_table(self.input_queue_path, sync=True)

        self.client.register_queue_consumer(
            queue_path=f"{self.input_queue_cluster_name}:{self.input_queue_path}",
            consumer_path=f"primary:{self.input_consumer_path}",
            vital=True,
        )

    def prepare_pipeline_config(
        self, select_limit: int, finite: bool = True, use_compact_input_messages=None, window_watermarks=False
    ):
        pipeline_config = get_yson_config(PIPELINE_CONFIG_PATH)

        pipeline_config["dynamic_spec"]["computations"]["First"]["max_rows_per_batch"] = select_limit
        if window_watermarks:
            pipeline_config["spec"]["experimental_progress_mode"] = "inflight_windows"

        pipeline_config["spec"]["computations"]["First"]["source_streams"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster={self.input_queue_cluster_name}>{self.input_queue_path}",
                "consumer_path": f"<cluster=primary>{self.input_consumer_path}",
                "finite": finite,
            }
        )
        pipeline_config["spec"]["computations"]["Second"]["sinks"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster=primary>{self.output_queue_path}",
                "producer_path": f"<cluster=primary>{self.output_producer_path}",
            }
        )

        # "Second" has a uint64 hash key, so compact input messages are enabled by default.
        # Tests that inspect the "input_messages" table directly opt out to keep using the full table.
        if use_compact_input_messages is not None:
            pipeline_config["spec"]["computations"]["Second"]["use_compact_input_messages"] = use_compact_input_messages

        self.patch_config(pipeline_config)
        return self.dump_config_to_log_dir(pipeline_config, "pipeline.yson")


class TestTableInjector(TestTableInjectorBase):
    @pytest.mark.authors(["gryzlov-ad"])
    @pytest.mark.parametrize(
        ("fresh_queue", "window_watermarks"),
        [
            pytest.param(True, False, id="fresh_queue"),
            pytest.param(False, False, id="old_queue"),
            pytest.param(True, True, id="fresh_queue_windows"),
        ],
    )
    def test_simple(self, fresh_queue, window_watermarks):
        # This test inspects the "input_messages" table key column, so it needs the full table.
        pipeline_config_path = self.prepare_pipeline_config(
            select_limit=5, use_compact_input_messages=False, window_watermarks=window_watermarks
        )

        data = [{"data": f"hello_{str(i) * (i + 1)}"} for i in range(10)]

        if not fresh_queue:
            trash_data = [{"data": "trash_hello"}]
            self.client.insert_rows(self.input_queue_path, trash_data)
            self.client.advance_consumer(
                consumer_path=self.input_consumer_path,
                queue_path=self.input_queue_path,
                partition_index=0,
                old_offset=0,
                new_offset=len(trash_data),
            )

        # A finite source can finish as soon as it sees an empty queue.
        self.client.insert_rows(self.input_queue_path, data)

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):
            self.wait_pipeline_state("completed", timeout=180)

            expr = f"data from [{self.output_queue_path}] ORDER BY data LIMIT 100"
            wait(lambda: len(list(self.client.select_rows(expr))) == len(data), timeout=_WAIT_TIMEOUT)
            assert list(self.client.select_rows(expr)) == data

            # Check that 'key' field with type 'any' works correctly.
            keys_expr = f"key from [{self.pipeline_path}/input_messages] ORDER BY key LIMIT 100"
            keys = [row["key"] for row in self.client.select_rows(keys_expr)]

            assert sorted(keys) == keys
            for key in keys:
                assert isinstance(key, list)
                assert len(key) == 3

            middle_hash1 = keys[len(keys) // 2][0]
            middle_hash2 = keys[len(keys) // 2][1]
            half_keys = list(self.client.select_rows(f"""
                key
                FROM [{self.pipeline_path}/input_messages]
                WHERE
                    key >= yson_string_to_any('[{middle_hash1}u; {middle_hash2}u]')
                ORDER BY key LIMIT 100"""))
            assert len(half_keys) == (len(keys) + 1) // 2

            states = list(self.client.select_rows(f"* FROM [{self.pipeline_path}/states] LIMIT 10000"))
            assert len(states) == 0

    def _get_partition_job(self, partition_id):
        layout = self.client.get_flow_view(self.pipeline_path, view_path="/state/execution_spec/layout", cache=False)
        job = layout["partitions"][partition_id]["current_job_id"]
        return layout["jobs"][job]

    def _get_any_partition(self, computation_id):
        injector_partition_spec = None
        layout = self.client.get_flow_view(self.pipeline_path, view_path="/state/execution_spec/layout", cache=False)
        for partition_spec in layout["partitions"].values():
            if partition_spec["computation_id"] == computation_id:
                injector_partition_spec = partition_spec
                break
        assert injector_partition_spec is not None
        return injector_partition_spec

    @pytest.mark.authors(["gryzlov-ad"])
    def test_lease_recreated(self):
        pipeline_config_path = self.prepare_pipeline_config(select_limit=5, finite=False)

        data = [{"data": f"world_{i}"} for i in range(10)]

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):
            self.client.insert_rows(self.input_queue_path, data[:5])
            expr = f"data from [{self.output_queue_path}] ORDER BY data LIMIT 100"
            wait(lambda: list(self.client.select_rows(expr)) == data[:5])

            injector_partition = self._get_any_partition("First")
            injector_job = self._get_partition_job(injector_partition["partition_id"])
            lease_id = injector_job["lease_id"]

            self.client.abort_transaction(lease_id)
            self.client.insert_rows(self.input_queue_path, data[5:])
            wait(lambda: len(list(self.client.select_rows(expr))) == len(data), timeout=_WAIT_TIMEOUT)
            assert lease_id not in str(
                self.client.get_flow_view(self.pipeline_path, cache=False)["state"]["execution_spec"]
            )

            new_injector_job = self._get_partition_job(injector_partition["partition_id"])
            assert new_injector_job["job_id"] != injector_job["job_id"]
            assert new_injector_job["lease_id"] != injector_job["lease_id"]

            # Check that lease is correctly recreated even without job failure due to unsuccessful commit.
            sink_partition = self._get_any_partition("Second")
            sink_job = self._get_partition_job(sink_partition["partition_id"])
            self.client.abort_transaction(sink_job["lease_id"])
            wait(lambda: self._get_partition_job(sink_partition["partition_id"])["lease_id"] != sink_job["lease_id"])

    @pytest.mark.authors(["gryzlov-ad"])
    def test_worker_dies(self):
        self._worker_dies(window_watermarks=False)

    @pytest.mark.authors(["mikari"])
    def test_worker_dies_with_window_progress(self):
        self._worker_dies(window_watermarks=True)

    def _worker_dies(self, window_watermarks):
        pipeline_config_path = self.prepare_pipeline_config(
            select_limit=42, finite=False, window_watermarks=window_watermarks
        )

        data = [{"data": f"hello_{i}"} for i in range(1000)]
        self.client.insert_rows(self.input_queue_path, data[:500])

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            workers_count=2,
            pipeline_binary_args={"--config": pipeline_config_path},
        ) as federation:

            expr = f"data from [{self.output_queue_path}]"
            wait(lambda: len(list(self.client.select_rows(expr))) >= 200, timeout=_WAIT_TIMEOUT)

            federation.workers[0].stop()

            self.client.insert_rows(self.input_queue_path, data[500:])
            wait(lambda: len(list(self.client.select_rows(expr))) >= len(data), timeout=120)
            assert sorted(row["data"] for row in self.client.select_rows(expr)) == sorted(row["data"] for row in data)

            wait(lambda: len(list(self.client.select_rows(f"data from [{self.pipeline_path}/controller_logs]"))) > 0)

    def _get_pipeline_spec(self, spec_type, expected_version=None, **kwargs):
        if spec_type == "spec":
            get_spec_result = self.client.get_pipeline_spec(self.pipeline_path, **kwargs)
        else:
            get_spec_result = self.client.get_pipeline_dynamic_spec(self.pipeline_path, **kwargs)

        if expected_version is not None:
            assert get_spec_result["version"] == expected_version

        return get_spec_result["spec"]

    def _set_pipeline_spec(self, spec_type, spec, **kwargs):
        if spec_type == "spec":
            result = self.client.set_pipeline_spec(self.pipeline_path, spec, **kwargs)
        else:
            result = self.client.set_pipeline_dynamic_spec(self.pipeline_path, spec, **kwargs)
        if isinstance(result, bytes):
            result = json.loads(result)
        return result

    def _remove_pipeline_spec(self, spec_type, **kwargs):
        if spec_type == "spec":
            return self.client.remove_pipeline_spec(self.pipeline_path, **kwargs)
        else:
            return self.client.remove_pipeline_dynamic_spec(self.pipeline_path, **kwargs)

    def _wait_epoch_sync(self):
        def epoch_is_sync():
            global_epoch = self.client.get_flow_view(
                self.pipeline_path, view_path="/state/traverse_data/global/epoch", cache=False
            )
            epoch = self.client.get_flow_view(self.pipeline_path, view_path="/state/epoch", cache=False)
            return epoch == global_epoch and epoch > 0

        wait(epoch_is_sync)

    # TODO(mikari): move to flow api
    def _wait_spec_sync(self):
        def spec_is_sync():
            spec = self.client.get_pipeline_spec(self.pipeline_path)
            dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            execution_spec = self.client.get_flow_view(
                self.pipeline_path, view_path="/state/execution_spec", cache=False
            )
            return (
                execution_spec["pipeline_spec"]["version"] == spec["version"]
                and execution_spec["dynamic_pipeline_spec"]["version"] == dynamic_spec["version"]
            )

        wait(spec_is_sync)

    @pytest.mark.authors(["gryzlov-ad"])
    @pytest.mark.skip(reason="Broken due to schema is unfriendly to is_subdict:-(")
    @pytest.mark.parametrize("spec_type", ["spec", "dynamic_spec"])
    def test_get_set_pipeline_specs(self, spec_type):
        pass

    @pytest.mark.authors(["gryzlov-ad"])
    def test_start_stop_pipeline(self):
        self._start_stop_pipeline(window_watermarks=False)

    @pytest.mark.authors(["mikari"])
    def test_start_stop_pipeline_with_window_progress(self):
        self._start_stop_pipeline(window_watermarks=True)

    def _start_stop_pipeline(self, window_watermarks):
        table = self._prepare_input_messages_for_compaction()
        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            run_pipeline=False,
        ):
            # This test compacts and inspects the "input_messages" table, so it needs the full table.
            pipeline_config = get_yson_config(
                self.prepare_pipeline_config(
                    select_limit=5, finite=False, use_compact_input_messages=False, window_watermarks=window_watermarks
                )
            )
            last_version = 0
            for spec_type in ["spec", "dynamic_spec"]:
                new_version = self._set_pipeline_spec(spec_type, pipeline_config[spec_type], expected_version=0)[
                    "version"
                ]
                assert new_version > 0
                last_version = max(last_version, new_version)

            self.client.start_pipeline(self.pipeline_path)

            data = [{"data": f"world_{i}"} for i in range(10)]
            self.client.insert_rows(self.input_queue_path, data[:5])

            expr = f"data from [{self.output_queue_path}] ORDER BY data LIMIT 100"
            wait(lambda: list(self.client.select_rows(expr)) == data[:5], timeout=_WAIT_TIMEOUT)

            self.client.pause_pipeline(self.pipeline_path)
            wait(lambda: self.client.get_pipeline_state(self.pipeline_path) == "paused")

            with pytest.raises(Exception):
                self._set_pipeline_spec("spec", pipeline_config[spec_type], force=False)

            spec_copy = copy.deepcopy(pipeline_config["spec"])
            spec_copy["computations"]["Second"]["parameters"]["key"] = "value"
            new_version = self._set_pipeline_spec("spec", spec_copy, force=True)["version"]
            assert new_version > last_version
            last_version = new_version
            # epoch could not became synced because pipeline is not executing
            self._wait_spec_sync()

            new_version = self._set_pipeline_spec("spec", pipeline_config["spec"], force=True)["version"]
            assert new_version > last_version

            self.client.start_pipeline(self.pipeline_path)
            wait(lambda: self.client.get_pipeline_state(self.pipeline_path) == "working")

            self.client.insert_rows(self.input_queue_path, data[5:])
            wait(lambda: len(list(self.client.select_rows(expr))) == len(data), timeout=_WAIT_TIMEOUT)
            assert list(self.client.select_rows(expr)) == data

            self.client.stop_pipeline(self.pipeline_path)
            wait(lambda: self.client.get_pipeline_state(self.pipeline_path) == "stopped", timeout=_WAIT_TIMEOUT)

            if window_watermarks:
                attribute = f"{table}/@custom_runtime_data/watermark"
                wait(lambda: self.client.exists(attribute) and self.client.get(attribute)["watermark"] > 0)

        # The controller has stopped publishing, so all three probes use the same GC frontier.
        expected = []
        probes = []
        if window_watermarks:
            rule = self.client.get(attribute)
            assert rule["comparison_operator"] == "less"
            assert rule["column_name"] == "system_timestamp"
            frontier = int(rule["watermark"])
            probes = [
                {
                    "computation_id": "Second",
                    "key": [0],
                    "message_id": f"gc_probe_{offset}",
                    "system_timestamp": yson.YsonUint64(frontier + offset),
                }
                for offset in (-1, 0, 1)
            ]
            self.client.insert_rows(table, probes)
            rows = list(self.client.select_rows(f"message_id, system_timestamp from [{table}]"))
            expected = sorted(row["message_id"] for row in rows if row["system_timestamp"] >= frontier)

        flushed_ids = self._compact_input_messages(table)
        assert flushed_ids
        assert {row["message_id"] for row in probes} <= flushed_ids
        rows = self.client.select_rows(f"message_id from [{table}] order by message_id limit 100")
        assert [row["message_id"] for row in rows] == expected

    def _prepare_input_messages_for_compaction(self):
        table = f"{self.pipeline_path}/input_messages"
        # Keep the below-watermark markers until the test requests compaction.
        self.client.unmount_table(table, sync=True)
        self.client.set(f"{table}/@mount_config/enable_compaction_and_partitioning", False)
        self.client.mount_table(table, sync=True)
        return table

    def _compact_input_messages(self, table):
        # The flush merger applies TTL without the watermark. Enable zero TTL only after the markers are on disk.
        self.client.unmount_table(table, sync=True)
        chunks = set(self.client.get(f"{table}/@chunk_ids"))
        assert chunks
        flushed_ids = {row["message_id"] for row in self.client.read_table(table)}

        self.client.set(f"{table}/@mount_config/max_data_ttl", 0)
        self.client.set(f"{table}/@mount_config/enable_compaction_and_partitioning", True)
        self.client.set(f"{table}/@forced_compaction_revision", 1)
        self.client.mount_table(table, sync=True)
        wait(lambda: chunks.isdisjoint(self.client.get(f"{table}/@chunk_ids")), timeout=_WAIT_TIMEOUT)
        return flushed_ids

    @pytest.mark.authors(["mikari"])
    def test_replay_after_input_messages_compaction(self):
        config = get_yson_config(
            self.prepare_pipeline_config(
                select_limit=1, finite=False, use_compact_input_messages=False, window_watermarks=True
            )
        )
        # The Swift source can advance its offset only after both Second and this sink acknowledge its output.
        held_queue = self.work_yt_path + "/held_queue"
        self.client.create("table", held_queue, attributes={"dynamic": True, "schema": INPUT_QUEUE_SCHEMA})
        self.client.mount_table(held_queue, sync=True)
        computations = config["spec"]["computations"]
        sink = copy.deepcopy(computations["Second"]["sinks"]["queue"])
        sink["input_stream_ids"] = ["first"]
        sink["parameters"]["queue_path"] = f"<cluster=primary>{held_queue}"
        computations["First"]["sinks"] = {"held_queue": sink}
        config["dynamic_spec"]["computations"]["Second"]["parameters"]["desired_partition_count"] = 1
        config_path = self.dump_config_to_log_dir(config, "replay_gc.yson")

        table = self._prepare_input_messages_for_compaction()
        watermark = f"{table}/@custom_runtime_data/watermark/watermark"

        def markers():
            query = f"message_id, system_timestamp from [{table}] where computation_id = 'Second'"
            return list(self.client.select_rows(query))

        def output(queue):
            return sorted(row["data"] for row in self.client.select_rows(f"data from [{queue}]"))

        def offsets():
            return [row["offset"] for row in self.client.select_rows(f"[offset] from [{self.input_consumer_path}]")]

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            workers_count=1,
            pipeline_binary_args={"--config": config_path},
        ) as federation:
            self.client.insert_rows(self.input_queue_path, [{"data": "before"}])
            wait(lambda: offsets() == [1], timeout=_WAIT_TIMEOUT)
            wait(lambda: output(self.output_queue_path) == ["before"], timeout=_WAIT_TIMEOUT)
            (retired,) = markers()
            wait(
                lambda: self.client.exists(watermark) and self.client.get(watermark) > retired["system_timestamp"],
                timeout=_WAIT_TIMEOUT,
            )

            self.client.unmount_table(held_queue, sync=True)
            self.client.insert_rows(self.input_queue_path, [{"data": "pending"}])
            expected = ["before", "pending"]
            wait(lambda: output(self.output_queue_path) == expected, timeout=_WAIT_TIMEOUT)
            (pending,) = [row for row in markers() if row["message_id"] != retired["message_id"]]
            wait(lambda: self.client.get(watermark) >= pending["system_timestamp"], timeout=_WAIT_TIMEOUT)

            flushed_ids = self._compact_input_messages(table)
            assert {retired["message_id"], pending["message_id"]} <= flushed_ids
            assert self.client.get(f"{table}/@chunk_ids")
            assert markers() == [pending]
            assert self.client.get(watermark) == pending["system_timestamp"]
            assert offsets() == [1]

            old_job = self._get_any_partition("Second")["current_job_id"]
            federation.workers[0].restart()

            def replay_used_marker():
                job = self._get_any_partition("Second").get("current_job_id")
                if not job or job == old_job:
                    return False
                # The new job must recognize this message by its durable marker.
                with (Path(self.path_to_flow_logs) / "Worker_0_Stderr.log").open("rb") as log:
                    return any(
                        b"filtered by InputMessages" in line
                        and pending["message_id"].encode() in line
                        and job.encode() in line
                        for line in log
                    )

            wait(replay_used_marker, timeout=_WAIT_TIMEOUT, ignore_exceptions=True)
            assert offsets() == [1]
            self.client.mount_table(held_queue, sync=True)
            wait(lambda: offsets() == [2], timeout=_WAIT_TIMEOUT)
            self.client.stop_pipeline(self.pipeline_path)
            self.wait_pipeline_state("stopped", timeout=_WAIT_TIMEOUT)
            assert output(self.output_queue_path) == expected
            assert output(held_queue) == expected

    @pytest.mark.authors(["mikari"])
    def test_publishes_commit_window_watermark(self):
        config = get_yson_config(self.prepare_pipeline_config(select_limit=5, finite=False, window_watermarks=True))
        spec = config["spec"]
        spec["streams"]["forwarded"] = copy.deepcopy(spec["streams"]["first"])
        spec["computations"]["Forward"] = {
            "computation_class_name": "NYT::NFlow::TSwiftPassthroughComputation",
            "group_by_schema": spec["computations"]["Second"]["group_by_schema"],
            "input_stream_ids": ["first"],
            "output_stream_ids": ["forwarded"],
        }
        spec["computations"]["Second"]["input_stream_ids"] = ["forwarded"]
        config["dynamic_spec"]["computations"]["Forward"] = {
            "batch_duration": 3000,
            "parameters": {"desired_partition_count": 1},
        }
        config = self.dump_config_to_log_dir(config, "window_progress.yson")
        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            pipeline_binary_args={"--config": config},
        ) as federation:
            row = {"data": "commit window"}
            self.client.insert_rows(self.input_queue_path, [row])
            wait(
                lambda: list(self.client.select_rows(f"data from [{self.output_queue_path}] limit 2")) == [row],
                timeout=_WAIT_TIMEOUT,
            )

            def output_watermark_published():
                state = self.client.get_flow_view(self.pipeline_path, view_path="/state", cache=False)
                output = state.get("progress", {}).get("streams", {}).get("output", {})
                progress = output.get("progress", {})
                streams = state.get("progress", {}).get("streams", {})
                upstream = streams.get("first", {}).get("progress", {})
                forwarded = streams.get("forwarded", {}).get("progress", {})
                return 0 < progress.get("event_watermark", 0) <= output.get("time", 0) >> 30 and 0 < forwarded.get(
                    "system_watermark", 0
                ) <= upstream.get("system_watermark", 0)

            wait(output_watermark_published, timeout=_WAIT_TIMEOUT)

            def event_watermark():
                return self.client.get_flow_view(
                    self.pipeline_path, view_path="/state/progress/streams/output/progress/event_watermark", cache=False
                )

            before_restart = event_watermark()
            federation.controllers[0].restart()
            self.client.insert_rows(self.input_queue_path, [{"data": "after controller restart"}])
            wait(lambda: event_watermark() > before_restart, timeout=_WAIT_TIMEOUT, ignore_exceptions=True)
            self.client.stop_pipeline(self.pipeline_path)
            wait(lambda: self.client.get_pipeline_state(self.pipeline_path) == "stopped", timeout=_WAIT_TIMEOUT)
            self.client.start_pipeline(self.pipeline_path)
            self.client.insert_rows(self.input_queue_path, [{"data": "after restart"}])
            wait(
                lambda: list(self.client.select_rows(f"data from [{self.output_queue_path}] order by data limit 4"))
                == [{"data": "after controller restart"}, {"data": "after restart"}, row],
                timeout=_WAIT_TIMEOUT,
            )
            wait(output_watermark_published, timeout=_WAIT_TIMEOUT)

    @pytest.mark.authors(["pechatnov"])
    @pytest.mark.parametrize("window_watermarks", [False, True])
    def test_watermark_advancing_when_source_is_unavailable(self, window_watermarks):
        pipeline_config_path = self.prepare_pipeline_config(select_limit=5, window_watermarks=window_watermarks)

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):

            def get_times():
                streams = self.client.get_flow_view(
                    self.pipeline_path, view_path="/state/traverse_data/computations/First/streams", cache=False
                )
                return {
                    "event_watermark": int(streams["first"]["event_watermark"]),
                    "time": int(streams["queue"]["system_watermark"]),
                }

            def write_row_and_check():
                self.client.insert_rows(self.input_queue_path, [{"data": "hello_world"}])
                times = get_times()
                now = int(time.time())
                time_lag = now - times["time"]
                time_threshold = 4
                event_time_lag = now - times["event_watermark"]
                event_time_threshold = 9
                logging.info(
                    "Row is written (Now: %d, "
                    "Time: %d, TimeLag: %d, TimeThreshold: %d, "
                    "EventWatermark: %d, EventTimeLag: %d, EventTimeThreshold: %d)",
                    now,
                    times["time"],
                    time_lag,
                    time_threshold,
                    times["event_watermark"],
                    event_time_lag,
                    event_time_threshold,
                )
                # Check that time lag and watermark lag is small enough.
                return time_lag <= time_threshold and event_time_lag <= event_time_threshold

            def check_watermark_advancing():
                times = get_times()
                now = int(time.time())
                time_lag = now - times["time"]
                time_lower_threshold = 5
                event_time_lag = now - times["event_watermark"]
                event_time_lower_threshold = 5
                event_time_upper_threshold = 9
                logging.info(
                    "Check watermark advancing (Now: %d, "
                    "TimeWatermark: %d, TimeLag: %d, TimeLowerThreshold: %d, "
                    "EventWatermark: %d, EventTimeLag: %d, EventTimeLowerThreshold: %d, EventTimeUpperThreshold: %d)",
                    now,
                    times["time"],
                    time_lag,
                    time_lower_threshold,
                    times["event_watermark"],
                    event_time_lag,
                    event_time_lower_threshold,
                    event_time_upper_threshold,
                )
                # Check that time lag is high and event time lag is small enough.
                return event_time_lower_threshold <= event_time_lag <= event_time_upper_threshold
                # TODO: how to check that no reading has place?
                # return time_lag >= time_lower_threshold and event_time_lower_threshold <= event_time_lag <= event_time_upper_threshold

            # Ensure pipeline is in normal mode.
            wait(write_row_and_check, timeout=_WAIT_TIMEOUT)

            self.client.unmount_table(self.input_queue_path, sync=True)

            # Ensure watermark is increased.
            wait(check_watermark_advancing, timeout=_WAIT_TIMEOUT)
            # Wait to increase watermark lag to high value if watermark advancing doesn't work.
            time.sleep(5)
            # Ensure watermark is advancing.
            wait(check_watermark_advancing, timeout=_WAIT_TIMEOUT)

            # Prove the watermark advanced because the source was recognised as unavailable rather than for
            # some unrelated reason. The verdict itself is read instead of the job's retryable errors: once
            # the controller declares the availability group unavailable, those errors are deliberately
            # silenced, so their absence says nothing.
            streams_when_unmounted = self.client.get_flow_view(
                self.pipeline_path, view_path="/state/traverse_data/computations/First/streams", cache=False
            )
            unavailable_instant = streams_when_unmounted["queue"]["inflight_metrics"].get("unavailable_instant")
            logging.info("Source unavailability verdict (UnavailableInstant: %s)", unavailable_instant)

            self.client.mount_table(self.input_queue_path, sync=True)

            # Ensure pipeline is recovered.
            wait(write_row_and_check, timeout=_WAIT_TIMEOUT)

            # Intentionally do minor check after major checks.
            assert unavailable_instant


class TestTableInjectorWithRemoteQueue(TestTableInjectorBase):
    USE_REMOTE_INPUT_QUEUE = True

    @pytest.mark.authors(["pechatnov"])
    def test_simple(self):
        data = [{"data": f"hello_{str(i) * (i + 1)}"} for i in range(10)]
        pipeline_config_path = self.prepare_pipeline_config(select_limit=len(data))

        self.cluster_name_to_client[self.input_queue_cluster_name].insert_rows(self.input_queue_path, data)

        with self.start_flow_process_federation(
            node_config=get_yson_config(NODE_CONFIG_PATH),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):
            self.wait_pipeline_state("completed", timeout=180)

            expr = f"data from [{self.output_queue_path}] ORDER BY data LIMIT 100"
            wait(lambda: len(list(self.client.select_rows(expr))) == len(data), timeout=_WAIT_TIMEOUT)
            assert list(self.client.select_rows(expr)) == data

            expr = f"* from [{self.input_consumer_path}] LIMIT 100"
            offsets = list(self.client.select_rows(expr))
            assert len(offsets) == 1
            assert offsets[0]["queue_cluster"] == self.input_queue_cluster_name
            assert offsets[0]["queue_path"] == self.input_queue_path
            assert offsets[0]["partition_index"] == 0
            assert offsets[0]["offset"] == len(data)
