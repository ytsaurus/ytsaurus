from pathlib import Path

import pytest
import yatest.common

from yt.common import wait
from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase
from yt.yt.flow.library.python.integration_test_base.yt_sync_preset import run_yt_sync


class TestSwiftTimerReplay(FlowTestBase):
    FLOW_BINARY_PATH = yatest.common.binary_path(f"{yatest.common.context.project_path}/pipeline/pipeline")

    @staticmethod
    def lines(path):
        contents = path.read_text() if path.exists() else ""
        return contents.splitlines() if contents.endswith("\n") else []

    def timer_rows(self, backend):
        table = "timer_pages" if backend == "paged" else "timers"
        return list(self.client.select_rows(f"* from [{self.pipeline_path}/{table}]"))

    def partitions(self):
        layout = self.client.get_flow_view(
            self.pipeline_path, view_path="/state/execution_spec/layout/partitions", cache=False
        )
        return {key: value for key, value in layout.items() if value["computation_id"] == "timer_map"}

    def consumer_offsets(self):
        return {
            row["partition_index"]: row["offset"]
            for row in self.client.select_rows(f"[partition_index], [offset] from [{self.work_yt_path}/consumer]")
        }

    def prepare(self, backend, marker):
        schema = [
            {"name": "key", "type": "uint64", "required": True},
            {"name": "event_time", "type": "uint64"},
        ]
        queue_schema = schema + [
            {"name": "$timestamp", "type": "uint64"},
            {"name": "$cumulative_data_weight", "type": "int64"},
        ]
        run_yt_sync(
            "primary",
            self.work_yt_path,
            add_input_queue_and_consumer=True,
            input_queue_schema=queue_schema,
            input_queue_tablet_count=1,
            add_output_queue=True,
            output_queue_schema=queue_schema,
        )
        self.client.insert_rows(
            f"{self.work_yt_path}/input_queue", [{"key": 10, "event_time": 100, "$tablet_index": 0}]
        )
        config = {
            "spec": {
                "computations": {
                    "reader": {
                        "computation_class_name": "NYT::NFlow::TSwiftPassthroughOrderedSourceComputation",
                        "output_stream_ids": ["input"],
                        "source_streams": {
                            "queue": {
                                "source_class_name": "NYT::NFlow::TQueueSource",
                                "parameters": {
                                    "queue_path": f"<cluster=primary>{self.work_yt_path}/input_queue",
                                    "consumer_path": f"<cluster=primary>{self.work_yt_path}/consumer",
                                    "finite": True,
                                },
                            },
                        },
                        "watermark_strategy": {"event_timestamp_assigner": {"column": "event_time"}},
                    },
                    "timer_map": {
                        "computation_class_name": "NYT::NFlow::NSwiftTimerReplayTest::TTimerMap",
                        "group_by_schema": [{"name": "key", "type": "uint64", "required": True}],
                        "input_stream_ids": ["input"],
                        "output_stream_ids": ["output"],
                        "timer_store_backend": backend,
                        "timer_page_size": 16,
                        "timer_streams": {"timer": {"time_type": "event_time", "deduplicate_equal_timestamps": False}},
                        "streams_dependency": {"timer": ["input"], "output": ["input"]},
                        "parameters": {"marker_path": str(marker)},
                    },
                    "writer": {
                        "computation_class_name": "NYT::NFlow::NSwiftTimerReplayTest::TWriter",
                        "group_by_schema": [{"name": "key", "type": "uint64", "required": True}],
                        "input_stream_ids": ["output"],
                        "output_stream_ids": ["sink"],
                        "parameters": {"marker_path": str(marker)},
                        "sinks": {
                            "queue": {
                                "sink_class_name": "NYT::NFlow::TSyncQueueSink",
                                "input_stream_ids": ["sink"],
                                "parameters": {"queue_path": f"<cluster=primary>{self.work_yt_path}/output_queue"},
                            },
                        },
                    },
                },
                "streams": {name: {"schema": schema} for name in ("input", "output", "sink")},
            },
            "dynamic_spec": {
                "computations": {
                    name: {"batch_duration": 100, "parameters": {"desired_partition_count": 1}}
                    for name in ("timer_map", "writer")
                },
            },
        }
        config["dynamic_spec"]["computations"]["timer_map"]["timer_store"] = {"timer_write_multiplier": 1}
        self.patch_config(config)
        return self.dump_config_to_log_dir(config, "pipeline.yson")

    @pytest.mark.authors(["thenewone"])
    @pytest.mark.parametrize("backend", ["paged", "in_memory"])
    @pytest.mark.parametrize("split", [False, True], ids=["own_family", "inherited_family"])
    def test_committed_timer_survives_input_replay(self, backend, split):
        marker = Path(self.path_to_flow_logs) / "replay"
        config = self.prepare(backend, marker)
        attempts_path = Path(str(marker) + ".attempts")
        committed_path = Path(str(marker) + ".committed")
        fired_path = Path(str(marker) + ".fired")
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config}, start_watcher_thread=False
        ) as federation:
            wait(lambda: len(self.lines(committed_path)) == 1, timeout=90)
            wait(lambda: self.lines(Path(str(marker) + ".writer")), timeout=90)
            before = self.timer_rows(backend)
            assert len(before) == 1
            assert self.lines(fired_path) == []
            assert self.consumer_offsets() in ({}, {0: 0})
            first_id, first_partition, first_job = self.lines(attempts_path)[0].split()

            federation.workers[0].kill()
            if split:
                dynamic = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
                dynamic["spec"]["computations"]["timer_map"]["parameters"]["desired_partition_count"] = 2
                self.client.set_pipeline_dynamic_spec(
                    self.pipeline_path, dynamic["spec"], expected_version=dynamic["version"]
                )

                def split_is_planned():
                    partitions = self.partitions()
                    return (
                        partitions.get(first_partition, {}).get("state") == "interrupting"
                        and sum(partition["state"] == "executing" for partition in partitions.values()) == 2
                    )

                wait(split_is_planned, timeout=90)
            federation.workers[0].restart()

            wait(lambda: len(self.lines(attempts_path)) == 2, timeout=90)
            replay_id, replay_partition, replay_job = self.lines(attempts_path)[1].split()
            assert replay_id == first_id
            assert replay_job != first_job
            assert (replay_partition != first_partition) == split
            assert self.lines(fired_path) == []
            Path(str(marker) + ".register").touch()
            wait(lambda: len(self.lines(committed_path)) == 2, timeout=90)
            after = self.timer_rows(backend)
            expected_copies = 2 if backend == "paged" and split else 1
            assert len(after) == expected_copies
            assert all(row["message_id"] == before[0]["message_id"] for row in after)
            assert self.lines(fired_path) == []

            Path(str(marker) + ".deliver").touch()
            self.wait_pipeline_state("completed", timeout=120)
            wait(lambda: self.consumer_offsets() == {0: 1}, timeout=60)
            assert len(self.lines(fired_path)) == expected_copies
            assert self.timer_rows(backend) == []
            output = list(self.client.select_rows(f"key, event_time from [{self.work_yt_path}/output_queue]"))
            assert output == [{"key": 10, "event_time": 100}]
