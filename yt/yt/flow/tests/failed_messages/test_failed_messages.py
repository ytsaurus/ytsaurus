import copy
import os
import time

import pytest

import yatest.common
import yt.wrapper

from yt.common import wait

from yt.yt.flow.library.python.bullied_process import ProblemsConfig
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase
from yt.yt.flow.library.python.integration_test_base.yt_sync_preset import run_yt_sync
from yt.yt.flow.library.python.queue import batching_write_rows

SCHEMA = [
    {"name": "event_id", "type": "int64"},
    {"name": "key", "type": "uint64"},
    {"name": "value", "type": "int64"},
    {"name": "event_timestamp", "type": "uint64"},
]
EVENT_COUNT = 240
EVENT_TIMESTAMP = 1700000000
TABLET_COUNT = 3


def serialize_test_payload(event_id, key, value):
    # Serialized unversioned row for the four integer columns of SCHEMA.
    def varuint(number):
        result = bytearray()
        while number >= 128:
            result.append((number & 127) | 128)
            number >>= 7
        result.append(number)
        return result

    row = bytearray([0, len(SCHEMA)])
    for index, (column, number) in enumerate(zip(SCHEMA, (event_id, key, value, EVENT_TIMESTAMP + event_id))):
        signed = column["type"] == "int64"
        row.extend((index, 3 if signed else 4))
        row.extend(varuint(((number << 1) ^ (number >> 63)) if signed else number))
    return bytes(row)


def input_rows(begin, end):
    return [
        {
            "event_id": event_id,
            "key": event_id % 5,
            "value": -1 if event_id % 3 == 0 else event_id,
            "event_timestamp": EVENT_TIMESTAMP + event_id,
            "$tablet_index": event_id % TABLET_COUNT,
        }
        for event_id in range(begin, end)
    ]


class TestFailedMessages(FlowTestBase):
    FLOW_BINARY_PATH = yatest.common.binary_path(f"{yatest.common.context.project_path}/pipeline/pipeline")
    DRIVER_BACKEND = "rpc"

    def setup_method(self, method):
        super().setup_method(method)
        self.input_queue = f"{self.work_yt_path}/input_queue"
        self.output_queue = f"{self.work_yt_path}/output_queue"
        self.failed_messages = f"{self.pipeline_path}/failed_messages"

    def prepare_queues(self, tablet_count=TABLET_COUNT):
        run_yt_sync(
            "primary",
            self.work_yt_path,
            add_input_queue_and_consumer=True,
            input_queue_schema=SCHEMA
            + [
                {"name": "$timestamp", "type": "uint64"},
                {"name": "$cumulative_data_weight", "type": "int64"},
            ],
            input_queue_tablet_count=tablet_count,
            add_output_queue=True,
            output_queue_schema=SCHEMA,
        )

    def prepare_config(self, progress_mode):
        config = get_yson_config(
            yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline/pipeline.yson")
        )
        config["spec"]["computations"]["reader"]["source_streams"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster=primary>{self.input_queue}",
                "consumer_path": f"<cluster=primary>{self.work_yt_path}/consumer",
            }
        )
        config["spec"]["computations"]["capture"]["sinks"]["queue"]["parameters"]["queue_path"] = self.output_queue
        self.patch_config(config)
        config["spec"]["experimental_progress_mode"] = progress_mode
        return self.dump_config_to_log_dir(config, "pipeline.yson")

    def prepare_source_config(self, progress_mode, enabled=True):
        config = get_yson_config(self.prepare_config(progress_mode))
        source = config["spec"]["computations"]["reader"]
        source["computation_class_name"] = "NYT::NFlow::TProcessFunctionTransformOrderedSourceComputation"
        source["processing_function"] = "NYT::NFlow::NFailedMessagesTest::TCaptureFunction"
        source["output_stream_ids"] = ["output"]
        source["sinks"] = config["spec"]["computations"]["capture"]["sinks"]
        config["spec"]["computations"] = {"capture": source}
        config["dynamic_spec"]["computations"].pop("reader")
        config["spec"]["streams"].pop("input")
        config["spec"]["failure_handler"]["enabled"] = enabled
        config["dynamic_spec"]["throttlers"] = {"failed_messages": {"limit": 1000.0}}
        return self.dump_config_to_log_dir(config, "source_pipeline.yson")

    def write_input(self, begin, end):
        batching_write_rows(input_rows(begin, end), lambda batch: self.client.insert_rows(self.input_queue, batch), 100)

    def read_failures(self):
        return sorted(
            self.client.select_rows(
                f"* from [{self.failed_messages}]", format=yt.wrapper.format.YsonFormat(encoding=None)
            ),
            key=lambda row: (row[b"computation_id"], row[b"message_id"], row[b"stream_id"], row[b"key"]),
        )

    def check_results(self, event_count, stream_specs, flow_core_target):
        failures = self.read_failures()
        failed_ids = [row[b"diagnostic"][b"error"][b"attributes"][b"event_id"] for row in failures]
        assert sorted(failed_ids) == list(range(0, event_count, 3))
        for row, event_id in zip(failures, failed_ids):
            assert row[b"computation_id"] == b"capture"
            assert row[b"stream_id"] == b"input"
            assert row[b"key"][-1] == event_id % 5
            assert row[b"message_id"]
            assert row[b"payload"]
            assert row[b"event_timestamp"] == EVENT_TIMESTAMP + event_id
            assert row[b"failed_at"] > 0
            assert row[b"replay_attempts"] == 0
            assert row[b"diagnostic"][b"partition_id"]
            assert row[b"diagnostic"][b"worker_id"]
            assert row[b"diagnostic"][b"flow_core_target"] == flow_core_target.encode()
            assert row[b"diagnostic"][b"error"][b"message"] == b"Invalid input value"
            assert str(row[b"stream_spec_id"]) in stream_specs
            schema = stream_specs[str(row[b"stream_spec_id"])]["schema"]
            assert [(column["name"], column["type"]) for column in schema] == [
                (column["name"], column["type"]) for column in SCHEMA
            ]

        output = list(self.client.select_rows(f"event_id, key, value, event_timestamp from [{self.output_queue}]"))
        expected = [row for row in input_rows(0, event_count) if row["value"] >= 0]
        for row in expected:
            del row["$tablet_index"]
        assert sorted(output, key=lambda row: row["event_id"]) == expected

    def check_repair_and_discard(self):
        import yt.yson as yson

        failures = self.read_failures()
        repaired_path = f"{self.pipeline_path}/repaired_messages"

        def argument(row):
            return {name: row[name.encode()] for name in ("computation_id", "message_id")}

        def execute(action, args):
            return self.client.flow_execute(self.pipeline_path, action + "-failed-message", flow_argument=args)

        available = [row for row in failures if row.get(b"replay_status") not in (b"Queued", b"Repaired", b"Discarded")]
        first, second = available[:2]
        event_id = first[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
        repair = argument(first)
        repair["payload"] = serialize_test_payload(event_id, event_id % 5, 42)
        repair["event_timestamp"] = yson.YsonUint64(EVENT_TIMESTAMP + 1000)
        invalid = dict(repair, payload=serialize_test_payload(event_id, (event_id + 1) % 5, 42))
        with pytest.raises(yt.wrapper.YtError, match="preserve the grouping key"):
            execute("repair", invalid)
        for changed_identity in ({"stream_id": b"missing"}, {"computation_id": b"missing"}, {"message_id": b"missing"}):
            with pytest.raises(yt.wrapper.YtError):
                execute("repair", dict(repair, **changed_identity))
        assert self.read_failures() == failures
        assert list(self.client.select_rows(f"* from [{repaired_path}]")) == []

        assert execute("repair", repair)["replay_status"] == "Queued"
        after_repair = self.read_failures()
        assert execute("repair", repair)["replay_status"] == "Queued"
        assert self.read_failures() == after_repair
        repaired = list(
            self.client.select_rows(f"* from [{repaired_path}]", format=yt.wrapper.format.YsonFormat(encoding=None))
        )
        assert len(repaired) == 1
        for name in (b"computation_id", b"stream_id", b"key", b"message_id", b"stream_spec_id"):
            assert repaired[0][name] == first[name]
        assert repaired[0][b"event_timestamp"] == EVENT_TIMESTAMP + 1000
        assert repaired[0][b"payload"] == repair["payload"]
        assert repaired[0][b"payload"] != first[b"payload"]
        with pytest.raises(yt.wrapper.YtError):
            execute("discard", argument(first))
        with pytest.raises(yt.wrapper.YtError):
            execute("repair", dict(repair, event_timestamp=yson.YsonUint64(EVENT_TIMESTAMP + 1001)))
        assert self.read_failures() == after_repair

        assert execute("discard", argument(second))["replay_status"] == "Discarded"
        after_discard = self.read_failures()
        assert execute("discard", argument(second))["replay_status"] == "Discarded"
        assert self.read_failures() == after_discard
        changed = {row[b"message_id"]: row for row in after_discard}
        assert changed[first[b"message_id"]][b"repair_payload"] == repaired[0][b"payload"]
        for original in (first, second):
            row = changed[original[b"message_id"]]
            assert row[b"payload"] == original[b"payload"]
            assert row[b"diagnostic"] == original[b"diagnostic"]
            assert row[b"replay_attempts"] == 0
        for action in ("repair", "discard"):
            permission = self.client.flow_execute(
                self.pipeline_path,
                "get-command-required-permission",
                flow_argument={"command": action + "-failed-message"},
            )
            assert permission == {"permission": ["write"]}

        removed = dict(first)
        removed[b"computation_id"] = b"removed_computation"
        self.client.insert_rows(
            f"{self.pipeline_path}/failed_messages",
            [removed],
            format=yt.wrapper.format.YsonFormat(encoding=None),
        )
        assert execute("discard", argument(removed))["replay_status"] == "Discarded"
        assert execute("discard", argument(removed))["replay_status"] == "Discarded"

        third = available[2]
        duplicate_key = dict(third)
        duplicate_key[b"key"] = [yson.YsonUint64(100)]
        duplicate_stream = dict(third)
        duplicate_stream[b"stream_id"] = b"removed_stream"
        self.client.insert_rows(
            f"{self.pipeline_path}/failed_messages",
            [duplicate_key, duplicate_stream],
            format=yt.wrapper.format.YsonFormat(encoding=None),
        )
        before_ambiguous_action = self.read_failures()
        for action in ("repair", "discard"):
            selector = argument(third)
            if action == "repair":
                selector["payload"] = repair["payload"]
            with pytest.raises(yt.wrapper.YtError, match="Several failed messages match"):
                execute(action, selector)
        for filters in ({"stream_id": third[b"stream_id"]}, {"key": third[b"key"]}):
            with pytest.raises(yt.wrapper.YtError, match="Several failed messages match"):
                execute("discard", dict(argument(third), **filters))
        assert self.read_failures() == before_ambiguous_action
        assert (
            list(
                self.client.select_rows(f"* from [{repaired_path}]", format=yt.wrapper.format.YsonFormat(encoding=None))
            )
            == repaired
        )
        assert (
            execute("discard", dict(argument(third), stream_id=duplicate_stream[b"stream_id"]))["replay_status"]
            == "Discarded"
        )
        assert execute("discard", dict(argument(third), key=duplicate_key[b"key"]))["replay_status"] == "Discarded"
        full_key = dict(argument(third), stream_id=third[b"stream_id"], key=third[b"key"])
        assert execute("discard", full_key)["replay_status"] == "Discarded"
        self.check_binary_action_selectors(available[-1])

    def check_binary_action_selectors(self, original):
        import yt.yson as yson

        event_id = original[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
        payload = serialize_test_payload(event_id, event_id % 5, 42)
        repaired_path = f"{self.pipeline_path}/repaired_messages"
        for action in ("repair", "discard"):
            for selector in ("short", "stream", "key", "full"):
                message_id = f"{action}-{selector}".encode() + b"\0\xff"
                failure = dict(original)
                failure[b"message_id"] = message_id
                self.client.insert_rows(
                    self.failed_messages,
                    [failure],
                    format=yt.wrapper.format.YsonFormat(encoding=None),
                )
                argument = {"computation_id": original[b"computation_id"], "message_id": message_id}
                if selector in ("stream", "full"):
                    argument["stream_id"] = original[b"stream_id"]
                if selector in ("key", "full"):
                    argument["key"] = original[b"key"]
                if action == "repair":
                    argument.update(payload=payload, event_timestamp=yson.YsonUint64(EVENT_TIMESTAMP + 1000))
                expected_status = "Queued" if action == "repair" else "Discarded"
                result = self.client.flow_execute(
                    self.pipeline_path, action + "-failed-message", flow_argument=argument
                )
                assert result == {"replay_status": expected_status}
                failed = next(row for row in self.read_failures() if row[b"message_id"] == message_id)
                assert failed[b"replay_status"] == expected_status.encode()
                assert failed[b"replay_action"] == action.capitalize().encode()
                assert failed[b"payload"] == original[b"payload"]
                repaired = [
                    row
                    for row in self.client.select_rows(
                        f"* from [{repaired_path}]", format=yt.wrapper.format.YsonFormat(encoding=None)
                    )
                    if row[b"message_id"] == message_id
                ]
                if action == "repair":
                    assert len(repaired) == 1
                    for name in (b"computation_id", b"stream_id", b"key", b"stream_spec_id"):
                        assert repaired[0][name] == original[name]
                    assert repaired[0][b"event_timestamp"] == EVENT_TIMESTAMP + 1000
                    assert repaired[0][b"payload"] == failed[b"repair_payload"] == payload
                    assert repaired[0][b"payload"] != original[b"payload"]
                else:
                    assert repaired == []

    def check_replay_and_restart(self, federation):
        import yt.yson as yson

        repaired_path = f"{self.pipeline_path}/repaired_messages"

        def repair(row, value):
            event_id = row[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
            return self.client.flow_execute(
                self.pipeline_path,
                "repair-failed-message",
                flow_argument={
                    "computation_id": row[b"computation_id"],
                    "message_id": row[b"message_id"],
                    "payload": serialize_test_payload(event_id, event_id % 5, value),
                    "event_timestamp": yson.YsonUint64(EVENT_TIMESTAMP + 1000),
                },
            )

        def completed(original):
            return any(
                row[b"message_id"] == original[b"message_id"] and row.get(b"replay_status") == b"Repaired"
                for row in self.read_failures()
            )

        def start_pipeline():
            self.client.start_pipeline(self.pipeline_path)
            return True

        first, second = self.read_failures()[:2]
        assert repair(first, -2) == {"replay_status": "Queued"}
        wait(start_pipeline, timeout=120, ignore_exceptions=True)
        dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
        wait(
            lambda: any(
                row[b"message_id"] == first[b"message_id"] and row.get(b"replay_status") == b"Failed"
                for row in self.read_failures()
            ),
            timeout=120,
        )
        recaptured = next(row for row in self.read_failures() if row[b"message_id"] == first[b"message_id"])
        assert len(self.read_failures()) == EVENT_COUNT // 3
        assert recaptured[b"replay_attempts"] == 1
        assert recaptured[b"payload"] != first[b"payload"]
        assert recaptured[b"event_timestamp"] == EVENT_TIMESTAMP + 1000
        assert list(self.client.select_rows(f"* from [{repaired_path}]")) == []
        assert repair(first, 42) == {"replay_status": "Queued"}
        wait(lambda: completed(first), timeout=120)
        # Ordinary input continues after the repair-only epoch, with no deduplication acknowledgements for it.
        self.write_input(EVENT_COUNT, EVENT_COUNT + 12)
        wait(lambda: len(self.read_failures()) == EVENT_COUNT // 3 + 4, timeout=120)
        wait(
            lambda: len(list(self.client.select_rows(f"* from [{self.output_queue}]"))) == EVENT_COUNT * 2 // 3 + 9,
            timeout=120,
        )

        assert self.client.get_pipeline_dynamic_spec(self.pipeline_path) == dynamic_spec
        self.client.pause_pipeline(self.pipeline_path)
        self.wait_pipeline_state("paused", timeout=120)
        paused_dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
        assert repair(second, 43) == {"replay_status": "Queued"}
        assert self.client.get_pipeline_dynamic_spec(self.pipeline_path) == paused_dynamic_spec
        assert len(list(self.client.select_rows(f"* from [{repaired_path}]"))) == 1
        for process in [*federation.controllers, *federation.workers]:
            process.restart(soft=True)

        wait(start_pipeline, timeout=120, ignore_exceptions=True)
        wait(lambda: completed(second), timeout=120)
        wait(
            lambda: len(list(self.client.select_rows(f"* from [{self.output_queue}]"))) == EVENT_COUNT * 2 // 3 + 10,
            timeout=120,
        )
        assert self.client.get_pipeline_dynamic_spec(self.pipeline_path)["spec"] == dynamic_spec["spec"]
        self.client.stop_pipeline(self.pipeline_path)
        self.wait_pipeline_state("stopped", timeout=120)

        assert list(self.client.select_rows(f"* from [{repaired_path}]")) == []
        audit = {row[b"message_id"]: row for row in self.read_failures()}
        expected = [row for row in input_rows(0, EVENT_COUNT + 12) if row["value"] >= 0]
        for original, value, attempts in ((recaptured, 42, 2), (second, 43, 1)):
            row = audit[original[b"message_id"]]
            assert row[b"payload"] == original[b"payload"]
            assert row[b"diagnostic"] == original[b"diagnostic"]
            assert row[b"replay_status"] == b"Repaired"
            assert row[b"replay_attempts"] == attempts
            assert row[b"replay_at"] > 0
            event_id = original[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
            expected.append(dict(input_rows(event_id, event_id + 1)[0], value=value))
        for row in expected:
            del row["$tablet_index"]
        output = list(self.client.select_rows(f"event_id, key, value, event_timestamp from [{self.output_queue}]"))
        assert sorted(output, key=lambda row: row["event_id"]) == sorted(expected, key=lambda row: row["event_id"])
        states = self.client.read_states(self.pipeline_path, computation_id="capture", limit=100)
        assert sum(row["states"]["/success_count"] for row in states["key_states"]) == len(expected)

    def check_batched_replay(self):
        def wait_dynamic_spec_sync(version):
            wait(
                lambda: self.client.get_flow_view(
                    self.pipeline_path,
                    view_path="/state/execution_spec/dynamic_pipeline_spec/version",
                    cache=False,
                )
                == version,
                timeout=120,
            )

        repaired_path = f"{self.pipeline_path}/repaired_messages"
        candidates = [row for row in self.read_failures() if row[b"key"][-1] == 0 and not row.get(b"replay_status")][
            :10
        ]
        assert len(candidates) == 10
        original_output_count = len(list(self.client.select_rows(f"* from [{self.output_queue}]")))
        self.client.start_pipeline(self.pipeline_path)
        self.wait_pipeline_state("working", timeout=120)

        for limit, row_limit, batch in ((8, 2, candidates[:8]), (2, 8, candidates[8:])):
            dynamic = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
            dynamic["spec"].setdefault("failure_handler", {}).update(
                {"repaired_messages_max_rows_per_read": limit, "repaired_messages_poll_period": "2s"}
            )
            dynamic["spec"]["computations"]["capture"].update(
                {"max_rows_per_batch": row_limit, "max_bytes_per_batch": 1024 * 1024}
            )
            result = self.client.set_pipeline_dynamic_spec(
                self.pipeline_path, dynamic["spec"], expected_version=dynamic["version"]
            )
            wait_dynamic_spec_sync(result["version"])
            for row in batch:
                event_id = row[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
                assert self.client.flow_execute(
                    self.pipeline_path,
                    "repair-failed-message",
                    flow_argument={
                        "computation_id": row[b"computation_id"],
                        "message_id": row[b"message_id"],
                        "payload": serialize_test_payload(event_id, 0, 44),
                    },
                ) == {"replay_status": "Queued"}
            ids = {row[b"message_id"] for row in batch}
            wait(
                lambda: sum(
                    row[b"message_id"] in ids and row.get(b"replay_status") == b"Repaired"
                    for row in self.read_failures()
                )
                == len(batch),
                timeout=120,
            )
        wait(
            lambda: len(list(self.client.select_rows(f"* from [{self.output_queue}]"))) == original_output_count + 10,
            timeout=120,
        )
        assert list(self.client.select_rows(f"* from [{repaired_path}]")) == []
        ids = {row[b"message_id"] for row in candidates}
        assert all(row[b"replay_attempts"] == 1 for row in self.read_failures() if row[b"message_id"] in ids)
        dynamic = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
        dynamic["spec"]["failure_handler"].update(
            {"repaired_messages_max_rows_per_read": 1, "repaired_messages_poll_period": "60s"}
        )
        dynamic["spec"]["computations"]["capture"].update(
            {"max_rows_per_batch": 1000, "max_bytes_per_batch": 10 * 1024 * 1024}
        )
        result = self.client.set_pipeline_dynamic_spec(
            self.pipeline_path, dynamic["spec"], expected_version=dynamic["version"]
        )
        wait_dynamic_spec_sync(result["version"])
        self.client.stop_pipeline(self.pipeline_path)
        self.wait_pipeline_state("stopped", timeout=120)

    def check_source_actions(self, failures):
        selector = {name: failures[0][name.encode()] for name in ("computation_id", "message_id")}
        with pytest.raises(yt.wrapper.YtError, match="Repair of source messages is not supported yet"):
            self.client.flow_execute(
                self.pipeline_path, "repair-failed-message", flow_argument=dict(selector, payload=failures[0][b"payload"])
            )
        assert self.read_failures() == failures
        for _ in range(2):
            result = self.client.flow_execute(self.pipeline_path, "discard-failed-message", flow_argument=selector)
            assert result["replay_status"] == "Discarded"

    @pytest.mark.authors(["timoninmaxim"])
    @pytest.mark.parametrize("progress_mode", ["traverse", "inflight_windows"])
    def test_source_capture(self, progress_mode):
        self.prepare_queues()
        batch_size = TABLET_COUNT
        failed_batch = input_rows(0, batch_size)
        for row in failed_batch:
            row["value"] = -1
        self.client.insert_rows(self.input_queue, failed_batch)

        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": self.prepare_source_config(progress_mode)},
            workers_count=1,
            controllers_count=1,
        ) as federation:
            wait(lambda: len(self.read_failures()) == batch_size, timeout=120)
            original = self.read_failures()
            assert list(self.client.select_rows(f"* from [{self.output_queue}]")) == []

            self.client.pause_pipeline(self.pipeline_path)
            self.wait_pipeline_state("paused", timeout=120)
            offsets = {
                int(row["key"][-1]): int(row["state"]["persisted_offset_exclusive_v2"][0])
                for row in self.read_internal_key_states("capture")
                if row["name"] == "/$active_source/v0"
            }
            assert offsets == dict.fromkeys(range(TABLET_COUNT), 1)
            federation.workers[0].restart()
            federation.controllers[0].restart()
            self.write_input(batch_size, 2 * batch_size)

            def start():
                self.client.start_pipeline(self.pipeline_path)
                return True

            wait(start, timeout=120, ignore_exceptions=True)

            second_batch = input_rows(batch_size, 2 * batch_size)
            expected_failures = sorted(row["event_id"] for row in failed_batch + second_batch if row["value"] < 0)
            expected_output = [
                {name: row[name] for name in ("event_id", "key", "value", "event_timestamp")}
                for row in second_batch
                if row["value"] >= 0
            ]

            def read_output():
                return list(
                    self.client.select_rows(f"event_id, key, value, event_timestamp from [{self.output_queue}]")
                )

            wait(lambda: len(self.read_failures()) == len(expected_failures), timeout=120)
            wait(lambda: len(read_output()) == len(expected_output), timeout=120)
            self.client.stop_pipeline(self.pipeline_path)
            self.wait_pipeline_state("stopped", timeout=120)

            failures = self.read_failures()
            assert len(failures) == len(expected_failures)
            by_event_id = {row[b"diagnostic"][b"error"][b"attributes"][b"event_id"]: row for row in failures}
            assert sorted(by_event_id) == expected_failures
            for row in original:
                event_id = row[b"diagnostic"][b"error"][b"attributes"][b"event_id"]
                assert by_event_id[event_id] == row
            for row in failures:
                assert row[b"computation_id"] == b"capture"
                assert row[b"stream_id"] == b"queue"
                assert row[b"key"]
                assert row[b"message_id"]
                assert row[b"payload"]
                assert row[b"event_timestamp"] > 0
                assert row[b"failed_at"] > 0
                assert row[b"replay_attempts"] == 0
                stream_spec_id = row[b"stream_spec_id"]
                assert stream_spec_id is None or isinstance(stream_spec_id, yt.yson.YsonEntity)
                assert row[b"diagnostic"][b"error"][b"message"] == b"Invalid input value"
            assert sorted(read_output(), key=lambda row: row["event_id"]) == expected_output
            self.check_source_actions(failures)

    @pytest.mark.authors(["timoninmaxim"])
    def test_source_capture_waits_for_publication(self):
        self.prepare_queues(tablet_count=1)
        config = get_yson_config(self.prepare_source_config("traverse"))
        capture = config["spec"]["computations"]["capture"]
        capture.pop("processing_function")
        capture["computation_class_name"] = "NYT::NFlow::NFailedMessagesTest::TReadDelaySource"
        clock_path = os.path.join(self.path_to_flow_logs, "publication_clock")
        capture["watermark_strategy"]["watermark_alignment"] = {"read_delays": {"clock": "1s"}}
        config["spec"]["computations"]["clock"] = {
            "computation_class_name": "NYT::NFlow::NFailedMessagesTest::TReadDelaySource",
            "parameters": {"clock_timestamp_path": clock_path},
            "source_streams": {"random": {"source_class_name": "NYT::NFlow::TRandomSource"}},
            "output_stream_ids": ["clock"],
        }
        config["spec"]["streams"]["clock"] = copy.deepcopy(config["spec"]["streams"]["output"])
        config["dynamic_spec"]["computations"]["clock"] = {
            "source_streams": {"random": {"parameters": {"partition_count": 1, "message_count_mean": 1}}},
        }
        config_path = self.dump_config_to_log_dir(config, "held_source.yson")
        self.write_input(0, 1)

        def capture_has_committed_epoch():
            view = self.client.get_flow_view(self.pipeline_path, cache=False)
            partitions = view["state"]["execution_spec"]["layout"]["partitions"]
            statuses = view["feedback"]["partition_job_statuses"]
            for partition_id, partition in partitions.items():
                if partition["computation_id"] != "capture":
                    continue
                status = statuses.get(partition_id, {}).get("current_job_status", {})
                observation = status.get("processing_observation") or {}
                if (
                    status.get("job_id") == partition.get("current_job_id")
                    and observation.get("processed_count", 0) > 0
                ):
                    return True
            return False

        def advance_clock(timestamp):
            temporary_path = clock_path + ".tmp"
            with open(temporary_path, "w") as target:
                target.write(str(timestamp))
            os.replace(temporary_path, clock_path)

        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config_path},
            workers_count=1,
            controllers_count=1,
        ):
            wait(capture_has_committed_epoch, timeout=120, ignore_exceptions=True)
            assert self.read_failures() == []
            assert list(self.client.select_rows(f"* from [{self.output_queue}]")) == []
            publication_not_before = int(time.time())
            advance_clock(EVENT_TIMESTAMP + 10)
            wait(lambda: len(self.read_failures()) == 1, timeout=120)
            failure = self.read_failures()[0]
            assert failure[b"failed_at"] >= publication_not_before * 1000
            wait(lambda: len(list(self.client.select_rows(f"* from [{self.output_queue}]"))) == 1, timeout=120)

    @pytest.mark.authors(["timoninmaxim"])
    def test_source_capture_requires_enabled_handler(self):
        self.prepare_queues()
        self.write_input(0, 1)
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": self.prepare_source_config("traverse", enabled=False)},
            workers_count=1,
            controllers_count=1,
        ):
            self.wait_for_pipeline_error("Failure handler is disabled", timeout=120)
            assert self.read_failures() == []
            assert list(self.client.select_rows(f"* from [{self.output_queue}]")) == []

    @pytest.mark.authors(["timoninmaxim"])
    @pytest.mark.parametrize(
        ("problems", "progress_mode"),
        [
            pytest.param(False, "traverse", id="stable-traverse"),
            pytest.param(False, "inflight_windows", id="stable-inflight-windows"),
            pytest.param(True, "traverse", id="unstable-traverse"),
        ],
    )
    def test_capture(self, problems, progress_mode):
        self.prepare_queues()
        self.write_input(0, EVENT_COUNT // 2)
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": self.prepare_config(progress_mode)},
            workers_count=2,
            problems=problems,
            controller_problems_config=(
                ProblemsConfig(interval_seconds=10, problems_max_count=2, soft_restarts=True, start_delay=5)
                if problems
                else None
            ),
            worker_problems_config=(
                ProblemsConfig(interval_seconds=5, problems_max_count=4, soft_restarts=True, start_delay=5)
                if problems
                else None
            ),
        ) as federation:
            wait(lambda: len(self.read_failures()) == EVENT_COUNT // 6, timeout=120)
            if problems:
                wait(lambda: sum(worker.injected_problems_count for worker in federation.workers) > 0, timeout=120)
            if not problems:
                dynamic_spec = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
                dynamic_spec["spec"].setdefault("throttlers", {})["failed_messages"] = {"limit": 1000.0}
                # The second repair can arrive just after an empty read in check_replay_and_restart.
                dynamic_spec["spec"].setdefault("failure_handler", {})["repaired_messages_poll_period"] = "1s"
                self.client.set_pipeline_dynamic_spec(
                    self.pipeline_path, dynamic_spec["spec"], expected_version=dynamic_spec["version"]
                )
            self.write_input(EVENT_COUNT // 2, EVENT_COUNT)
            wait(lambda: len(self.read_failures()) == EVENT_COUNT // 3, timeout=180)
            wait(
                lambda: len(list(self.client.select_rows(f"* from [{self.output_queue}]"))) == EVENT_COUNT * 2 // 3,
                timeout=180,
            )
            stream_specs = None
            flow_core_target = None

            def read_specs_and_stop_pipeline():
                nonlocal stream_specs, flow_core_target
                stream_specs = self.client.get_flow_view(
                    self.pipeline_path,
                    view_path="/state/execution_spec/stream_spec_storage_state/value/stream_specs/input",
                    cache=False,
                )
                flow_core_target = self.client.get_flow_view(
                    self.pipeline_path,
                    view_path="/state/execution_spec/flow_core_target/value",
                    cache=False,
                )
                self.client.stop_pipeline(self.pipeline_path)
                return True

            wait(read_specs_and_stop_pipeline, timeout=120, ignore_exceptions=True)
            self.wait_pipeline_state("stopped", timeout=120)
            self.check_results(EVENT_COUNT, stream_specs, flow_core_target)
            if not problems:
                self.check_replay_and_restart(federation)
                self.check_batched_replay()
                self.check_repair_and_discard()


@pytest.mark.authors(["timoninmaxim"])
@pytest.mark.parametrize("action", ["repair", "discard"])
@pytest.mark.parametrize("selector", ["short", "stream", "key", "full"])
def test_failed_message_cli_preserves_binary_values(monkeypatch, action, selector):
    from yt.cli import yt_binary
    import yt.yson as yson

    calls = []
    monkeypatch.setattr(
        yt_binary.yt,
        "flow_execute",
        lambda *args, **kwargs: calls.append((args, kwargs)) or {"replay_status": "Queued"},
    )
    monkeypatch.setattr(yt_binary, "print_to_output", lambda value: None)
    arguments = [
        "flow",
        action + "-failed-message",
        "//pipeline",
        "--computation-id",
        "capture",
        "--message-id",
        r'"id\x00\xff"',
    ]
    if selector in ("stream", "full"):
        arguments += ["--stream-id", "input"]
    if selector in ("key", "full"):
        arguments += ["--key", r'["key\x00\xff";7u;]']
    if action == "repair":
        arguments += ["--payload", r'"key\x00\xff"', "--event-timestamp", "123"]
    args = yt_binary._prepare_parser().parse_args(arguments)
    kwargs = {
        name: getattr(args, name)
        for name in (
            "pipeline_path",
            "action",
            "computation_id",
            "stream_id",
            "key",
            "message_id",
        )
    }
    if action == "repair":
        kwargs.update(payload=args.payload, event_timestamp=args.event_timestamp)
    args.func(**kwargs)
    assert calls[0][1]["flow_command"] == action + "-failed-message"
    result = calls[0][1]["flow_argument"]
    assert result["message_id"] == b"id\0\xff"
    if selector in ("key", "full"):
        assert result["key"] == [b"key\0\xff", yson.YsonUint64(7)]
        assert isinstance(result["key"][1], yson.YsonUint64)
    else:
        assert "key" not in result
    if selector in ("stream", "full"):
        assert result["stream_id"] == "input"
    else:
        assert "stream_id" not in result
    if action == "repair":
        assert result["payload"] == b"key\0\xff"
        assert result["event_timestamp"] == 123
        assert isinstance(result["event_timestamp"], yson.YsonUint64)
