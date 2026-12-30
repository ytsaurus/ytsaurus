"""E2E coverage for C++ companion state, metric export and profiling."""

import gzip
import json
import logging
import random
import socket
import string
import time
from pathlib import Path

import pytest
import requests

import yatest.common
import yt.yson as yson

from yt.yt.flow.library.python.integration_test_base.yt_flow_cpp_base import (
    FlowTestCppCompanionBase,
)
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.queue import batching_write_rows
from yt.test_helpers import wait

from .yt_sync import run_yt_sync

##################################################################

PIPELINE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline.yson")

TOTAL_EVENTS = 300
SWIFT_JOIN_ORDINAL = {"name": "ordinal", "type": "int64"}

##################################################################


def generate_log(tablet_count):
    expected_counts = {}
    result = []
    for i in range(TOTAL_EVENTS):
        word = "".join(random.choices(string.ascii_lowercase, k=(random.randint(1, 4))))
        expected_counts[word] = expected_counts.get(word, 0) + 1
        result.append(
            {
                "word": word,
                "$tablet_index": i % tablet_count,
            }
        )
    return result, expected_counts


def parse_state_payload(payload):
    return yson.loads(yson.get_bytes(payload))


def fetch_merged_sensors(monitoring_port):
    """Fetch merged node and companion sensors."""
    response = requests.get(
        f"http://localhost:{monitoring_port}/solomon_proxy/sensors",
        headers={"Accept": "application/json"},
        timeout=30,
    )
    response.raise_for_status()
    return json.loads(response.text)["sensors"]


def find_sensor(sensors, name, labels=None):
    """Find a sensor, accepting raw and rate-converted counter names."""
    names = {name, f"{name}.rate"}
    for sensor in sensors:
        sensor_labels = sensor["labels"]
        if sensor_labels.get("sensor") not in names:
            continue
        if labels and any(sensor_labels.get(key) != value for key, value in labels.items()):
            continue
        return sensor
    return None


def tag_weight(tag):
    # Position-weighted, so a word and its reversed tag get different weights.
    return sum(index * ord(letter) for index, letter in enumerate(tag, start=1))


class Test(FlowTestCppCompanionBase):
    CPP_COMPANION_BINARY = yatest.common.binary_path("yt/yt/flow/tests/companion/all_states_cpp/companion/companion")

    def _prepare_environment(self, input_queue, word_metadata, tag_metadata):
        tablet_count = 2
        run_yt_sync(self.primary_cluster_name, self.work_yt_path, tablet_count)
        logs, expected_counts = generate_log(tablet_count)
        batching_write_rows(logs, lambda batch: self.client.insert_rows(input_queue, batch), 1000)
        self.client.insert_rows(
            word_metadata,
            [{"word": word, "tag": word[::-1]} for word in expected_counts],
        )
        self.client.insert_rows(
            tag_metadata,
            [{"tag": word[::-1], "weight": tag_weight(word[::-1])} for word in expected_counts],
        )
        self._expected_counts = expected_counts
        self._tablet_count = tablet_count

    def _prepare_pipeline_config(
        self,
        input_queue,
        input_consumer,
        source_output_queue,
        output_queue,
        word_metadata,
        word_state,
        tag_metadata,
        finite,
        use_unix_domain_socket,
    ):
        pipeline_config = get_yson_config(PIPELINE_CONFIG_PATH)

        cluster = self.primary_cluster_name
        pipeline_config["spec"]["computations"]["reader"]["source_streams"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster={cluster}>{input_queue}",
                "consumer_path": f"<cluster={cluster}>{input_consumer}",
                "finite": finite,
            }
        )
        reader = pipeline_config["spec"]["computations"]["reader"]
        reader["sinks"]["source-output"]["parameters"]["queue_path"] = source_output_queue
        reader["external_state_joiners"]["/word-metadata"]["parameters"]["path"] = word_metadata

        counter = pipeline_config["spec"]["computations"]["counter"]
        counter["sinks"]["queue"]["parameters"]["queue_path"] = output_queue
        counter["external_state_managers"]["/word-state-external"]["parameters"]["path"] = word_state
        counter["external_state_joiners"]["/tag-metadata"]["parameters"]["path"] = tag_metadata

        if not use_unix_domain_socket:
            pipeline_config["spec"]["resources"]["CompanionManager"]["parameters"]["use_unix_domain_socket"] = False

        self.patch_config(pipeline_config)

        return self.dump_config_to_log_dir(pipeline_config, "pipeline.yson")

    @pytest.mark.authors(["sergeypozdeev"])
    @pytest.mark.parametrize(
        ("finite", "use_unix_domain_socket"),
        [
            pytest.param(True, True, id="True"),
            pytest.param(False, True, id="False"),
            pytest.param(True, False, id="tcp"),
        ],
    )
    def test_all_states(self, finite, use_unix_domain_socket):
        input_queue = f"{self.work_yt_path}/input_queue"
        input_consumer = f"{self.work_yt_path}/consumer"
        source_output_queue = f"{self.work_yt_path}/source_output_queue"
        unique_words_queue = f"{self.work_yt_path}/unique_words_queue"
        word_metadata = f"{self.work_yt_path}/word_metadata"
        word_state = f"{self.work_yt_path}/word_state"
        tag_metadata = f"{self.work_yt_path}/tag_metadata"

        self._prepare_environment(input_queue, word_metadata, tag_metadata)
        pipeline_config_path = self._prepare_pipeline_config(
            input_queue,
            input_consumer,
            source_output_queue,
            unique_words_queue,
            word_metadata,
            word_state,
            tag_metadata,
            finite,
            use_unix_domain_socket,
        )

        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": pipeline_config_path},
            workers_count=1,
            controllers_count=1,
            worker_node_config_overrides=[{"companion": {"port": 0}}] if use_unix_domain_socket else None,
        ) as federation:
            if not use_unix_domain_socket:
                port = federation.workers[0].companion_port

                def companion_accepts_tcp():
                    try:
                        with socket.create_connection(("localhost", port), timeout=1):
                            return True
                    except OSError:
                        return False

                wait(companion_accepts_tcp, timeout=30)

            if not finite:
                self._check_companion_sensors(federation)
                self._check_companion_profiles(federation)
                self.client.stop_pipeline(self.pipeline_path)
                self.wait_pipeline_state("stopped", timeout=240)
                return

            self.wait_pipeline_state("completed", timeout=240)
            logging.info("pipeline completed")

            stored_states = list(self.client.select_rows(f"state, compressed FROM [{self.pipeline_path}/states]"))
            assert stored_states
            assert all(yson.get_bytes(row["compressed"]) and not row["state"] for row in stored_states)
            states = self.read_internal_key_states("reader") + self.read_internal_key_states("counter")

            # Ordered-source state is keyed by source partition and drives every output row.
            source_counts = sorted(
                parse_state_payload(state["state"]["payload"]) for state in states if state["name"] == "/reader-state"
            )
            expected_partition_count = TOTAL_EVENTS // self._tablet_count
            assert source_counts == [expected_partition_count] * self._tablet_count

            source_rows = list(self.client.select_rows(f"* FROM [{source_output_queue}]"))
            assert len(source_rows) == TOTAL_EVENTS
            assert all(row["tag"] == row["word"][::-1] for row in source_rows)
            assert sorted(row["source_sequence"] for row in source_rows) == sorted(
                list(range(1, expected_partition_count + 1)) * self._tablet_count
            )

            # Internal state: the persisted "/word-state" counters must match.
            got_counts = {}
            for state in states:
                if state["name"] != "/word-state":
                    continue
                got_counts[state["key"][1]] = parse_state_payload(state["state"]["payload"])
            logging.info("Got internal counts: %s", got_counts)
            assert self._expected_counts == got_counts

            # External state: the TSimpleExternalState table mirrors the counts.
            got_external_counts = {}
            for row in self.client.select_rows(f"* FROM [{word_state}]"):
                got_external_counts[row["word"]] = row["count"]
            logging.info("Got external counts: %s", got_external_counts)
            assert self._expected_counts == got_external_counts

            # Output: every word emitted exactly once, carrying the tag-keyed joined weight.
            output_rows = list(self.client.select_rows(f"* from [{unique_words_queue}]"))
            output_words = [row["word"] for row in output_rows]
            assert len(output_words) == len(set(output_words))
            assert self._expected_counts.keys() == set(output_words)
            assert all(row["tag_weight"] == tag_weight(row["word"][::-1]) for row in output_rows)
            logging.info("check completed")

    @pytest.mark.authors(["sergeypozdeev"])
    def test_alignment_group_watermarks(self):
        config_path = yatest.common.source_path(f"{yatest.common.context.project_path}/alignment_watermarks.yson")
        config = get_yson_config(config_path)
        output_columns = [
            column for column in config["spec"]["streams"]["observed"]["schema"] if column["name"] != "word"
        ]
        run_yt_sync(self.primary_cluster_name, self.work_yt_path, 1, output_columns=output_columns)
        input_queue = f"{self.work_yt_path}/input_queue"
        output_queue = f"{self.work_yt_path}/unique_words_queue"
        computations = config["spec"]["computations"]
        source = computations["reader"]["source_streams"]["queue"]["parameters"]
        source["queue_path"] = f"<cluster={self.primary_cluster_name}>{input_queue}"
        source["consumer_path"] = f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/consumer"
        computations["probe"]["sinks"]["queue"]["parameters"]["queue_path"] = output_queue
        self.patch_config(config)
        config_path = self.dump_config_to_log_dir(config, "alignment_watermarks.yson")

        sent_probes = 0
        rows = []

        def check_watermarks():
            nonlocal sent_probes, rows
            rows = list(self.client.select_rows(f"* FROM [{output_queue}]"))
            for row in rows:
                # Wait until the worker has a snapshot with progress on the reader's output stream.
                if row["stream_event_watermark"] > 0 and row["stream_system_watermark"] > 0:
                    assert row["group_event_watermark"] == row["stream_event_watermark"], row
                    assert row["group_system_watermark"] == row["stream_system_watermark"], row
                    return True
            if len(rows) == sent_probes:
                self.client.insert_rows(input_queue, [{"word": "probe"}])
                sent_probes += 1
            return False

        with self.start_flow_process_federation(pipeline_binary_args={"--config": config_path}):
            wait(
                check_watermarks,
                timeout=90,
                sleep_backoff=1,
                error_message=lambda: f"Reader watermarks did not advance after {sent_probes} probes: {rows[-1:]}",
            )

    def _prepare_swift_join_config(self, release, observations, relaxed):
        config = get_yson_config(PIPELINE_CONFIG_PATH)
        spec = config["spec"]
        reader, counter = (spec["computations"][name] for name in ("reader", "counter"))
        output_sink = counter["sinks"]["queue"]
        output_sink["parameters"]["queue_path"] = f"{self.work_yt_path}/unique_words_queue"
        joiner = counter["external_state_joiners"]["/tag-metadata"]
        joiner["auto_preload"] = True
        joiner["join_on"]["key_provider_streams"] = ["lookup"]
        joiner["parameters"]["path"] = f"{self.work_yt_path}/tag_metadata"

        def companion_computation(class_name, function, inputs, outputs):
            return {
                "computation_class_name": f"NYT::NFlow::NCompanion::T{class_name}CompanionComputation",
                "processing_function": f"NYT::NFlow::NCompanionTest::{function}",
                "input_stream_ids": inputs,
                "output_stream_ids": outputs,
                "group_by_schema": counter["group_by_schema"],
                "required_resource_ids": counter["required_resource_ids"],
            }

        join_reader = companion_computation(
            "TransformOrderedSource", "TSwiftJoinSourceFunction", [], ["filtered", "lookup"]
        )
        del join_reader["group_by_schema"]
        join_reader["source_streams"] = reader["source_streams"]
        join_reader["source_streams"]["queue"]["parameters"].update(
            queue_path=f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/input_queue",
            consumer_path=f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/consumer",
            finite=False,
        )
        join = companion_computation("SwiftMap", "TSwiftJoinFunction", ["filtered", "lookup"], ["enriched"])
        if relaxed:
            join["parameters"] = {"allow_batching_with_relaxed_guarantees": True}
        join["external_state_joiners"] = {"/tag-metadata": joiner}
        observe = companion_computation("SwiftMap", "TSwiftJoinDeliveryFunction", ["enriched"], ["observed"])
        observe["processing_function_parameters"] = {"observations_path": str(observations)}
        gate = companion_computation("Transform", "TSwiftJoinDeliveryFunction", ["observed"], ["unique-words"])
        gate["processing_function_parameters"] = {"release_path": str(release)}
        gate["sinks"] = {"queue": output_sink}
        spec["computations"] = {"join-reader": join_reader, "join": join, "observe": observe, "gate": gate}

        input_stream = {
            "schema": [column for column in spec["streams"]["words"]["schema"] if column["name"] != "source_sequence"]
        }
        output_stream = spec["streams"]["unique-words"]
        output_stream["schema"].append(SWIFT_JOIN_ORDINAL)
        spec["streams"] = {
            "filtered": input_stream,
            "lookup": input_stream,
            "enriched": {"schema": output_stream["schema"] + [{"name": "parent_id", "type": "string"}]},
            "observed": output_stream,
            "unique-words": output_stream,
        }
        config["dynamic_spec"]["computations"] = {
            "join-reader": {},
            **{name: {"parameters": {"desired_partition_count": 1}} for name in ("join", "observe", "gate")},
        }
        self.patch_config(config)
        return self.dump_config_to_log_dir(config, "swift_join.yson")

    def _get_swift_join_job(self):
        view = self.client.get_flow_view(self.pipeline_path, cache=False)
        partitions = view["state"]["execution_spec"]["layout"]["partitions"]
        (job_id,) = [p["current_job_id"] for p in partitions.values() if p["computation_id"] == "join"]
        return job_id

    @pytest.mark.authors(["sergeypozdeev"])
    @pytest.mark.parametrize("relaxed", [False, True], ids=["strong", "relaxed"])
    def test_swift_join_replay(self, relaxed):
        run_yt_sync(self.primary_cluster_name, self.work_yt_path, 1, output_columns=[SWIFT_JOIN_ORDINAL])
        input_queue = f"{self.work_yt_path}/input_queue"
        output_queue = f"{self.work_yt_path}/unique_words_queue"
        reference_table = f"{self.work_yt_path}/tag_metadata"
        observations = Path(self.path_to_flow_logs, "swift_join_attempts.tsv")
        release = Path(self.path_to_flow_logs, "swift_join.release")
        entered = release.with_suffix(".release.entered")

        def read_outputs(word):
            return list(self.client.select_rows(f"tag_weight FROM [{output_queue}] WHERE word = '{word}'"))

        def read_observations():
            if not observations.exists():
                return []
            return [line.split("\t") for line in observations.read_text().split("\n")[:-1]]

        def read_attempts():
            return [row[:-1] for row in read_observations()]

        self.client.insert_rows(reference_table, [{"tag": "reference", "weight": 11}])
        self.client.insert_rows(input_queue, [{"word": "filtered"}])
        config_path = self._prepare_swift_join_config(release, observations, relaxed)
        final_weight = 22 if relaxed else 11

        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config_path},
            workers_count=1,
            controllers_count=1,
        ) as federation:
            try:
                # Complete a filtered-only first batch, then an all-missing lookup batch.
                wait(lambda: read_outputs("filtered") == [{"tag_weight": -2}], timeout=90)
                self.client.insert_rows(input_queue, [{"word": "missing"}])
                wait(lambda: read_outputs("missing") == [{"tag_weight": -1}], timeout=90)

                self.client.insert_rows(input_queue, [{"word": "replay"}])
                wait(lambda: entered.exists() and len(read_attempts()) >= 2, timeout=90)
                first_job = self._get_swift_join_job()
                assert first_job
                assert not read_outputs("replay")

                first = read_attempts()
                assert len(first) == 2
                assert first[0][0] == first[1][0]
                assert first[0][1] != first[1][1]
                assert first[0][2] == first[1][2]
                assert [int(row[3]) for row in first] == [0, 1]
                assert [int(row[4]) for row in first] == [11, 11]

                def restart_join(expected_rows):
                    # Wait for this worker to reach the still-closed downstream gate.
                    entered.unlink()
                    old_pid = int(read_observations()[-1][-1])
                    worker = federation.workers[0]
                    worker.restart()
                    wait(lambda: entered.exists() and len(read_attempts()) >= expected_rows, timeout=90)
                    assert int(read_observations()[-1][-1]) != old_pid
                    wait(lambda: not Path(f"/proc/{old_pid}/exe").exists(), timeout=10)
                    response = requests.get(
                        f"http://localhost:{worker.monitoring_port}/companion/ytprof/version", timeout=10
                    )
                    response.raise_for_status()
                    assert response.text
                    job = self._get_swift_join_job()
                    assert job
                    assert not read_outputs("replay")
                    return job

                jobs = [first_job, restart_join(4)]
                attempts = first + first
                assert read_attempts() == attempts

                if relaxed:
                    self.client.insert_rows(reference_table, [{"tag": "reference", "weight": final_weight}])
                    jobs.append(restart_join(6))
                    attempts += [row[:4] + [str(final_weight)] for row in first]

                assert len(set(jobs)) == len(jobs)
                assert read_attempts() == attempts
                logging.info("Swift join job IDs %s, observed children %s", jobs, attempts)
            finally:
                release.touch()

            wait(lambda: len(read_outputs("replay")) >= 2, timeout=90)
            assert {row["tag_weight"] for row in read_outputs("replay")} <= {11, final_weight}
            assert list(self.client.select_rows(f"tag, weight FROM [{reference_table}]")) == [
                {"tag": "reference", "weight": final_weight}
            ]
            self.client.stop_pipeline(self.pipeline_path)
            self.wait_pipeline_state("stopped", timeout=90)
            assert read_attempts() == attempts
            if not relaxed:
                ordinals = self.client.select_rows(f"ordinal FROM [{output_queue}] WHERE word = 'replay'")
                assert sorted(row["ordinal"] for row in ordinals) == [0, 1]

    def _check_companion_profiles(self, federation):
        """Check that the worker forwards ytprof requests to the companion."""
        worker = federation.workers[0]
        companion_ytprof = f"http://localhost:{worker.monitoring_port}/companion/ytprof"

        version = requests.get(f"{companion_ytprof}/version", timeout=30)
        version.raise_for_status()
        assert version.text

        # Only the forwarding is under test, so skip the slow pprof symbolization.
        profile = requests.get(f"{companion_ytprof}/tcmalloc/current", params={"symbolize": "0"}, timeout=120)
        profile.raise_for_status()
        # A pprof profile is a gzipped protobuf; decompression fails on a truncated or corrupted one.
        gzip.decompress(profile.content)

        # The companion executable is not relayed.
        binary = requests.get(f"{companion_ytprof}/binary", timeout=30)
        assert binary.status_code == 404

        # The proxy exposes nothing but the profiling subtree.
        metrics = requests.get(f"http://localhost:{worker.monitoring_port}/companion/metrics", timeout=30)
        assert metrics.status_code == 404

    def _check_companion_sensors(self, federation):
        """Check that the merged endpoint contains companion and node sensors."""
        worker = federation.workers[0]

        # Wait for the companion exporter's next collection.
        sensors = self._wait_for_sensor(
            worker.monitoring_port,
            "yt.flow.worker.computation.processed_message_count",
            {"computation_id": "counter", "flow_process": "companion"},
        )

        labels = {"computation_id": "counter", "request_type": "process_batch", "flow_process": "companion"}
        for item in ("message", "timer", "visit"):
            name = f"yt.flow.companion.request.{item}_count.max"
            sensors = self._wait_for_sensor(worker.monitoring_port, name, labels)
            assert find_sensor(sensors, name, labels)["value"] >= 0

        state_labels = dict(labels, direction="response", state_type="internal", state_name="word-state")
        name = "yt.flow.companion.state.item_count.max"
        sensors = self._wait_for_sensor(worker.monitoring_port, name, state_labels)
        assert find_sensor(sensors, name, state_labels)["value"] >= 0

        # Node sensors remain present and untagged as companion.
        node_sensor = find_sensor(sensors, "yt.flow.worker.job_count", {"computation_id": "counter"})
        assert node_sensor is not None, "node sensors are missing from the merged endpoint"
        assert node_sensor["labels"].get("flow_process") is None

    def _wait_for_sensor(self, monitoring_port, name, labels, timeout=90, period=2):
        deadline = time.monotonic() + timeout
        while True:
            last_error = None
            try:
                sensors = fetch_merged_sensors(monitoring_port)
            except requests.RequestException as error:
                last_error = error
                sensors = []
            if find_sensor(sensors, name, labels) is not None:
                return sensors
            if time.monotonic() >= deadline:
                companion_sensors = sorted(
                    {
                        sensor["labels"]["sensor"]
                        for sensor in sensors
                        if sensor["labels"].get("flow_process") == "companion"
                    }
                )
                raise AssertionError(
                    f"sensor {name} with {labels} is missing from the merged endpoint; "
                    f"companion sensors seen: {companion_sensors}"
                ) from last_error
            time.sleep(period)
