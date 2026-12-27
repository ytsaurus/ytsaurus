from yt.common import wait
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_cpp_base import FlowTestCppCompanionBase
from yt.yt.flow.library.python.integration_test_base.yt_sync_preset import run_yt_sync

import pytest
import requests
import yatest.common

import os
import signal
import time
from pathlib import Path

READER = "quota-reader"
TRANSFORM = "quota-transform"
SHARED_LIMIT = 6.0
WORD = [{"name": "word", "type": "string"}]
SOURCE_SCHEMA = WORD + [{"name": name, "type": "int64"} for name in ("source_count", "wait_ms")]
OUTPUT_SCHEMA = SOURCE_SCHEMA + [{"name": name, "type": "int64"} for name in ("transform_count", "pid")]
QUEUE_COLUMNS = [{"name": "$timestamp", "type": "uint64"}, {"name": "$cumulative_data_weight", "type": "int64"}]


def throttler(mode, limit):
    return {
        "mode": mode,
        "limit": limit,
        "period": 1000,
        "request_period": 100,
        "max_grant_amount": 1,
        "adaptive": {"heartbeat_period": 250},
    }


class TestDistributedThrottlers(FlowTestCppCompanionBase):
    CPP_COMPANION_BINARY = yatest.common.binary_path("yt/yt/flow/tests/companion/all_states_cpp/companion/companion")

    def _prepare_config(self):
        config = get_yson_config(yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline.yson"))
        spec = config["spec"]
        reader = spec["computations"]["reader"]
        transform = spec["computations"]["counter"]
        for computation in (reader, transform):
            computation["processing_function"] = "NYT::NFlow::NCompanionTest::TThrottledFunction"
            del computation["external_state_joiners"]
            del computation["parameters"]
        del reader["sinks"]
        del transform["external_state_managers"]
        reader["source_streams"]["queue"]["parameters"].update(
            queue_path=f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/input_queue",
            consumer_path=f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/consumer",
            finite=False,
        )
        transform["sinks"]["queue"]["parameters"]["queue_path"] = f"{self.work_yt_path}/output_queue"
        spec["computations"] = {READER: reader, TRANSFORM: transform}
        spec["streams"]["words"]["schema"] = SOURCE_SCHEMA
        spec["streams"]["unique-words"]["schema"] = OUTPUT_SCHEMA
        config["dynamic_spec"] = {
            "computations": {
                name: {
                    "input_rows_throttler_id": "shared",
                    "max_rows_per_batch": 2,
                    "parameters": {"desired_partition_count": 1} if name == TRANSFORM else {},
                }
                for name in (READER, TRANSFORM)
            },
            "throttlers": {"shared": throttler("prefetching", SHARED_LIMIT), "api": throttler("prefetching", 1.0)},
        }
        self.patch_config(config)
        return self.dump_config_to_log_dir(config, "throttlers.yson")

    def _view(self, path):
        return self.client.get_flow_view(self.pipeline_path, view_path=path, cache=False)

    def _jobs(self):
        return {
            status["current_job_status"]["job_id"]: status["current_job_status"]
            for status in self._view("/feedback/partition_job_statuses").values()
            if status.get("current_job_status", {}).get("inited_time") is not None
        }

    def _reconfigure(self, jobs, mode, api_limit):
        dynamic = self.client.get_pipeline_dynamic_spec(self.pipeline_path)
        spec = dynamic["spec"]
        spec["throttlers"]["shared"] = throttler(mode, SHARED_LIMIT)
        if api_limit is None:
            del spec["throttlers"]["api"]
        else:
            spec["throttlers"]["api"] = throttler(mode, api_limit)
        self.client.set_pipeline_dynamic_spec(self.pipeline_path, spec, expected_version=dynamic["version"])
        version = self.client.get_pipeline_dynamic_spec(self.pipeline_path)["version"]
        wait(lambda: self._view("/state/execution_spec")["dynamic_pipeline_spec"]["version"] == version, timeout=90)
        epoch = self._view("/state/epoch")

        def applied():
            current = self._jobs()
            return current.keys() == jobs and all(
                (status.get("processing_observation") or {}).get("spec_generation", -1) >= epoch
                for status in current.values()
            )

        wait(applied, timeout=90, error_message=lambda: f"Expected epoch {epoch} on jobs {jobs}, got {self._jobs()}")

    @staticmethod
    def _consumed(port, throttler_id):
        # Wait for the worker to collect a new sample after the phase has finished.
        started = time.time()
        consumed = {}

        def collected():
            nonlocal consumed
            response = requests.get(
                f"http://localhost:{port}/solomon_proxy/sensors", headers={"X-YT-IsSolomonPull": "0"}, timeout=5
            )
            response.raise_for_status()
            consumed = {
                labels["computation_id"]: sensor["value"]
                for sensor in response.json()["sensors"]
                if (labels := sensor["labels"]).get("sensor") == "yt.flow.worker.computation.throttlers.consumed"
                and labels.get("throttler_id") == throttler_id
                and labels.get("computation_id") in (READER, TRANSFORM)
                and sensor["ts"] > started
            }
            return len(consumed) == 2

        wait(
            collected,
            timeout=60,
            sleep_backoff=1,
            error_message=lambda: f"Expected fresh {throttler_id} counters for both jobs, got {consumed}",
        )
        return consumed

    def _prepare_queues(self):
        run_yt_sync(
            self.primary_cluster_name,
            self.work_yt_path,
            tablet_cell_bundle=self.tablet_cell_bundle,
            primary_medium=self.primary_medium,
            add_input_queue_and_consumer=True,
            input_queue_schema=WORD + QUEUE_COLUMNS,
            add_output_queue=True,
            output_queue_schema=OUTPUT_SCHEMA + QUEUE_COLUMNS,
        )

    @pytest.mark.authors(["sergeypozdeev"])
    def test_distributed_throttlers_with_required_tls(self):
        data = "yt/yt/core/test_framework/testdata"
        worker = {
            "bus_server": {
                "encryption_mode": "required",
                "cert_chain": {"file_name": yatest.common.source_path(f"{data}/rpc_server_cert.pem")},
                "private_key": {"file_name": yatest.common.source_path(f"{data}/rpc_server_key.pem")},
            },
        }
        self._prepare_queues()
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": self._prepare_config()},
            worker_node_config_overrides=[worker],
        ) as federation:
            self.client.insert_rows(f"{self.work_yt_path}/input_queue", [{"word": "tls"}])

            def read():
                return list(self.client.select_rows(f"* FROM [{self.work_yt_path}/output_queue]"))

            wait(lambda: len(read()) == 1, timeout=90)
            (row,) = read()
            assert row["word"] == "tls"
            assert row["pid"] != federation.workers[0].pid
            assert row["source_count"] == row["transform_count"] == 1

    @pytest.mark.authors(["sergeypozdeev"])
    def test_distributed_throttlers(self):
        self._prepare_queues()
        words = []

        def send(batch, *, after_restart=False):
            words.extend(batch)
            self.client.insert_rows(f"{self.work_yt_path}/input_queue", [{"word": word} for word in batch])

            def read():
                return list(self.client.select_rows(f"* FROM [{self.work_yt_path}/output_queue]"))

            wait(lambda: len(read()) >= len(words), timeout=90, error_message=lambda: f"Expected {words}, got {read()}")
            rows = read()
            assert sorted(row["word"] for row in rows) == sorted(words)
            if after_restart:
                rows = [row for row in rows if row["word"] in batch]
            for column in ("source_count", "transform_count"):
                assert sorted(row[column] for row in rows) == list(range(1, len(rows) + 1))
            return rows

        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": self._prepare_config()}, workers_count=1, controllers_count=1
        ) as federation:
            assert send(["slow"])[0]["wait_ms"] > 10_000
            jobs = set(self._jobs())
            assert len(jobs) == 2
            worker = federation.workers[0]
            port = worker.monitoring_port
            count = 12

            # Both jobs have already processed the slow row in prefetching mode.
            baseline = {READER: 2, TRANSFORM: 2}
            for mode in ("prefetching", "adaptive"):
                self._reconfigure(jobs, mode, 100.0)
                if mode == "adaptive":
                    # Switching modes can reset either job's counter.
                    baseline = self._consumed(port, "shared")
                started = time.monotonic()
                send([f"{mode}-{index}" for index in range(count)])
                # Each job spends one automatic and one manual unit per row. Allow two seconds for bursts and debt.
                assert time.monotonic() - started >= 4 * count / SHARED_LIMIT - 2
                assert self._consumed(port, "shared") == {
                    name: baseline[name] + 2 * count for name in (READER, TRANSFORM)
                }

            self._reconfigure(jobs, "adaptive", None)
            send(["removed"])
            self._reconfigure(jobs, "adaptive", 100.0)
            (pid,) = {row["pid"] for row in send(["restored"])}
            assert set(self._jobs()) == jobs

            # Only restart the companion that produced these rows and belongs to this worker.
            assert pid > 1
            process = Path(f"/proc/{pid}")
            assert (process / "exe").samefile(self.CPP_COMPANION_BINARY)
            assert f"PPid:\t{worker.pid}" in (process / "status").read_text().splitlines()
            os.kill(pid, signal.SIGKILL)
            wait(lambda: not process.exists(), timeout=10, error_message=f"Companion {pid} did not exit")
            (recovered,) = send(["restarted"], after_restart=True)
            assert recovered["pid"] != pid
            assert min(self._consumed(port, "api").values()) >= 100
            assert set(self._jobs()) == jobs
