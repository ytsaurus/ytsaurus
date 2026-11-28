"""The final pass of a key-visitor stream: v1 then v2 for the same keys from a finite source; after
`completed` the latest visit of every key must carry v2. One test per kind of swept state."""

import logging

import pytest

from yt.common import wait
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config

from yt.yt.flow.tests.key_visitor.cpp.common.base import KeyVisitorTestBase, pipeline_binary

# v2 overwrites every key of v1 before the pipeline starts, so an early final pass would report v1.
V1 = [(f"k_{i:03d}", f"v1_{i}") for i in range(20)]
V2 = [(f"k_{i:03d}", f"v2_{i}") for i in range(20)]
EXPECTED_LATEST = dict(V2)


class Test(KeyVisitorTestBase):
    @pytest.mark.authors(["mikari"])
    def test_internal_state(self):
        self.run_yt_sync()

        pipeline_config_path = self.prepare_pipeline_config(period_ms=5000, finite=True)
        self.send_keys(V1)
        self.send_keys(V2)
        with self.start_flow_process_federation(
            binary_path=pipeline_binary("pipeline"),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):
            self.wait_pipeline_state("completed", timeout=240)
            self.assert_latest_payloads(EXPECTED_LATEST)
            logging.info("cpp key_visitor passed (rows=%d)", len(EXPECTED_LATEST))

    # manual_preload: the function preloads every message and visit key of the batch itself.
    @pytest.mark.authors(["mikari", "sergeypozdeev"])
    @pytest.mark.parametrize(
        "config_name",
        [
            pytest.param("pipeline.yson", id="auto_preload"),
            pytest.param("pipeline_manual.yson", id="manual_preload"),
        ],
    )
    def test_external_state(self, config_name):
        self.run_yt_sync(with_external_state=True)

        pipeline_config_path = self.prepare_pipeline_external_config(
            period_ms=5000, finite=True, config_name=config_name
        )
        self.send_keys(V1)
        self.send_keys(V2)
        with self.start_flow_process_federation(
            binary_path=pipeline_binary("pipeline_external"),
            pipeline_binary_args={"--config": pipeline_config_path},
        ):
            self.wait_pipeline_state("completed", timeout=240)
            self.assert_latest_payloads(EXPECTED_LATEST, what="seeded keys (via external state)")
            logging.info("cpp key_visitor external-state sweep passed (rows=%d)", len(EXPECTED_LATEST))

    @pytest.mark.authors(["mikari"])
    def test_external_timestamp_filter_follows_input_watermark(self):
        self.run_yt_sync(with_external_state=True)
        self.client.insert_rows(
            self.user_state,
            [
                {"key": "data_old", "payload": "old", "visit_index": 98},
                {"key": "data_equal", "payload": "equal", "visit_index": 100},
                {"key": "data_later", "payload": "later", "visit_index": 150},
            ],
        )
        config = get_yson_config(self.prepare_pipeline_external_config(period_ms=1000, finite=False))
        computations = config["spec"]["computations"]
        computations["key_reader"]["watermark_strategy"] = {
            "event_timestamp_assigner": {"column": "payload", "format": "iso8601", "limit_by_system_timestamp": False},
            "watermark_generator": {"out_of_orderness_bound": 0},
        }
        tester = computations["tester"]
        tester["external_state_managers"]["/user-state-external"]["timestamp"] = {"column": "visit_index"}
        tester["key_visitor_streams"]["visit_iter"].update({"time_filter": {"delay": "20s"}, "upstream_streams": []})
        dynamic = config["dynamic_spec"]["computations"]["tester"]
        dynamic.setdefault("parameters", {})["desired_partition_count"] = 1
        dynamic["key_visitor_streams"]["visit_iter"]["finite"] = False
        path = self.dump_config_to_log_dir(config, "watermark_filter.yson")
        self.send_keys([("clock", "1970-01-01T00:02:00Z")])
        with self.start_flow_process_federation(
            binary_path=pipeline_binary("pipeline_external"),
            pipeline_binary_args={"--config": path},
        ):
            wait(lambda: self.max_visit_index_per_key().get("data_old", 0) >= 100, timeout=180)
            assert {key for key in self.max_visit_index_per_key() if key.startswith("data_")} == {"data_old"}
            self.send_keys([("clock", "1970-01-01T00:03:20Z")])
            expected = {"data_old", "data_equal", "data_later"}
            wait(
                lambda: {key for key in self.max_visit_index_per_key() if key.startswith("data_")} == expected,
                timeout=180,
            )
