"""E2E test for the Go word-count-external companion."""

import logging

import pytest
import yatest.common

from yt.yt.flow.library.python.integration_test_base.yt_flow_go_base import FlowTestGoBase
from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.queue import batching_write_rows

from .yt_sync import run_yt_sync

PIPELINE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline.yson")

# Must match the "counter" parameters in pipeline.yson.
STOP_WORDS = ["flow", "to"]
MIN_WORD_LENGTH = 4

if yatest.common.context.sanitize is not None:
    TOTAL_EVENTS = 100
else:
    TOTAL_EVENTS = 1500


def generate_log(tablet_count):
    expected_counts = {}
    expected_skipped = {}
    result = []
    words = ["hello", "flow", "is", "stream", "to", "go", "hello", "data"]
    for i in range(TOTAL_EVENTS):
        word = words[i % len(words)]
        if word in STOP_WORDS:
            pass
        elif len(word) < MIN_WORD_LENGTH:
            expected_skipped[word] = len(word)
        else:
            expected_counts[word] = expected_counts.get(word, 0) + 1
        result.append(
            {
                "word": word,
                "$tablet_index": i % tablet_count,
            }
        )
    return result, expected_counts, expected_skipped


class Test(FlowTestGoBase):
    GO_COMPANION_BINARY = yatest.common.binary_path("yt/yt/flow/examples/go/word_count_external/word_count_external")

    def prepare_environment(self, input_queue):
        tablet_count = 5
        run_yt_sync("primary", self.work_yt_path, tablet_count)
        logs, expected_counts, expected_skipped = generate_log(tablet_count)
        batching_write_rows(logs, lambda batch: self.client.insert_rows(input_queue, batch), 1000)
        self._expected_counts = expected_counts
        self._expected_skipped = expected_skipped

    def prepare_pipeline_config(self, input_queue, input_consumer):
        pipeline_config = get_yson_config(PIPELINE_CONFIG_PATH)
        computations = pipeline_config["spec"]["computations"]

        computations["reader"]["source_streams"]["queue"]["parameters"].update(
            {
                "queue_path": f"<cluster=primary>{input_queue}",
                "consumer_path": f"<cluster=primary>{input_consumer}",
                "finite": True,
            }
        )
        computations["counter"]["external_state_managers"]["/counts"]["parameters"][
            "path"
        ] = f"<cluster=primary>{self.work_yt_path}/word_counts"
        computations["counter"]["sinks"]["skipped_words"]["parameters"][
            "table_path"
        ] = f"<cluster=primary>{self.work_yt_path}/skipped_words"

        self.patch_config(pipeline_config)

        return self.dump_config_to_log_dir(pipeline_config, "pipeline.yson")

    def get_counts(self):
        rows = self.client.select_rows(f"word, [count] from [{self.work_yt_path}/word_counts]")
        return {row["word"]: row["count"] for row in rows}

    def get_skipped(self):
        rows = self.client.select_rows(f"word, length from [{self.work_yt_path}/skipped_words]")
        return {row["word"]: row["length"] for row in rows}

    @pytest.mark.authors(["timoninmaxim"])
    @pytest.mark.parametrize(
        ("workers_count", "controllers_count"),
        [
            pytest.param(1, 1, id="1c_1w"),
            pytest.param(4, 1, id="1c_4w"),
        ],
    )
    def test_basic(self, workers_count, controllers_count):
        input_queue = self.work_yt_path + "/input_queue"
        input_consumer = self.work_yt_path + "/consumer"
        self.prepare_environment(input_queue)
        pipeline_config_path = self.prepare_pipeline_config(input_queue, input_consumer)

        with self.start_flow_process_federation(
            pipeline_binary_args={
                "--config": pipeline_config_path,
            },
            workers_count=workers_count,
            controllers_count=controllers_count,
        ):
            self.wait_pipeline_state("completed")
            logging.info("pipeline completed")

            got_counts = self.get_counts()
            logging.info("Got counts: %s", got_counts)
            logging.info("Expected counts: %s", self._expected_counts)
            assert self._expected_counts == got_counts

            got_skipped = self.get_skipped()
            logging.info("Got skipped: %s", got_skipped)
            logging.info("Expected skipped: %s", self._expected_skipped)
            assert self._expected_skipped == got_skipped
