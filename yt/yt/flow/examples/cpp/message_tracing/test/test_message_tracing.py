import yt.wrapper

from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase

import pytest
import yatest.common

from .yt_sync import run_yt_sync

PIPELINE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/../pipeline.yson")

INPUT_ROWS = [
    {
        "$tablet_index": 0,
        "id": 1,
        "text": "  alpha  ",
        "traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
    },
    {
        "$tablet_index": 0,
        "id": 2,
        "text": "  beta  ",
        "traceparent": "00-fedcba9876543210fedcba9876543210-fedcba9876543210-01",
    },
    {"$tablet_index": 0, "id": 3, "text": "  gamma  "},
]


class Test(FlowTestBase):
    FLOW_BINARY_PATH = yatest.common.binary_path(f"{yatest.common.context.project_path}/../message_tracing")

    @pytest.mark.authors(["sergeypozdeev"])
    def test_normalizes_messages_with_and_without_trace_context(self):
        cluster = self.primary_cluster_name
        run_yt_sync(cluster, self.work_yt_path)

        input_queue = f"{self.work_yt_path}/input_queue"
        consumer = f"{self.work_yt_path}/consumer"
        output_queue = f"{self.work_yt_path}/output_queue"
        self.client.insert_rows(input_queue, INPUT_ROWS)

        config = get_yson_config(PIPELINE_CONFIG_PATH)
        computation = config["spec"]["computations"]["normalize"]
        computation["source_streams"]["queue"]["parameters"].update(
            queue_path=f"<cluster={cluster}>{input_queue}",
            consumer_path=f"<cluster={cluster}>{consumer}",
            finite=True,
        )
        computation["sinks"]["queue"]["parameters"]["queue_path"] = output_queue
        self.patch_config(config)
        config_path = self.dump_config_to_log_dir(config, "pipeline.yson")

        with self.start_flow_process_federation(pipeline_binary_args={"--config": config_path}):
            self.wait_pipeline_state("completed", timeout=240)

        rows = self.client.select_rows(
            f"id, text from [{output_queue}]", format=yt.wrapper.format.YsonFormat(encoding=None)
        )
        assert sorted((row[b"id"], row[b"text"]) for row in rows) == [(1, b"alpha"), (2, b"beta"), (3, b"gamma")]
