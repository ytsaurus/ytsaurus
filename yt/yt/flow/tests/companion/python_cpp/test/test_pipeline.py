"""The existing runner and worker drive Python logic through both companion hosts."""

import os

import pytest
import yatest.common
import yt.wrapper

from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config, nested_setdefault
from yt.yt.flow.library.python.integration_test_base.yt_flow_python_base import FlowTestPythonBase
from yt.yt.flow.library.python.integration_test_base.yt_sync_preset import run_yt_sync


class Test(FlowTestPythonBase):
    @pytest.mark.authors(["sergeypozdeev"])
    @pytest.mark.parametrize("backend", ["grpc", "cpp"])
    def test_worker_source_and_transform(self, backend):
        if backend == "cpp" and os.environ.get("YT_FLOW_OS_TEST_MODE") == "1":
            from flow_os_companion import require_bindings

            require_bindings("native")
        self.PYTHON_COMPANION_BINARY = yatest.common.binary_path(
            "yt/yt/flow/tests/companion/python_cpp/python_companion"
        )
        schema = [
            {"name": "data", "type": "string"},
            {"name": "event_ts", "type": "uint64"},
            {"name": "$timestamp", "type": "uint64"},
            {"name": "$cumulative_data_weight", "type": "int64"},
        ]
        run_yt_sync(
            self.primary_cluster_name,
            self.work_yt_path,
            tablet_cell_bundle=self.tablet_cell_bundle,
            primary_medium=self.primary_medium,
            add_input_queue_and_consumer=True,
            input_queue_schema=schema,
            add_output_queue=True,
            output_queue_schema=schema,
        )
        input_queue = f"{self.work_yt_path}/input_queue"
        output_queue = f"{self.work_yt_path}/output_queue"
        rows = [{"data": f"row_{i}", "event_ts": 1000, "$tablet_index": 0} for i in range(8)]
        self.client.insert_rows(input_queue, rows)
        config = get_yson_config(yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline.yson"))
        nested_setdefault(config, "spec", "computations", "reader", "source_streams", "queue", "parameters").update(
            {
                "queue_path": f"<cluster={self.primary_cluster_name}>{input_queue}",
                "consumer_path": f"<cluster={self.primary_cluster_name}>{self.work_yt_path}/consumer",
                "finite": True,
            }
        )
        config["spec"]["computations"]["passthrough"]["sinks"]["queue"]["parameters"]["queue_path"] = output_queue
        if backend == "cpp":
            config["spec"]["resources"]["CompanionManager"]["parameters"]["transport"] = "yt_rpc"
        self.patch_config(config)
        config_path = self.dump_config_to_log_dir(config, "pipeline.yson")
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config_path}, workers_count=1, controllers_count=1
        ):
            self.wait_pipeline_state("completed", timeout=240)
        result = self.client.select_rows(f"* from [{output_queue}]", format=yt.wrapper.format.YsonFormat(encoding=None))
        assert sorted(row[b"data"].decode() for row in result) == sorted(row["data"].upper() for row in rows)
