"""End-to-end companion-resource test for the C++ companion.

The resources are registered via ``TPipeline::AddResource`` and reached from the
process function through ``IRuntimeInitContext::GetStaticResource``; the
worker lifecycle scenario lives in ``CompanionResourceTestBase``.
"""

from pathlib import Path

import pytest
import yatest.common

from yt.common import wait

from yt.yt.flow.library.python.integration_test_base.helpers import get_yson_config
from yt.yt.flow.library.python.integration_test_base.yt_flow_cpp_base import (
    FlowTestCppCompanionBase,
)
from yt.yt.flow.tests.companion.resource.common.companion_resource_test_base import (
    CompanionResourceTestBase,
    find_companion_pids,
    greeting_resources_initialized,
)

COMPANION_BINARY = yatest.common.binary_path("yt/yt/flow/tests/companion/resource/cpp/companion/companion")


class TestCompanionResource(CompanionResourceTestBase, FlowTestCppCompanionBase):
    CPP_COMPANION_BINARY = COMPANION_BINARY
    PIPELINE_CONFIG_PATH = yatest.common.source_path(f"{yatest.common.context.project_path}/pipeline.yson")
    COMPANION_CMDLINE_MARKER = COMPANION_BINARY

    @pytest.mark.authors(["sergeypozdeev"])
    def test_controller_companion_initializes_greeting(self):
        self.prepare_queues()
        pipeline_config_path = self.prepare_pipeline_config(load_greeting_on_controller=True)
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": pipeline_config_path},
        ) as federation:
            row = self.insert_until_output("controller-greeting", lambda _: True, timeout=240)
            assert row["greeting"] == "hello"
            assert row["dependency_value"] == "dependency-v1"

            worker = federation.workers[0]
            assert row["pid"] in find_companion_pids(self.COMPANION_CMDLINE_MARKER, worker.companion_port)

            controller = federation.controllers[0]
            controller_log = (
                Path(self.path_to_flow_logs) / f"{controller.mode.value}_{controller.process_index}_FilteredDebug.log"
            )

            wait(
                lambda: greeting_resources_initialized(controller_log.read_bytes()),
                error_message="Controller companion did not initialize both greeting resources",
                timeout=60,
                ignore_exceptions=True,
            )
            assert row["pid"] not in find_companion_pids(self.COMPANION_CMDLINE_MARKER, controller.companion_port)

    @pytest.mark.authors(["sergeypozdeev"])
    def test_state_access_shares_controller_companion(self):
        self.prepare_queues()
        config = get_yson_config(self.prepare_pipeline_config(load_greeting_on_controller=True))
        mapper = config["spec"]["computations"]["mapper"]
        path = self.work_yt_path + "/external_state"
        self.client.create(
            "table",
            path,
            attributes={
                "dynamic": True,
                "schema": [
                    {
                        "name": "hash",
                        "type": "uint64",
                        "expression": "farm_hash(key)",
                        "sort_order": "ascending",
                    },
                    {"name": "key", "type": "string", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
                "tablet_cell_bundle": self.tablet_cell_bundle,
                "primary_medium": self.primary_medium,
                "enable_dynamic_store_read": True,
            },
        )
        self.client.mount_table(path, sync=True)
        self.client.insert_rows(path, [{"key": "saved", "value": 42}])
        mapper["external_state_managers"] = {
            "/state": {
                "external_state_manager_class_name": "NYT::NFlow::TSimpleExternalStateManager",
                "parameters": {"path": f"<cluster=primary>{path}"},
            },
        }
        config_path = self.dump_config_to_log_dir(config, "pipeline.yson")
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config_path},
        ) as federation:
            self.insert_until_output("state-access", lambda _: True, timeout=240)
            controller_port = federation.controllers[0].companion_port
            pids = find_companion_pids(self.COMPANION_CMDLINE_MARKER, controller_port)
            query = {
                "computation_id": "mapper",
                "target": "external_key_state",
                "name": "/state",
                "key": {"key": "saved"},
            }
            result = self.client.read_states(self.pipeline_path, **query)
            assert not result["errors"]
            states = [row["states"] for row in result["external_key_states"]]
            assert states == [{"/state": {"value": 42}}]
            assert find_companion_pids(self.COMPANION_CMDLINE_MARKER, controller_port) == pids

            self.client.pause_pipeline(self.pipeline_path)
            self.wait_pipeline_state("paused")
            preview = self.client.delete_states(
                self.pipeline_path,
                force=True,
                commit=False,
                **query,
            )
            assert not preview["errors"]
            assert not preview["committed"]
            assert preview["matched_states"]["external_key_states"]["total"] == 1
            assert find_companion_pids(self.COMPANION_CMDLINE_MARKER, controller_port) == pids
