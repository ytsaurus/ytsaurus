"""End-to-end companion-resource test for the C++ companion.

The resources are registered via ``TPipeline::AddResource`` and reached from the
process function through ``IRuntimeInitContext::GetStaticResource``; the
worker lifecycle scenario lives in ``CompanionResourceTestBase``.
"""

from pathlib import Path

import pytest
import yatest.common

from yt.common import wait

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
