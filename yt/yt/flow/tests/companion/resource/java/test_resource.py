"""End-to-end companion-resource test for the Java companion.

The resources are registered via ``PipelineContext.registerResourceClass`` and
reached from the process function through ``RuntimeContext.getResource``; the
scenario itself lives in ``CompanionResourceTestBase``. The companion JVM is
identified by its main class rather than a binary path.
"""

import pytest
import yatest.common

from yt.common import wait

from yt.yt.flow.library.python.integration_test_base.yt_flow_java_base import (
    FlowTestJavaBase,
)
from yt.yt.flow.tests.companion.resource.common.companion_resource_test_base import (
    CompanionResourceTestBase,
    greeting_resources_initialized,
)


class TestCompanionResource(CompanionResourceTestBase, FlowTestJavaBase):
    JAVA_RUNNER_BINARY_DIR = yatest.common.binary_path(f"{yatest.common.context.project_path}/companion/")
    JAVA_MAIN_CLASS = "tech.ytsaurus.flow.tests.resource.PipelineMain"
    PIPELINE_CONFIG_PATH = yatest.common.source_path(
        f"{yatest.common.context.project_path}/companion/src/main/resources/pipeline.yson"
    )
    COMPANION_CMDLINE_MARKER = "tech.ytsaurus.flow.tests.resource.PipelineMain"

    @pytest.mark.authors(["sergeypozdeev"])
    def test_vanilla_controller_companion_initializes_greeting(self):
        self.prepare_queues()
        config = self.prepare_pipeline_config(load_greeting_on_controller=True)
        node_config = {}
        self.patch_config(node_config)
        # Use the vanilla logger, which mirrors resource initialization to the job's stderr.
        del node_config["logging"]
        with self.start_flow_process_federation(
            pipeline_binary_args={"--config": config},
            use_vanilla_jobs=True,
            vanilla_config_patch={"node_config": node_config},
        ):
            row = self.insert_until_output("controller-greeting", lambda _: True, timeout=240)
            assert row["greeting"] == "hello"
            assert row["dependency_value"] == "dependency-v1"

            alias = self.client.get(f"{self.pipeline_path}/@current_vanilla_operation/alias")
            operation_id = self.client.get_operation(operation_alias=alias, attributes=["id"], include_runtime=True)[
                "id"
            ]

            def controller_initialized_resources():
                jobs = self.client.list_jobs(operation_id, job_state="running")["jobs"]
                for job in jobs:
                    if job.get("task_name") != "controller":
                        continue
                    stderr = self.client.get_job_stderr(operation_id, job["id"]).read()
                    return greeting_resources_initialized(stderr)
                return False

            # The native controller logs this only after the registered Java resource returns
            # success from ResourceExecute. The worker's stderr is excluded.
            wait(
                controller_initialized_resources,
                error_message="Controller JVM did not initialize both greeting resources",
                timeout=60,
                ignore_exceptions=True,
            )
