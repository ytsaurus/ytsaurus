from yt.environment import arcadia_interop
from yt.environment.components.job_log_viewer import JobLogViewer
import yt.local as yt_local

import errno
import os
import yatest.common


class _YtLocalCluster(object):
    def __init__(self, name, index, work_dir, config, package_dir):
        self.yt_id = name
        self.yt_work_dir = None
        self.yt_proxy_port = None
        self.yt_local_exec = None
        self.job_log_viewer_url = None

        self._destination = work_dir
        self._yt_cell_tag = (index + 1) * 10
        self._yt_config = dict(config)
        self._group_components = self._yt_config.pop("group_components", [])
        self._yt_instance = None
        self._yt_client = None
        self._yt_cluster_config = dict()
        self._package_dir = package_dir

    def prepare_local_yt(self):
        try:
            os.makedirs(self._destination)
        except OSError as e:
            if e.errno != errno.EEXIST:
                raise
        self.yt_work_dir = arcadia_interop.prepare_yt_environment(self._destination, package_dir=self._package_dir)

        os.environ["PATH"] = os.pathsep.join([self.yt_work_dir, os.environ.get("PATH", "")])

        self._yt_instance = yt_local.start(
            path=self.yt_work_dir,
            id=self.yt_id,
            cell_tag=self._yt_cell_tag,
            prepare_only=True,
            **self._yt_config,
        )

    def start_local_yt(self):
        self._yt_instance.start()
        if "components" in self._yt_config:
            components = yt_local.run_components(self._yt_instance, self._yt_config["components"])
            self.job_log_viewer_url = next(
                (component.address for component in components if isinstance(component, JobLogViewer)), None
            )

        self.yt_proxy_port = int(self._yt_instance.get_http_proxy_address().split(":")[1])
        self.yt_local_exec = [arcadia_interop.search_binary_path("yt_local")]
        self._yt_client = self._yt_instance.create_client()

    def stop_local_yt(self):
        self._yt_instance.stop()

    def start_group_components(self, clusters):
        component_env = {}
        environments = [cluster.get_yt_instance() for cluster in clusters]
        for spec in self._group_components:
            config = dict(spec.get("config", {}), clusters=environments, build_root=yatest.common.build_path())
            (component,) = yt_local.run_components(self._yt_instance, [dict(spec, config=config)])
            if "address_env" in spec:
                component_env[spec["address_env"]] = component.address
        return component_env

    def get_yt_client(self):
        return self._yt_client

    def get_proxy_address(self):
        return "localhost:%d" % self.yt_proxy_port

    def get_yt_instance(self):
        return self._yt_instance


def yt_cluster_factory(name, index, work_dir, config, package_dir):
    return _YtLocalCluster(
        name=name,
        index=index,
        work_dir=work_dir,
        config=config,
        package_dir=package_dir,
    )
