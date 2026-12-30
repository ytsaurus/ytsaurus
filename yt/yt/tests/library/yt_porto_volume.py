from yt_env_setup import YTEnvSetup

from yt.environment.porto_helpers import porto_available

import pytest

from contextlib import ExitStack
import os
import tempfile


class PortoVolumeMixin:
    """Place before YTEnvSetup or its subclass to provide a Porto volume at porto_volume_path."""

    PORTO_VOLUME_BACKEND: str
    PORTO_VOLUME_SIZE: int
    PORTO_VOLUME_INODE_LIMIT: int | None = None

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        mro = cls.__mro__
        bases_after_mixin = mro[mro.index(PortoVolumeMixin) + 1:]
        if YTEnvSetup not in bases_after_mixin:
            raise TypeError(f"{cls.__name__} must list PortoVolumeMixin before YTEnvSetup")

    # XXX(dann239): We use start_envs instead of setup_class here, because
    # teardown_class is not guaranteed to be called for every setup_class.
    @classmethod
    def start_envs(cls):
        cls._porto_volume_resources = ExitStack()
        if not porto_available():
            pytest.skip("Porto is not available")

        import porto
        properties = {
            "backend": cls.PORTO_VOLUME_BACKEND,
            "space_limit": str(cls.PORTO_VOLUME_SIZE),
        }
        if cls.PORTO_VOLUME_INODE_LIMIT is not None:
            properties["inode_limit"] = str(cls.PORTO_VOLUME_INODE_LIMIT)
        if cls.PORTO_VOLUME_BACKEND == "loop":
            # YTEnv recreates path_to_run on startup. Give Porto an empty sibling
            # directory on the CI tmpfs so it creates and formats loop.img there.
            sandbox = os.path.dirname(os.path.realpath(cls.path_to_run))
            storage = cls._porto_volume_resources.enter_context(tempfile.TemporaryDirectory(dir=sandbox))
            properties.update(fs_type="ext4", storage=storage)

        connection = porto.Connection()
        cls.porto_volume_path = connection.CreateVolume(**properties).path
        cls._porto_volume_resources.callback(connection.UnlinkVolume, cls.porto_volume_path)
        super().start_envs()

    @classmethod
    def teardown_class(cls):
        try:
            super().teardown_class()
        finally:
            cls._porto_volume_resources.close()


class PortoQuotaEnvSetup(PortoVolumeMixin, YTEnvSetup):
    """Keep the writable layers of job root volumes on a quota-capable slot filesystem."""

    USE_PORTO = True
    PORTO_VOLUME_BACKEND = "loop"
    PORTO_VOLUME_SIZE = 256 * 1024**2

    @classmethod
    def apply_config_patches(cls, configs, ytserver_version, cluster_index, cluster_path):
        super().apply_config_patches(configs, ytserver_version, cluster_index, cluster_path)
        # Tests with multiple media build their location lists in modify_node_config.
        for node_index, config in enumerate(configs["node"]):
            for index, location in enumerate(config["exec_node"]["slot_manager"]["locations"]):
                name = f"slots-{cluster_index}-{node_index}-{index}"
                location["path"] = os.path.join(cls.porto_volume_path, name)
