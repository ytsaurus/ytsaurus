from yt_env_setup import YTEnvSetup

from yt.environment.porto_helpers import porto_available

import pytest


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
        cls.porto_volume_path = None
        if not porto_available():
            pytest.skip("Porto is not available")

        import porto
        properties = {
            "backend": cls.PORTO_VOLUME_BACKEND,
            "space_limit": str(cls.PORTO_VOLUME_SIZE),
        }
        if cls.PORTO_VOLUME_INODE_LIMIT is not None:
            properties["inode_limit"] = str(cls.PORTO_VOLUME_INODE_LIMIT)
        cls.porto_volume_path = porto.Connection().CreateVolume(**properties).path
        super().start_envs()

    @classmethod
    def teardown_class(cls):
        try:
            super().teardown_class()
        finally:
            if cls.porto_volume_path is not None:
                import porto
                porto.Connection().UnlinkVolume(cls.porto_volume_path)
