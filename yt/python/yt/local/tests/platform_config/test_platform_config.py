from yt.environment.api import LocalYtConfig
from yt.local import platform_config

import pytest


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_platform_defaults(monkeypatch, platform):
    monkeypatch.setattr(platform_config.sys, "platform", platform)
    monkeypatch.setattr(platform_config, "get_fqdn", lambda: "host.test")
    config = LocalYtConfig(fqdn=None)
    watcher = {}
    platform_config.apply_platform_defaults(config, watcher)
    if platform == "linux":
        assert config.fqdn == "host.test"
        assert config.jobs_environment_type is None
        assert config.address_resolver_config is None
        assert watcher == {}
    else:
        assert config.fqdn == "localhost"
        assert config.jobs_environment_type == "simple"
        assert config.address_resolver_config == {
            "enable_ipv4": True,
            "enable_ipv6": True,
            "resolve_hostname_into_fqdn": False,
        }
        assert watcher == {"disable_logrotate": True}


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_explicit_options_win(monkeypatch, platform):
    monkeypatch.setattr(platform_config.sys, "platform", platform)
    resolver = {
        "enable_ipv4": False,
        "localhost_name_override": "resolver.test",
        "resolve_hostname_into_fqdn": True,
    }
    config = LocalYtConfig(
        fqdn="cluster.test",
        jobs_environment_type="porto",
        address_resolver_config=resolver,
    )
    watcher = {"disable_logrotate": False, "logs_rotate_interval": 42}
    platform_config.apply_platform_defaults(config, watcher)
    assert config.fqdn == "cluster.test"
    assert config.jobs_environment_type == "porto"
    assert all(config.address_resolver_config[key] == value for key, value in resolver.items())
    assert "enable_ipv6" not in resolver
    assert watcher == {"disable_logrotate": False, "logs_rotate_interval": 42}
