from yt.common import get_fqdn
from yt.environment.api import LocalYtConfig

import sys


def apply_platform_defaults(config: LocalYtConfig, watcher_config: dict) -> None:
    """Fills platform-specific defaults for options that were not set explicitly."""
    config.fqdn = config.fqdn or ("localhost" if sys.platform == "darwin" else get_fqdn())
    if sys.platform != "darwin":
        return
    if config.jobs_environment_type is None:
        config.jobs_environment_type = "simple"
    watcher_config.setdefault("disable_logrotate", True)
    resolver_config = {
        "enable_ipv4": True,
        "enable_ipv6": True,
        "resolve_hostname_into_fqdn": False,
    }
    resolver_config.update(config.address_resolver_config or {})
    config.address_resolver_config = resolver_config
