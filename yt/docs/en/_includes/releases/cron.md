## Cron


Release notes for this component.




**Releases:**

{% cut "**0.0.5**" %}

**Release date:** 2026-12-04


**Release page:** [0.0.5](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/cron/0.0.5)


**Helm chart:** [0.0.5](https://github.com/orgs/ytsaurus/packages/container/cron-chart/1696207029?tag=0.0.5)


#### Features
- Add the `--dry-run` option to `clear_tmp`. With it, the task goes through the cleanup and logs the number of objects it would remove, but does not remove anything [6fca46f500bfa134b89753d5e0174fc6a047353e, 8e36f4dbfcb9db08a378a50ab1c0751d85e76c3b]
- Add the `--dont-prune-white-list` option to `clear_tmp`. It limits the `dont_prune` protection to the listed node owners. By default, the protection works for all owners, as before [62a1a173acb878738361846f58e70930fcb5b4f1]
- `clear_tmp` logs the effective limits, the calculated usage, and a summary of collected, skipped, and removed objects [f81f7d0a3fc4164b54aca6e9d03028bee4adf00c, 8ffcd76635baf63db0c03666f39ab1b2feb54b37]
- `export_master_snapshot` exports additional attributes: `table_backup_enabled`, `pipeline_name`, `pipeline_format_version`, and the arming time, last reset time, and user of `expiration_time` and `expiration_timeout` [4a8ac2436d09148e43653832d30d932c3a82b4cc, 8dee58f25d27e9759a52bb37fc2d53475a0c2df9, da7f81189700b3a8ac470684abbc1ec52ea7f95f]
- `validate_master_snapshot` and `export_master_snapshot` read client settings from environment variables such as `YT_CONFIG_PATCHES` [5882608e7e281da88978e81cbf078ce5c045078e]
- The image is now based on Ubuntu 24.04 and uses Python 3.12 instead of 3.11 [c081681bf615b723ad568e0be5322918648f496e]

#### Fixes
- `clear_tmp` counts objects that must not be removed, such as locked or `dont_prune` ones, before the removable ones. Previously, these objects could keep the usage above the limit while removable objects were left in place [b5b76452f714e011c07508a1c96343aa8b27474f]
- When `clear_tmp` cleans up empty directories, it counts all directories towards the node count limit and removes only as many empty ones as needed. Previously, all empty directories were removed once the limit was exceeded [6fca46f500bfa134b89753d5e0174fc6a047353e, 8e36f4dbfcb9db08a378a50ab1c0751d85e76c3b, 8ffcd76635baf63db0c03666f39ab1b2feb54b37]
- Increase the request timeout of `clear_tmp` from 1 to 2 minutes and retry failed requests for up to 10 minutes [b52560dc2ff7e8b976866155df68d41bc24711f7]

#### Breaking Changes
- `clear_tmp` counts objects that exceed the per-owner limits towards the total limits as well. If both kinds of limits are set, as in the default `clear_tmp_location` job, high usage by one user can lead to the removal of older objects of other users [b5b76452f714e011c07508a1c96343aa8b27474f]

{% endcut %}


{% cut "**0.0.4**" %}

**Release date:** 2026-02-13


**Release page:** [0.0.4](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/cron/0.0.4)


**Helm chart:** [0.0.4](https://github.com/orgs/ytsaurus/packages/container/cron-chart/689408263?tag=0.0.4)


#### Features
- Introduce snapshot processing cron tasks. See [documentation](https://ytsaurus.tech/docs/en/admin-guide/install-cron#process_master_snapshot) for details. [fdacc5428e1cfc107c71dc1dc0212ec23c708edd]

#### Fixes
- Fix short timeout in `clear-tmp` cron task [511aa1ce1f053263182382aa2a6a33b4e2989ff3]


{% endcut %}


{% cut "**0.0.2**" %}

**Release date:** 2025-04-24


**Release page:** [0.0.2](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/cron/0.0.2)


**Helm chart:** [0.0.2](https://github.com/orgs/ytsaurus/packages/container/cron-chart/401688677?tag=0.0.2)


#### Fixes

- Renamed the `prune_offline_servers` script to `prune_offline_cluster_nodes`.

{% endcut %}


{% cut "**0.0.1**" %}

**Release date:** 2025-04-11


**Release page:** [0.0.1](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/cron/0.0.1)


**Helm chart:** [0.0.1](https://github.com/orgs/ytsaurus/packages/container/cron-chart/393601221?tag=0.0.1)


Initial release of the YTsaurus Cron.

#### Features
- Installs a configurable set of cron jobs for YTsaurus cluster maintenance
- Built-in jobs include:
    - clear_tmp_location
    - clear_tmp_files
    - clear_tmp_trash
    - prune_offline_servers
- Support for custom job definitions via additionalJobs
- Secure token configuration via direct value or Kubernetes Secret
- Customizable resource settings, schedule policies, and concurrency control

{% endcut %}

