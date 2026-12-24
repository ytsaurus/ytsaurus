## Odin


Is released as a docker image. Installation details are available in the [Odin installation guide](https://ytsaurus.tech/docs/ru/admin-guide/install-odin).




**Releases:**

{% cut "**0.0.11**" %}

**Release date:** 2026-12-04


**Release page:** [0.0.11](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.11)


**Docker image:** [0.0.11](https://github.com/orgs/ytsaurus/packages/container/odin-chart/1698914477?tag=0.0.11)


#### Features
- Add the `gpu_sre_alerts` check, enabled by default. It reports the `nodes_with_insufficient_resource_limits` and `manage_scheduling_segments` scheduler alerts. The `scheduler_alerts` check no longer reports `manage_scheduling_segments` [86e18c6c8bdc1097b52136e4656f486b62f5560e]
- Separate the `nodes_without_pool_tree` scheduler alert into a new `scheduler_alerts_nodes_without_pool_tree` check, enabled by default [f7c81422d1709fcf40eed2017bef512e233e378c]
- The `proxy` and `oauth_health` checks send requests to HTTP proxies over HTTPS if the cluster address in `config.odin.clusters[].proxy` starts with `https://` [cea0945f559f85f04f94157849c2ab2af4660469, 98717b1d8e6d1d5ea557bede290e174776cac6a6]
- Add the `monitoring_scheme` option to the `quorum_health` and `clock_quorum_health` checks, `http` by default. Set it to `https` if the monitoring port uses TLS [fe008c955af6d044f13c40675cb7b298065a3d86]
- The `controller_agent_uptime` check can be muted with the `mute_until` attribute of `//sys/admin/odin/controller_agent_uptime`. Until that time, the check becomes partially available instead of unavailable when a controller agent reconnects [08f6a7cadf85b03f07bcb2424882efbf68ee216c]
- The `dynamic_table_replication` check becomes unavailable if `preferred_sync_replica_clusters` in the replicator hint of the cluster stays non-empty for 24 hours [778cb0986a94bacecee2ae00673893a0f997c397]

#### Fixes
- The `query_tracker_alerts` check skips banned Query Tracker instances [e6387c2d7dcd22503028e60118e2e039ddd6a9ea]
- If a queue agent instance does not return its alerts in time, the `queue_agent_alerts` check becomes partially available instead of failing. The timeout is set in milliseconds by the new `get_alerts_timeout` option, 15000 by default [7a881b3723b3e5b676284e3f22bc04211ea1f198]
- The `queue_agent_alerts` check skips instances with the `maintenance` attribute. It reports queue agents as unavailable only if all instances have failed, are banned, or are in maintenance. Previously, more than half was enough [e5545dec7a881474225194178704c4442f6e3a09, f229005072dbaa37a3e2089a2331c800b5849161, bdface9bdfa5119a5ed79faa709549cbdb0092f1]
- Increase the connection timeout in the `quorum_health` and `clock_quorum_health` checks from 5 to 15 seconds [5aebcaa4baeb3a51bef037be7abb232f7cea87d2]
- The `dynamic_table_replication` check keeps creating its replicated tables on the metacluster while replication is manually disabled [661672e54fc50f37fba25af6c002ec52ac7a3a9c]

#### Security
- Update Flask to 3.1.3 and Werkzeug to 3.1.9 [b130d9e4a6185b762016320d4ec88931a8cbf70a]
- Update `pprof` and build it with Go 1.27 [db33bd05db5c557b9415b4b2c122cd18f4c9a528]
- Remove `pip` from the Odin virtual environment [08484906c03fd01477112fe3a8abeb820ae95746]

#### Breaking Changes
- The `scheduler_alerts_nodes_with_insufficient_resource_limits` check is replaced with `gpu_sre_alerts`. If `values.yaml` overrides the old check, move its settings to `gpu_sre_alerts`. In dashboards and alerts, replace the `yt_odin_scheduler_alerts_nodes_with_insufficient_resource_limits` metric with `yt_odin_gpu_sre_alerts` [86e18c6c8bdc1097b52136e4656f486b62f5560e]
- The `choas_metaclusters` option of the `dynamic_table_replication` check is renamed to `chaos_metaclusters`. If this check is enabled, rename the option in `values.yaml` [eafb5d0b71b5acf4639bc99a734bd694d65315a3]

{% endcut %}


{% cut "**0.0.10**" %}

**Release date:** 2026-06-01


**Release page:** [0.0.10](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.10)


**Docker image:** [0.0.10](https://github.com/orgs/ytsaurus/packages/container/odin-chart/907524343?tag=0.0.10)


#### Features:
- Add `PrometheusRule` generation for Odin checks, read more in the [documentation](https://ytsaurus.tech/docs/en/admin-guide/install-odin) [f38559d4b90d72d63efae09085895d9b86045767]
- Separate insufficient node resources alert into a new `scheduler_alerts_nodes_with_insufficient_resource_limits` check [8cd9141d5012e949aa42d30dad1506cbb5157684]


{% endcut %}


{% cut "**0.0.9**" %}

**Release date:** 2026-04-20


**Release page:** [0.0.9](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.9)


**Docker image:** [0.0.9](https://github.com/orgs/ytsaurus/packages/container/odin-chart/810778603?tag=0.0.9)


#### Features
- Add new odin checks: `cypress_commands`, `read_static_table_commands`, `write_static_table_commands` [19f4319f81ebe8541cbbb1c2e90c3624f29c0a8e, 8d758f30284fb63c24aa1a4f354121db985ff1d3]

#### Fixes:
- Fixed IPv4/IPv6 dual-stack binding issues [545338d48c649f9248fb9fd4a131297771410c60]

#### Breaking Changes
- Value `host: "::"` is no longer valid. To listen on all interfaces, you must use `host: "*"`. If you haven't explicitly overridden the `host` parameter in your `values.yaml`, no action is required [545338d48c649f9248fb9fd4a131297771410c60]
- The `config.webservice.debug` parameter has been removed from `values.yaml` [545338d48c649f9248fb9fd4a131297771410c60]


{% endcut %}


{% cut "**0.0.8**" %}

**Release date:** 2026-03-23


**Release page:** [0.0.8](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.8)


**Docker image:** [0.0.8](https://github.com/orgs/ytsaurus/packages/container/odin-chart/752466721?tag=0.0.8)


#### Fixes
- Fixed an issue with creating non-reusable sockets [c0d18d14808f9e086ba0b2d568f26174d9387fb9]
- Fixed the incorrect `check_virtual_map_size` behavior on failed Odin checks [399dcfe92e222fe2fae5a963323e81a511f18510]
- Fixed multiple issues in Odin virtual map checks [3e812ec48ba2016e1d73a8db7c2c9b1601517b66, c37a2a70c6e55e62348bec5cbf07d54375129498, ca3698d07e7ddac28194cbc2e69f8ff583018c50]
- Added retries for `all writes disabled` exceptions during storage writes to prevent Odin restarts caused by tablet cell bundle overloads [178f0a3df344e341ad420c479a3e06fad131e9d6]
- Fixed the insufficient timeout for the `stuck_missing_part_chunks` Odin check [9eca40a6f830a144023544ccd5b0bb07cb6d046b]


{% endcut %}


{% cut "**0.0.7**" %}

**Release date:** 2026-02-02


**Release page:** [0.0.7](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.7)


**Docker image:** [0.0.7](https://github.com/orgs/ytsaurus/packages/container/odin-chart/667861164?tag=0.0.7)


#### Fixes
- Fix `Missing Part Chunks` check
- Enable `Quorum Missing Chunks` check by default
- Enable `Inconsistently Placed Chunks` check by default


{% endcut %}


{% cut "**0.0.6**" %}

**Release date:** 2026-01-26


**Release page:** [0.0.6](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.6)


**Docker image:** [0.0.6](https://github.com/orgs/ytsaurus/packages/container/odin-chart/657705318?tag=0.0.6)


#### Features
- Add `system_quotas_yt_job_logs` check
- Add Odin checks for chunk samples

#### Fixes
- Fix `tmp_node_count` check when directory is missing
- Fix inability to rise immediately after falling
- Fix wrong attribute name in `queue_agent_alerts`


{% endcut %}


{% cut "**0.0.5**" %}

**Release date:** 2025-11-19


**Release page:** [0.0.5](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.5)


**Docker image:** [0.0.5](https://github.com/orgs/ytsaurus/packages/container/odin-chart/582216203?tag=0.0.5)


We are happy to announce the first public release of **Odin** — a monitoring service for YTsaurus clusters.

Step-by-step installation guide is available here: [Odin Deployment Guide](https://ytsaurus.tech/docs/en/admin-guide/install-odin)

{% endcut %}

