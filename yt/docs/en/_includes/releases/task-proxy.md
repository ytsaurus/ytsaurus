## Task-proxy


Release notes for this component.




**Releases:**

{% cut "**0.7.1**" %}

**Release date:** 2026-12-04


**Release page:** [0.7.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.7.1)


**Helm chart:** [0.7.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1699057489?tag=0.7.1)


#### YTsaurus Task Proxy 0.7.1

This patch release updates the Go toolchain and server dependencies for security fixes.

- Build the server with Go `1.27.4`. The Go module now declares `1.26.0` as its minimum Go version.
- Update gRPC to `1.83.2` and refresh `golang.org/x` dependencies, Envoy Go control-plane dependencies, and Protobuf.

[Dependency and toolchain updates (#21)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/21) · [Full changelog](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.7.0...release/0.7.1)


{% endcut %}


{% cut "**0.7.0**" %}

**Release date:** 2026-12-04


**Release page:** [0.7.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.7.0)


**Helm chart:** [0.7.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1697605742?tag=0.7.0)


#### YTsaurus Task Proxy 0.7.0

#### What's changed

- Configure the deadline for the entire Envoy authorization check with `timeouts.authCheckTimeout` (default `800ms`). Configure the timeout for each light YTsaurus SDK call, including retries, with `timeouts.ytLightRequestTimeout` (default `10s`). The defaults also apply when upgrading with `helm upgrade --reuse-values`.
- Per-user authorization request metrics are off by default. Enable them with `monitoring.userRequestMetricsEnabled`. The `yt_task_proxy_user_requests_total` counter tracks requests with a verified YTsaurus login and breaks them down by cache status and authorization result, including denied requests. Idle series expire after 24 hours by default. Set `monitoring.userRequestMaxUsers` to bound the number of tracked logins per replica. Requests from additional logins are counted in `yt_task_proxy_user_requests_overflow_total` while the cap is reached.

#### Upgrade notes

- When `monitoring.enabled` is set, the chart's ServiceMonitor or VMServiceScrape now scrapes the internal `<release>-metrics` ClusterIP Service. Use the Prometheus `job` label to select the Helm release name. Update custom scrape targets and queries that match the old `service` label.
- Before enabling per-user metrics, restrict direct access to Pod port `9102` to trusted scrapers and restrict access to the monitoring backend. The endpoint exposes YTsaurus logins and accepts unauthenticated requests on that port.

[Full changelog](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.6.0...release/0.7.0)

[Authorization timeouts (#17)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/17) · [Per-user metrics (#20)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/20)


{% endcut %}


{% cut "**0.6.0**" %}

**Release date:** 2026-10-13


**Release page:** [0.6.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.6.0)


**Helm chart:** [0.6.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1421845780?tag=0.6.0)


#### YTsaurus Task Proxy 0.6.0

This release improves service discovery resilience during transient YTsaurus API failures.

#### What’s changed

- Preserves the last successfully discovered routes for an operation when YTsaurus requests temporarily fail.
- Prevents partial discovery results from reaching Envoy, authorization data, or the YTsaurus `services` table.
- Continues refreshing healthy operations when discovery fails for another operation.
- Correctly removes cached routes when an operation disappears, is disabled, becomes invalid, or has no active services.
- Improves running-operation pagination by using the YTsaurus `Incomplete` marker and validating cursor progress.
- Prevents a cancelled discovery pass from replacing the last complete state.

#### Upgrade notes

The release is backward-compatible and requires no configuration changes or migrations.

**Full changelog:** [`release/0.5.0...release/0.6.0`](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release%2F0.5.0...release%2F0.6.0)

**Related change:** [#15](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/15)

{% endcut %}


{% cut "**0.5.0**" %}

**Release date:** 2026-09-23


**Release page:** [0.5.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.5.0)


**Helm chart:** [0.5.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1286202965?tag=0.5.0)


#### What's Changed
* Add explicit websocket protocol for task services by @wo1f in https://github.com/ytsaurus/ytsaurus-task-proxy/pull/14

#### New Contributors
* @wo1f made their first contribution in https://github.com/ytsaurus/ytsaurus-task-proxy/pull/14

**Full Changelog**: https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.4.1...release/0.5.0

{% endcut %}


{% cut "**0.4.1**" %}

**Release date:** 2026-08-10


**Release page:** [0.4.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.4.1)


**Helm chart:** [0.4.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1116607758?tag=0.4.1)


fix build scripts

{% endcut %}


{% cut "**0.4.0**" %}

**Release date:** 2026-08-10


**Release page:** [0.4.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.4.0)


#### Added

- Prometheus metrics for service discovery, YTsaurus requests, and authorization.
- Helm support for `ServiceMonitor` / `VMServiceScrape` and alert rules for Prometheus or VictoriaMetrics.
- Authorization-result caching with configurable TTL, capacity, backend-request concurrency, and proactive refresh.
- A Grafana dashboard for authorization metrics.
- Global task-proxy timeout settings:
   - `timeouts.connectTimeoutSeconds`
   - `timeouts.routeTimeoutSeconds`
   - `timeouts.streamIdleTimeoutSeconds`
- Per-operation `task_proxy` annotation overrides:
   - `route_timeout_seconds`
   - `stream_idle_timeout_seconds`
- Documentation for the `task_proxy` annotation format and timeout overrides.

#### Changed

- Improved logging and metrics for authorization and discovery infrastructure errors.
- Added HTTP retries for YTsaurus requests.
- Helm now supports an explicit `ytProxy` value; when omitted, it uses the HTTP proxy service in the release namespace.
- Image tags are now optional in the Helm chart configuration.

#### Migration notes

- For standalone binary deployments, `--namespace` has been replaced with the required `--yt-proxy` flag.
- Helm deployments remain compatible: leave `ytProxy` empty to retain the automatically generated proxy address.

{% endcut %}


{% cut "**0.3.0**" %}

**Release date:** 2026-03-23


**Release page:** [0.3.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.3.0)


**Helm chart:** [0.3.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/752333866?tag=0.3.0)


Added routing based on `operationID/alias, taskName, service` triple as alternative to hash (8-character hex string, i.e. `645236d8`).

If operation has alias, it could be used in domain: `<operationAlias>-<taskName>-<service>.<baseDomain>`, which is suitable for UIs to open in browser. All you need is to specify operation alias, i.e. for SPYT standalone cluster or direct submit.

It's also supported for headers, you can use old option `x-yt-taskproxy-id: 645236d8` or new one, specifying values from triple with headers `x-yt-taskproxy-operation-id: <operationID>`, `x-yt-taskproxy-task-name: <taskName>`, `x-yt-taskproxy-service: <service>`. If operation has alias, you can use `x-yt-taskproxy-operation-alias: <operationAlias>` instead of operation ID header.

Please note that operation aliases, task names and services should match `[a-z0-9_]{1,30}$` regexp to avoid problems with using triple in domain.

{% endcut %}


{% cut "**0.2.3**" %}

**Release date:** 2026-02-16


**Release page:** [0.2.3](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.3)


**Helm chart:** [0.2.3](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/688915103?tag=0.2.3)


change spyt master rest api service name (just `rest` to avoid dashes usage for better static FQDNs)

{% endcut %}


{% cut "**0.2.2**" %}

**Release date:** 2026-02-16


**Release page:** [0.2.2](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.2)


**Helm chart:** [0.2.2](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/688652887?tag=0.2.2)


auto-discovery of SPYT standalone cluster's master restAPI service

{% endcut %}


{% cut "**0.2.1**" %}

**Release date:** 2026-02-04


**Release page:** [0.2.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.1)


**Helm chart:** [0.2.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/670837677?tag=0.2.1)


Support header `x-yt-taskproxy-id` as alternative for domain routing

{% endcut %}


{% cut "**0.2.0**" %}

**Release date:** 2026-01-29


**Release page:** [0.2.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.0)


**Helm chart:** [0.2.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/662319261?tag=0.2.0)


Initial version of Ytsaurus task proxy

{% endcut %}

