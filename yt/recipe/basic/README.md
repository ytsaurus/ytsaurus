Recipe to deploy several YT connected replicas for tests.

## ya.make file options

### `YT_CLUSTER_NAMES` (default: `primary`)

Comma separated list of cluster names (e.g. `first,second`). Recipe starts specified clusters. Their http proxies are available in `YT_PROXY_<cluster-name-upper-case>` environment variables (for default configuration it's `YT_PROXY_PRIMARY`)

### `YT_CONFIG_PATCH` (default `{}`)

Yson-map specifying additional options for `yt.local.start`, check [documentation](https://yt.yandex-team.ru/docs/other/local-mode#publichnyj-interfejs)

The recipe starts `group_components` on the first cluster in `YT_CLUSTER_NAMES` after linking all clusters.

### `YT_WITH_PANDO` (default `no`)

Start one shared Pando deployment for the recipe clusters, with one master and one worker by
default. Pando stores its metadata on the first cluster in `YT_CLUSTER_NAMES`. The recipe
exports `PANDO_MASTER_GRPC_INSECURE_ADDR`. To override the counts, set
`group_components=[{name=pando;config={count=1;worker_count=0;};}]` in `YT_CONFIG_PATCH`.

### `YT_CLUSTER_CONFIG_PATCHES` (default: `{}`)
Yson-map where key is cluster name and value is additional yson config for this cluster.

### `YT_RECIPE_BUILD_FROM_SOURCE` (default: `no`)

If set to `no` then recipe uses precompiled binaries from `yt/packages/latest`.
If set to `yes` then recipe uses binaries compiled from arcadia.

### `YT_BUILD_WITH_QUERY_TRACKER` (default `no`)
If set to `yes` then recipe builds YT with Query Tracker and YQL Agent components. It is important to note that you should also specify query_tracker, yql_agent components in `YT_CONFIG_PATCH` or `YT_CLUSTER_CONFIG_PATCHES`

### `YT_WITH_JOB_LOG_VIEWER` (default `no`)
If set to `yes` then recipe starts an RPC proxy and job-log-viewer for every cluster. The job-log-viewer URL is available in `YT_JOB_LOG_VIEWER_URL_<cluster-name-upper-case>` environment variables and, for the first cluster, in `YT_JOB_LOG_VIEWER_URL`. Each job-log-viewer serves only its own cluster, and requests name it by the address from `YT_PROXY_<cluster-name-upper-case>`.

### `YT_DB_MODE` (default: `<empty>`)

If set to `chaos` then basic chaos configuration is performed. In this case separate tablet_cell_bundle must be used instead of `default`, because it has special clock configuration which is necessary for chaos. This is set by non-empty `YT_TABLET_CELL_BUNDLE_NAME` variable. For non-chaos scenarios `default` bundle may be used as well.
