# Clique settings

This article describes clique [options](#options) and how to manage them: how to view and change the configuration via Cypress, CLI, or web interface. The article will be useful for anyone who wants to configure a clique or change its behavior.

## HTTP and native authentication

Each operation has one cryptographically random secret shared by all clique instances. Strawberry passes it through `secure_vault/CHYT_CLUSTER_SECRET`; CHYT reads `YT_SECURE_VAULT_CHYT_CLUSTER_SECRET` at startup and refuses to start without a valid value. Replacement jobs reuse the operation secret, and replacement operations receive a fresh secret.

The same secret authenticates native interserver queries and HTTP requests. After authenticating the end user and authorizing clique access, the HTTP proxy supplies the operation secret in `X-ClickHouse-Key` and the authenticated identity in `X-ClickHouse-User`. CHYT rejects HTTP SQL requests with a missing or incorrect key. Direct HTTP access also requires this service credential. Ordinary ClickHouse native TCP clients are rejected; use the supported HTTP proxy or YT RPC entry points.

Strawberry publishes secrets under `//sys/strawberry/chyt/<alias>/cluster_secrets/operations/<operation_id>`. The updated controller's `init-cluster` command creates the proxy service account. Strawberry creates a protected `cluster_secrets` subtree for each clique with ACL inheritance disabled; clique permissions do not grant access to this subtree. A custom Strawberry root must match the HTTP proxy's `chyt_strawberry_path` setting. The controller needs a separate service identity with write access, while the proxy account `chyt-http-proxy` needs only read access. Do not grant registry access to ordinary clique users. Pending launch credentials are stored in the protected `pending` directory to support retries and operation adoption after a controller crash. The operation registry entry is committed before the operation ID is published in Strawberry state; requests arriving before registration completes fail closed.

The controller binds each private subtree to its immutable Cypress node ID in the family root's `chyt_cluster_secret_roots` attribute. This metadata contains no secrets; only the controller and administrators may write the family root. An unregistered or replaced subtree is initialized afresh, discarding pre-existing values and ACLs. If a running protected operation loses its credentials, Strawberry replaces that operation with a fresh secret rather than changing the running processes' key. Obsolete operation records are cleaned in bounded background passes; pending launch records are retained for retries and removed when publication succeeds.

Custom launchers must provision the same secret in the secure vault and the protected operation registry through a trusted administrative identity. The Python spec builder generates the secure-vault secret, but does not publish the registry entry. Never put secrets in speclets, discovery, ordinary configuration, query logs, or diagnostics.

### Production upgrade order

1. Run `init-cluster` and deploy the updated Strawberry with existing clique images. It supports both old and new images and provisions registry entries for already-running legacy operations without changing their environment.
2. Wait until all active clique operations have registry entries, then update **all** HTTP proxy replicas. Missing registry entries or lookup failures cause requests to fail; there is no unauthenticated fallback.
3. Replace one canary clique with a protected image. Verify HTTP proxy and QT access, native distributed queries, rejected unauthenticated requests, and secret exclusion from logs.
4. Gradually replace the remaining legacy cliques. Generate a fresh secret for every replacement operation, including replacements under the same alias. Old images may log the unused HTTP key and remain vulnerable to direct access until replaced.

Keep the new Strawberry and proxy versions during clique rollbacks. Replacing a protected operation with an old image is compatible with the new infrastructure, but restores that clique's original vulnerability. Rolling proxies back while protected cliques remain active breaks HTTP access; rolling Strawberry back may prevent protected images from starting.

The shared secret provides authentication, not transport encryption. Its reuse across HTTP and native TCP means compromise of either credential compromises both protocols.

## Speclet { #speclet }

A clique’s configuration is described by a single [YSON document](../../../../../user-guide/storage/yson-docs.md), called a *speclet*.

The speclet is stored in Cypress at the path `//sys/strawberry/chyt/<alias>/speclet`. It is a set of [options](#options) that are interpreted by the [controller](../../../../../user-guide/data-processing/chyt/controller.md) when the clique starts. Based on these options, the controller generates the final configuration for CHYT instances.

Example of a speclet for the `ch_public` clique on the `ytdemo` cluster:

```yson
{
    "active": true,
    "enable_geodata": false,
    "family": "chyt",
    "instance_count": 1,
    "instance_cpu": 1,
    "instance_memory": {
        "chunk_meta_cache": 100000000,
        "clickhouse": 100000000,
        "clickhouse_watermark": 10,
        "compressed_cache": 100000000,
        "footprint": 500000000,
        "log_tailer": 100000000,
        "reader": 100000000,
        "watchdog_oom_watermark": 0,
        "watchdog_oom_window_watermark": 0
    },
    "pool": "chyt",
    "stage": "production"
}
```

### View clique options { #where }

You can view clique options via:

- Viewing the speclet in Cypress at the path `//sys/strawberry/chyt/<alias>/speclet`;
- Running the following CLI commands: `yt clickhouse ctl get-speclet` and `yt clickhouse ctl status`;
- Viewing the **Speclet** tab in the [web interface](../../../../../user-guide/data-processing/chyt/cliques/ui.md#ui) on the [Tabs panel](../../../../../user-guide/data-processing/chyt/cliques/ui.md#tabs).

### Change clique options { #how-to-change }

To change clique options, use:

- Editing the file in Cypress: open the `speclet` file at the path `//sys/strawberry/chyt/<alias>/speclet` and click **Edit**;
- The CLI utility: run the `yt clickhouse ctl set-option` command with the needed option from the list of [available options](#options);
- The web interface: click ![](../../../../../../_images/edit-btn.png){width=24 height=24} **Edit speclet** in the upper‑right corner, in the [Action buttons](../../../../../user-guide/data-processing/chyt/cliques/ui.md#ui) block, or the button **Edit Speclet** tab on the [Tabs panel](../../../../../user-guide/data-processing/chyt/cliques/ui.md#ui).

For step‑by‑step instructions and practical examples of setting options, see the [Adding compute resources](../../../../../user-guide/data-processing/chyt/how-to-guides/manage-resources.md) and [Configuring advanced settings](../../../../../user-guide/data-processing/chyt/how-to-guides/manage-advanced-settings.md) sections.

### Available options { #options }

Below are the clique options available for configuration via the [web interface](../../../../../user-guide/data-processing/chyt/cliques/ui.md) or via the CLI with `set-option` command (default values are shown in square brackets).

Options are roughly grouped into three sections corresponding to the tabs in the speclet settings dialog.

- **Basic options** — *General* tab

    #|
    || **Option** | **Description**||
    || `active` [`false`] | If enabled, the controller will try to run the Vanilla operation assigned to the clique. If set to `false`, the clique will be inactive — it won’t process requests or consume compute pool resources. This option can be useful for temporarily disabling a clique while preserving its configuration.

    In the web interface, use the [Action buttons](../../../../../user-guide/data-processing/chyt/cliques/ui.md#ui) to start and stop the clique ||

    || `pool` | The name of the compute pool where the clique operation should be run. To set this option, you must have the `Use` permission for the specified compute pool. Setting this option is required to run a clique operation under the controller ||

    || `preemption_mode` [`normal`] | The preemption mode in which the {{product-name}} clique operation will be started. This setting is intended for advanced users only. If you’re unsure whether you need it, we recommend keeping the default value.

    For more information about preemption, see the [Resources and preemption](../../../../../user-guide/data-processing/chyt/resources.md) section ||

    || `restart_on_controller_change` [`true`] | If enabled, the clique will automatically restart whenever the controller changes. Otherwise, you’ll need to manually restart the clique to apply its settings ||

    || `restart_on_speclet_change` [`true`] | If enabled, the clique will automatically restart whenever the speclet changes. Otherwise, you’ll need to manually restart the clique to apply its settings ||

    |#

- **Compute resources** — *Resources* tab

    #|
    || **Option** | **Description**||
    || `instance_count` [1] | The number of clique instances ||

    || `instance_cpu` | The amount of CPU allocated to each clique instance. This setting is intended for advanced users only. If you’re unsure whether you need it, we recommend keeping the default value ||

    || `instance_total_memory` | The amount of Random Access Memory (RAM, in bytes) allocated to each clique instance. This setting is intended for advanced users only. If you’re unsure whether you need it, we recommend keeping the default value ||

    |#

- **Advanced options** — *Advanced* tab


    {% note warning %}

    These settings are intended for advanced users only. If you’re unsure whether you need them, we recommend keeping the default values. For more information, see the [Configuring advanced settings](../../../../../user-guide/data-processing/chyt/how-to-guides/manage-advanced-settings.md) section.

    {% endnote %}

    #|
    || **Option** | **Description**||

    || `enable_geodata` [`true`] | Automatic configuration of system dictionaries required for [certain ClickHouse Geo functions](https://clickhouse.com/docs/en/sql-reference/functions/ym-dict-functions/) ||

    || `query_settings` | A dictionary with default settings applied for all queries executed within the clique ||

    || `clickhouse_config` | A dictionary with the {{clickhouse}}-part configuration of CHYT instances. These settings affect the logic of the ClickHouse compute engine and are identical to the original {{clickhouse}} engine settings ||

    || `yt_config` | A dictionary with the {{product-name}}-part configuration of CHYT instances ||

    || `enable_sticky_query_distribution` [`false`] | Distribute queries across instances based on the hashes of those queries. This increases the efficiency of cache use ||

    || `query_sticky_group_size` [2] | The size of the group of instances selected deterministically based on the query hash. A coordinator for executing the query will be selected uniformly from among these instances. This is only relevant when `enable_sticky_query_distribution=true` ||

    || `odbc_config` | A dictionary with ODBC settings: drivers, data sources, and extra files. Enables queries to external databases. For more information, see [Connecting external databases over ODBC](../../../../../user-guide/data-processing/chyt/reference/odbc.md) ||

    |#

## Useful links

[Adding compute resources](../../../../../user-guide/data-processing/chyt/how-to-guides/manage-resources.md)  
[Configuring advanced settings](../../../../../user-guide/data-processing/chyt/how-to-guides/manage-advanced-settings.md)
