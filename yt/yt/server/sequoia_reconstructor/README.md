# Reconstruct Sequoia tables from master snapshots

Copy [reconstruction.example.yson](reconstruction.example.yson) to
`reconstruction.yson` and replace `//tmp/sequoia-reconstruction/RUN` with a
fresh Cypress path. The example requests twelve sorted tables under
`RUN/reconstructed` and runs in the `flask` pool on `kolmogorov`.

Add one `cells` entry per `(cell_id, snapshot_id)` from the same read-only
`build_master_snapshots` run. Put both input files on the operation cluster.

- `cell_tag` is `int(cell_id.split("-")[2], 16) >> 16`.
- `snapshot_ypath` points to the uploaded file, including its checksum suffix.
  For tag 10 and snapshot 42, look for
  `//sys/admin/snapshots/10/snapshots/000000042.snapshot_<checksum-prefix>`.
- `config_ypath` points to a copy of that cell's peer config from
  `//sys/primary_masters/<host:port>/orchid/config` or
  `//sys/secondary_masters/<tag>/<host:port>/orchid/config`. Use the config from
  capture time. Keep the peer's `rpc_port` and set `expected_localhost_name` to
  its hostname. An explicit `address_resolver.localhost_name_override` takes
  precedence. The reconstructor disables TVM and file logging locally. Remove
  any secrets before staging the config.

Each mapper job loads a full cell snapshot. The example uses one job per cell
with 6 CPUs and the small profile below. Both `mapper.memory_limit` and
`mapper.disk_request.disk_space` are in bytes. For local scratch on `freud`,
omit `pool`, `medium_name` and `account`.

| Source installation | Memory (GiB) | Time limit | SSD request |
| --- | ---: | ---: | ---: |
| `freud` (small) | 100 | `150m` | 100 GiB (`107374182400` bytes) |
| `kolmogorov` (large) | 200 | `5h` | 300 GiB (`322122547200` bytes) |

Save the snapshot-producing binary as `ytserver-sequoia-reconstructor` and run
it with your operation-cluster credentials. If the same binary is already in
Cypress, set `job_binary_ypath` to its immutable path. Both map and reduce jobs
will use it directly. Otherwise the launcher uploads itself.

```bash
./ytserver-sequoia-reconstructor --map-reduce "$(cat reconstruction.yson)"
```

For comparison with a Ground backup, make all twelve reconstructed tables
available on the main cluster. [Run sequoia-tool compare-ground][compare].

To export pending Ground updates, add all three entries to `table_paths`.

```yson
acls_delta = "//tmp/sequoia-reconstruction/RUN/reconstructed/acls_delta";
node_id_to_path_delta = "//tmp/sequoia-reconstruction/RUN/reconstructed/node_id_to_path_delta";
path_to_node_id_delta = "//tmp/sequoia-reconstruction/RUN/reconstructed/path_to_node_id_delta";
```

Each cell emits the last pending command per key. A `write` carries the
full row and a `delete` carries only the key. The reconstructor publishes
the deltas and reconstructed tables together. With export enabled, an
ongoing Sequoia flush in any snapshot fails the run before publication.

[compare]: ../../scripts/master/sequoia_tool/README.md#compare-ground
