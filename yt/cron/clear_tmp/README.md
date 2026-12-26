This script is designed to accurately cleanup temporary objects on cluster.

Usage example:

```
./clear_tmp --account "tmp" --max-age-days 5
```

Options:
- ...
- `--account-node-usage-ratio-save-total 0.8` - with `--account`, set the total node threshold to 80% of the account node limit. Defaults to `--account-usage-ratio-save-total` (0.5). An explicit `--max-node-count` takes precedence.
- `--dont-prune-white-list alice` - list of owners which can use `dont_prune` settings (by default - all owners)
- `--solomon-service SERVICE` - publish end-of-run cleanup counters to Solomon (disabled by default)
- `--solomon-cluster CLUSTER` - override the Solomon cluster label (defaults to the YT proxy)
