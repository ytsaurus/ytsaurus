# Flow pipeline testing framework

This page describes how to set up a workstation and configure low-level parameters for contributors who are improving Flow itself and running its integration test suite. If you're a pipeline author testing your code, see [Testing (C++)](../../../flow/cpp/testing.md), [Testing (Java)](../../../flow/java/testing.md), [Testing (Go)](../../../flow/go/testing.md), and [Testing (Python)](../../../flow/python/testing.md) — these pages include the launch parameters and techniques you need for pipeline tests.

## Environment setup {#setup}

The Flow test suite captures Flow process crashes and extracts backtraces from coredumps. For this to work, you must enable coredump collection on your machine:

```bash
# Temporary (it’s better to add this to ~/.bashrc).
ulimit -c unlimited
```

Also, add the process PID to the coredump filename:

```bash
# Temporary — valid until reboot:
sudo sysctl -w kernel.core_uses_pid=1

# Permanent:
echo "kernel.core_uses_pid=1" | sudo tee -a /etc/sysctl.conf
sudo sysctl -p
```

Without `core_uses_pid=1`, you might see odd behavior, such as extracting multiple backtraces from a single coredump.

{% if audience == "internal" %}If you need the UI of the local {{product-name}} for debugging, you’ll need network access — see the [relevant section](../../../flow/cpp/testing.md#debug-ui-yt) in the documentation for pipeline authors.{% endif %}

## Flow test parameters {#test-param}

In addition to the general parameters (see [Testing (C++)](../../../flow/cpp/testing.md#debug-test-framework)), these parameters are useful when you’re working on Flow itself — they affect the framework’s internal behavior:

#|
|| **Parameter** | **Default** | **Values** | **Action** ||
|| `DUMP_BACKTRACES_IF_HANGS` | `0` | `0`, `1` | Write backtraces of threads and fibers from running Flow processes to disk when an unhandled `WaitFailed` occurs during shutdown. ||
|| `FLOW_BINARY_PATH` | | Absolute path | Use a fixed pipeline binary — for example, one built with a thread sanitizer. ||
|| `ERROR_BACKTRACE_ENRICHER_LEVEL` | `enabled_for_not_native_errors` | [see enum]({{source-root}}/yt/yt/flow/cpp/misc/error_backtrace_enricher.h) | Controls whether backtraces are added to errors in the logs. ||
|| `YTFLOW_CPU_LIMIT`, `YTFLOW_CPU_TO_VCPU_FACTOR` | | | [CPU budget](../../../flow/concepts/spec.md#cpu-budget): automatic pool sizing and override precedence. ||
|#

Examples:

```bash
ya make -A --test-param ERROR_BACKTRACE_ENRICHER_LEVEL=enabled_for_all
ya make -A --test-param DUMP_BACKTRACES_IF_HANGS=1
```

## Local cluster settings

`FlowTestBase` reads clusters from `yt_cluster_info.json` in the test output directory, preserving their order: the first cluster is primary, and the rest are replicas. A recipe without this file can provide one primary cluster through `YT_PROXY` and `YT_PROXY_URL_ALIASING_CONFIG`. `YT_PROXY` may name an alias in this dictionary or contain an address matching exactly one alias. An unknown or ambiguous address requires an unambiguous alias or the standard metadata file. Alias entries do not add test replicas.

When the file is present, `YT_PROXY`, if supplied, must resolve to its primary cluster address. Addresses for names present in both the file and the alias dictionary must agree; extra aliases are allowed. For local tests, the framework sets `YT_USER=root` and a test `YT_TOKEN` before creating clients and passes the test token explicitly.

## Working directories on external clusters

Set a unique `path` for each run in `EXTERNAL_YT_CONFIG`. Each time `FlowTestBase` sets up a test class, it creates `<path>/<local-username>/<uuid>` on every configured cluster. Processes running tests from the same class in parallel use separate directories.

After the last test in the class, `teardown_class()` removes only the UUID directory created during setup on each cluster, even if a test failed. The parent directory and other processes' data stay intact. If the process stops before teardown or cleanup fails, verify which UUID directory belongs to that process before removing it manually.
