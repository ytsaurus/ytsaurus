# ProcessBatch benchmark

Measures the companion RPC with one client per benchmark thread and a server in the same process. The cases are:

- An empty batch.
- 100 messages with 128-byte payloads, without state.
- 128 messages, 16 states of each request kind, and 16-, 64-, 512- or 4096-byte string fields. Internal and external states are modified; joined states are read. This exercises all five profiled request/response state sections.
- 110 messages with 1 MiB payloads, without state.

One server is reused across repetitions. Job setup, creating messages, encoding external state values and warm-up requests are outside the timed loop. Each iteration builds a new request, serializes messages and state holders, and waits for the response. This includes packing on both sides. The worker-side conversion of the response to Flow objects is outside the measurement. The fixture checks successful replies and the expected internal/external response-state counts before measuring.

## Run

From this directory:

```bash
ya make --build=relwithdebinfo -j16
taskset -c 0,1,2,3 ./benchmarks \
    --benchmark_min_time=3s \
    --benchmark_repetitions=5 \
    --benchmark_display_aggregates_only=true \
    --benchmark_out=result.json \
    --benchmark_out_format=json
```

Choose CPUs allowed by the host's affinity mask. The default transport is a Unix domain socket. Set `YT_FLOW_BENCHMARK_TCP=1` for loopback TCP with in-process bypass disabled. Run the same workload on both revisions in alternating order, with identical flags, distinct output files and no concurrent builds. Use the same request preparation on both sides of the comparison: older versions of the fixture copied a pre-built request in the timed loop.

`MeasureProcessCPUTime` accounts for all client, server and collector threads; `UseRealTime` controls the measurement duration. See the [Google Benchmark CPU timer documentation](https://google.github.io/benchmark/user_guide.html#cpu-timers).

Report median batches/s as the reciprocal of median wall time and median process CPU time per batch. The JSON counters also report request/response bytes (excluding Bus headers), attachment counts (`request_parts` and `response_parts`) and message throughput.

## Scope

Both revisions use companion monitoring with default collection settings and zero HTTP scrapes. The results include local transport, protobuf serialization, user-state processing and monitoring overhead. They describe this RPC workload.

`relwithdebinfo` is optimized with assertions enabled. Google Benchmark consequently reports its library as a debug build. Use the same build mode for both revisions, retain this warning, and report sample variability rather than interpreting small differences as a proven speedup or zero overhead.
