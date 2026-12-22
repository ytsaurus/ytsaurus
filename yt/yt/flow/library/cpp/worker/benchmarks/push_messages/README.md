# PushMessages benchmark

Build and run from this directory. The positional arguments are the number of input streams per job, the maximum number of concurrent requests and the random seed.

```sh
ya make -r
./push-messages-bench 101 3 341
./push-messages-bench 101 1 341
./push-messages-bench 1 3 341
```

For a before/after comparison, use a driver matching the response protocol at each revision. For revisions predating the benchmark, copy the driver from a revision using the same protocol. Build both programs with the same toolchain and flags. Run them on the same CPUs, alternating execution order across paired seeds. Compare the mean process CPU time per RPC across the five measured rounds for each seed. The two warmup rounds are omitted from the output.

Each round sends one request from each of 515 connections. A request sends 32 messages to 18 of 58 jobs, with three service threads. Stream sampling weights are proportional to `exp(-0.18 * index)`, starting at zero. Initial offer-only requests register up to ten distinct streams per connection and job. The seed fixes the synthetic input and routing. Concurrent scheduling can affect the grants.

Credit values are synthetic. Buffer occupancy includes 128 bytes of overhead per message. The sender offers 512 bytes per message, while admission debits the actual message size plus 600 bytes. The driver sends the same workload regardless of the returned grants, so grant counts describe response size and do not predict production backpressure.

The measured interval includes local RPC invocation, LZ4 request compression, service processing, status checks and decoding the grant attachment into a reusable table per connection. It excludes generation, extraction, persistence and acknowledgment probes. Each probe checks the previous batch's IDs and jobs without advancing the committed offset past the batch. The next timed response therefore still carries its acknowledgments. A separate untimed request checks repeated, unknown and offer-only jobs.

The benchmark uses a local channel, synthetic schemas, generous buffer limits and no YT cluster. It does not measure TCP, storage or contention with production jobs.
