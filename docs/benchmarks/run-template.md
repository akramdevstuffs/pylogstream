# Benchmark or profiling run

## Question and outcome

- Run ID, UTC date, and author
- Hypothesis, benchmark or profiler type, and final status
- Short result and follow-up decision

## Reproduction

- Commit SHA and working tree state
- Azure region, VM image and SKU, disk tier and cache, and network settings
- Topology and software versions
- Exact commands and sanitized application configuration
- Workload, payload size, concurrency, acknowledgement mode, warm-up, sample window, repetitions, and fault timing

## Correctness

- Sent, acknowledged, and consumed counts
- Missing acknowledged IDs, duplicate IDs, ordering errors, and timeouts
- Any smoke test or integration test results for the tested revision

## Results and evidence

| Metric | Baseline | This run | Units or notes |
| --- | --- | --- | --- |
| Throughput | | | messages/s and MiB/s |
| Publish latency | | | p50/p95/p99 ms |
| End-to-end latency | | | p50/p95/p99 ms |
| Replica lag and recovery time | | | bytes and seconds |
| CPU, memory, disk, and network | | | per process or VM |

- Links to raw samples, logs, and profiles
- Profiling hot spots with sample size and instrumented workload
- Confounding factors, variation across repetitions, and unmeasured cases
- Resource cleanup status and any retained artifacts or resources
