# Locust publish saturation

## Local results

The local sweep recorded **124,176 successful publish acknowledgements and zero Locust request failures**. Each setting ran three times. Rates and latencies are medians of those three runs. The graph shows throughput variation. The payload was 1 KiB, with one topic, checksums enabled, and `acks=1`. Locust used its standard closed-loop users, each with a persistent TCP connection and one outstanding request.

![Local Locust throughput and latency as publisher count increases](locust-local.png)

| Publishers | Acknowledgements/s | Min–max ack/s | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 265 | 245–268 | 3 ms | 5 ms | 7 ms |
| 8 | 1,360 | 1,344–1,500 | 5 ms | 9 ms | 13 ms |
| 32 | 1,265 | 1,020–1,819 | 18 ms | 51 ms | 73 ms |
| 128 | 1,581 | 1,250–1,655 | 70 ms | 140 ms | 180 ms |
| 256 | 1,356 | 1,159–1,419 | 170 ms | 260 ms | 280 ms |

Eight publishers gave the best measured latency-throughput trade-off. At 256 publishers, throughput fell around 14% from the 128-publisher median while p99 rose from 180 to 280 ms. The rate ranges overlap at higher concurrency, so the precise capacity knee needs longer and better-isolated trials.

Locust measured acknowledgement timing. It used a fixed payload and did not consume the stream. The earlier [integrity-checked end-to-end baseline](2026-12-13-local-baseline.md) used the async client, verified numbered payloads in order, and measured both ack and receive latency. At 1 KiB it recorded about 303 verified messages/s and a receive p95 of 52.15 ms. These are different workloads and do not establish a before/after speedup. The broker implementation was unchanged between them.

## Reproduce and inspect

The broker revision was `f9e0ba7f5d0bad15b72662b0b0853638378200e3`. The local runs used Python 3.12.3, Locust 2.44.4, an AMD Ryzen 3 3200U, four logical CPUs, and ext4. The broker and controller shared one process and Locust ran in a separate process on the same machine. Each run used a fresh topic and an eight-second Locust window, with statistics reset after Locust spawned its users. Keep disk and machine settings fixed for comparisons.

```sh
python -m pip install -e protocol -e broker -e controller -e client -r benchmarks/requirements.txt

python benchmarks/locust_sweep.py --users 1 8 32 128 256 \
  --seconds 8 --repetitions 3 --output /tmp/pylog-locust

python -m cProfile -o /tmp/pylog-locust.prof benchmarks/locust_sweep.py \
  --users 128 --seconds 15 --repetitions 1 --output /tmp/pylog-locust-profile
python -m pstats /tmp/pylog-locust.prof
```

Pass `--broker ID HOST PORT` to put the unprofiled load generator on another host. For a remote CPU profile, profile the broker process on its own host. Profiling the sweep against an external broker will not capture the broker. The [raw Locust CSVs](locust-local/) and [local CPU profile summary](locust-local-profile.txt) preserve the evidence.

The 128-user instrumented run showed broker request handling, async timeout machinery, socket I/O, and writer collection in the event-loop profile. It measured a much lower request rate than the uninstrumented run. Its timing is useful for finding code paths. It is excluded from throughput comparisons, and worker thread internals are outside the profile.

## Improvement experiments

1. Add per-stage timings for queue wait, batch flush, and acknowledgement. Collect CPU and disk counters on the broker and driver to identify which saturates first. Use at least three 120-second samples on separate broker and load-generator hosts.
2. Test ordered per-topic batched appends against the current individual-record append path. Validate exact offsets and record contents under concurrent writes and rollover. Compare the same workload and machine settings before and after the change.
3. Measure the delay between append and consumer visibility. Evaluate event-driven watermark notifications if the timing shows that the refresh loop dominates. Re-run the sustained replication and failover tests before publishing new performance numbers.
4. Add a controlled arrival-rate test so queue delay and rejected load remain visible when the service slows. Keep closed-loop Locust results as a separate series. Add numbered-payload verification to the high-load consumer run to detect missing and duplicate records.
5. Compare Kafka on identical machines and storage. Start with one topic and one partition, one broker, 1 KiB records, no compression, and equivalent acknowledgement settings. Publish the Kafka producer's batch, linger, and in-flight settings. Report producer-only throughput and numbered end-to-end delivery separately. Then run a three-broker comparison with replication settings and recovery criteria recorded. The numbers in this report do not constitute a Kafka comparison. [Apache Kafka benchmark test](https://github.com/apache/kafka/blob/trunk/tests/kafkatest/benchmarks/core/benchmark_test.py)

## Azure results

Azure Container Instances ran the workload in Korea Central with two requested vCPUs and 4 GiB of memory, using the `python:3.12-slim` image (Python 3.12.16). The broker, controller, and Locust load generator shared that container. The workload matched the local publish settings, with three ten-second windows per concurrency level. Azure resource policy rejected the first VM region, and the allowed region had zero Dsv5 quota. The benchmark used a one-shot container without public inbound access.

![Azure and local Locust throughput and p99 latency](locust-azure-local.png)

| Publishers | Azure acknowledgements/s | Min–max ack/s | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 362 | 359–362 | 3 ms | 3 ms | 4 ms |
| 8 | 2,092 | 2,079–2,103 | 4 ms | 4 ms | 5 ms |
| 32 | 3,907 | 2,309–4,815 | 6 ms | 16 ms | 21 ms |
| 128 | 2,776 | 2,658–3,002 | 42 ms | 69 ms | 80 ms |
| 256 | 2,819 | 2,733–2,920 | 82 ms | 130 ms | 160 ms |

The recorded Azure Locust windows completed **317,739 acknowledgements with zero request failures**. The best median occurred at 32 publishers. At 256 publishers, the median fell about 28% and p99 rose to 160 ms. The 32-publisher rates varied widely. Treat the peak as an empirical result from short, shared-container trials.

A separate Azure async-client check verified **3,000 measured 1 KiB messages and 300 warm-up messages** in exact order. The three measurement runs verified 367.9–375.8 messages/s, with producer-to-consumer p95 of 50.64–51.01 ms. This provides a closer comparison with the earlier local 1 KiB end-to-end baseline. The machines and Python patch versions differ, so the delta does not isolate a software change.

The separate 128-publisher Azure profile captured 12.08 million calls in 15.31 seconds. The highest reported self-times included event-loop polling (1.615 s, including wait), socket send (1.109 s), and event-loop dispatch (0.725 s). The broker's frame handling and writer collection were also visible. Profiled numbers are excluded from the throughput table. See the [per-run Azure output and profile](locust-azure-results.txt).

### Reproduce the Azure run

Use a dedicated Azure resource group in a region your subscription permits. The manifest generator packages the current benchmark drivers and pins the application source via the GitHub tarball URL. It runs the integrity check, then Locust, then a separate broker profile, and prints per-run metrics. The base image tag is mutable. Record the resolved image digest for future run-to-run comparisons.

```sh
python benchmarks/azure_container.py --region koreacentral \
  --source-url https://codeload.github.com/akramdevstuffs/pylogstream/tar.gz/f9e0ba7f5d0bad15b72662b0b0853638378200e3 \
  --output /tmp/pylogstream-aci.json

az container create --resource-group '<benchmark resource group>' \
  --file /tmp/pylogstream-aci.json

az container logs --resource-group '<benchmark resource group>' \
  --name pylogstream-benchmark --container-name bench > azure-results.txt

az container show --resource-group '<benchmark resource group>' \
  --name pylogstream-benchmark \
  --query 'containers[0].instanceView.currentState.{state:state,exit:exitCode}'
```

Capture the log after the container terminates so it includes all 15 Locust rows and the profiling output. Remove the temporary container once its output is saved. Long-duration, separate-host broker and load-generator trials are still needed before publishing a Kafka comparison.
