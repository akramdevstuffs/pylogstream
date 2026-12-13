# Azure ten-broker saturation and fault test

## Combined throughput

Ten independent broker processes shared one private Azure Container Instances container in Korea Central with **2 requested vCPUs and 4 GiB RAM**. The in-memory controller and async load generator shared the container. Traffic used loopback TCP. There were **20 topics**, two leaders per broker, replication factor 3, and a minimum ISR of 2. Publishers used 1 KiB numbered UTF-8 records, `acks=-1`, checksums, default storage sync, and a 50 ms follower polling interval.

| Concurrent publishers | Acknowledged records | Acknowledgements/s | Publish p99 | Failed or timed-out attempts |
| ---: | ---: | ---: | ---: | ---: |
| 20 | 1,739 | 214.8 | 205.23 ms | 0 |
| 80 | 5,650 | 698.2 | 303.83 ms | 0 |
| 240 | 11,772 | 1,422.4 | 373.75 ms | 0 |
| 480 | 16,120 | 1,942.7 | 864.57 ms | 0 |

**Peak observed — 1,942.7 acknowledgements/s at 480 publishers and 864.57 ms publish p99.** The initial points are single eight-second load windows plus drain. The timer starts after clients connect. The rate uses elapsed time through drain, and p99 covers successful acknowledgements. The pre-fault readback observed 35,281 unique records, 0 missing acknowledged IDs, and 0 duplicates. There were 0 topic scan errors.

![Azure ten-broker aggregate throughput and publish p99](azure-cluster.png)

The extension used a fresh container with the same requested allocation, ten brokers, and 20 topics. It repeated 480 publishers, then attempted steps through 1,280, with ten-second windows plus drain.

| Concurrent publishers | Acknowledged records | Acknowledgements/s | Publish p99 | Failed or timed-out attempts |
| ---: | ---: | ---: | ---: | ---: |
| 480 | 13,431 | 1,305.4 | 706.90 ms | 0 |
| 720 | 16,963 | 1,647.9 | 648.09 ms | 0 |
| 960 | 20,763 | 1,786.9 | 724.80 ms | 0 |

The shared-bootstrap run timed out waiting for all 1,280 clients to connect. It exited before that load stage and its final readback. No throughput was recorded for that point.

A third container used the same allocation but connected clients through their topics’ known leaders, with at most 16 concurrent starts per broker. The steady pulse began after startup, as in the earlier sweeps.

| Concurrent publishers | Acknowledged records | Acknowledgements/s | Publish p99 | Failed or timed-out attempts |
| ---: | ---: | ---: | ---: | ---: |
| 960 | 16,428 | 1,598.1 | 1,339.53 ms | 0 |

The balanced-bootstrap run also hit the 60-second client startup deadline at 1,280 publishers. The 1,600-publisher step was never reached. It did not reach final readback. Compare levels within each run first. The same 480-publisher point differed across containers, so short-window peaks are not a capacity guarantee.

The hardware budget was shared across all brokers. These results describe this short single-allocation test. They cannot establish ten-host scaling or long-duration capacity.

## Broker kill and rejoin

With 20 publishers active, the harness selected a current leader using seed 42, killed its process, waited for replacement leaders, and restarted the same broker ID using its original data directory. It ran three cycles and checked ISR membership before selecting the next leader.

| Broker killed | Topics led | Controller election | Broker registered again | Prior ISR assignments restored | Three live ISR members on all topics |
| --- | ---: | ---: | ---: | ---: | --- |
| broker-1 | 2 | 0.027 s | 2.485 s | 0/6 | Yes |
| broker-0 | 2 | 0.034 s | 2.493 s | 0/6 | Yes |
| broker-6 | 3 | 0.041 s | 2.512 s | 0/5 | Yes |

The fault window recorded **6,051 acknowledgements** and **21 failed or timed-out attempts**.

- RuntimeError: Publish failed (503): Insufficient in-sync replicas — 7
- RuntimeError: Publish failed (503): Replication acknowledgement unavailable — 7
- TimeoutError — 7

The final audit found all **41,332 acknowledged IDs**, plus **3 duplicate records**. Across completed topic scans, the harness also found 0 per-producer order violations, 0 malformed records, and 0 log-start jumps. There were 0 topic scan errors. The returning brokers recovered 0 of their prior ISR assignments during the observed wait. A successful process restart and controller registration are separate from restoring previous replica placement.

The audit checks the final topic stream by message ID. This run covers one broker down at a time, with surviving replicas, and does not test loss of every in-sync replica or loss of the Azure host.

## Reproduce

The application revision was `01725077865f526a645657e357ee751e560ecad0` with the cluster harness in the working tree. Generate the private one-shot manifest and deploy it into a dedicated benchmark group.

```sh
python benchmarks/azure_cluster_container.py --cpu 2 --region koreacentral --shared-bootstrap \
  --source-url https://codeload.github.com/akramdevstuffs/pylogstream/tar.gz/01725077865f526a645657e357ee751e560ecad0 \
  --output /tmp/pylog-cluster.json
az container create --resource-group '<benchmark group>' --file /tmp/pylog-cluster.json
az container logs --resource-group '<benchmark group>' --name pylogstream-cluster --container-name bench
```

For the shared-bootstrap extension, add `--name pylogstream-cluster-ceiling --publishers 24 36 48 64 --seconds 10 --cycles 0`. For the balanced extension, use `--name pylogstream-cluster-balanced --publishers 48 64 80 --seconds 10 --cycles 0` and omit `--shared-bootstrap`. Use the chosen container name for log retrieval.

The harness is also runnable with the installed local project packages using `python benchmarks/cluster_load.py --output results.json`. See the [per-stage Azure results](azure-cluster-results.json).
