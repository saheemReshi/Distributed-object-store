# Measured TCP performance and failover

Measurements were taken on 14 December 2026 on a single x86-64 Linux host
with an Intel Core i5-1240P, 16 logical CPUs, 15 GiB RAM, Docker Engine 29.10.1
and Compose 5.8.1. SQLite used one controller and Raft used three. Both used the
same four-worker design and two-copy placement. Every tested configuration had
five repetitions. [Experimental method](../README.md)

## Main findings

| Question | SQLite | Raft |
| --- | --- | --- |
| Median 10 MB upload at 0 ms → 50 ms added worker-link delay | 362 → 3,566 ms | 214 → 1,771 ms |
| Median 10 MB upload goodput at 0% → 3% worker-link packet loss | 250.9 → 102.8 Mbit/s | 193.2 → 145.4 Mbit/s |
| Median 2 MB upload goodput at a 10 Mbit/s shaped egress rate | 4.6 Mbit/s | 4.7 Mbit/s |
| Median empty-object metadata patch at 0 ms added Raft-link delay | 5.3 ms | 12.9 ms |
| Median time to a successful metadata request after controller kill, without added delay | 0.98 s after explicit restart | 1.92 s after automatic election |

Worker-link delay increased the time spent waiting for each chunk's two write
acknowledgments. The measured replica payload factor was **2.0×** for acknowledged
nonempty uploads. A 10 Mbit/s shared controller egress queue therefore yielded
roughly 5 Mbit/s of application upload goodput before protocol overhead.

Both deployments recorded zero upload retransmitted segments in the zero-loss
case and more than 2,000 across the five upload trials at 3% loss. Measured
goodput fluctuated at intermediate loss levels. The interface and TCP counters
include background work such as repair as well as client traffic.

Increasing the one-way **Raft-only** link delay from 0 ms to 25 ms to 50 ms raised
the median metadata patch time from **12.9 ms to 87.1 ms to 154.0 ms**.
Median Raft service recovery rose from **1.92 s to 3.04 s to 3.29 s** across the
same three conditions. All **20** recovery trials verified their previously
acknowledged object after the controller recovered. The SQLite recovery point
includes an explicit restart command and is a separate operational reference.

## Large-file baseline

The unmodified-network matrix covered 1, 10, and 100 MB at 1, 4, and 8
simultaneous clients. All **780** upload and download requests passed verification.
At the largest tested workload, each of eight clients transferred a 100 MB
file. These are aggregate medians across five trials.

| Operation | SQLite | Raft |
| --- | --- | --- |
| Upload goodput | 849 Mbit/s | 875 Mbit/s |
| Download goodput | 2,431 Mbit/s | 2,788 Mbit/s |

These results reflect one host, its filesystem, and the sampled workloads.
The metadata-delay experiment directly measures
the cost of adding network latency to consensus acknowledgments.

## Data and figures

- **Impairment and failover run.** 420 successful HTTP operations across both
  deployments. The quick profile used 0/25/50 ms delay, 0/1/3% loss, and
  10/50/100 Mbit/s limits. The bandwidth trials used 2 MB files.
  [Request samples](quick/requests.csv) · [Batch counters](quick/batches.csv) ·
  [Aggregated summary](quick/summary.csv)
- **Large-file baseline.** [Request samples](full-baseline/requests.csv) ·
  [Batch counters](full-baseline/batches.csv) · [Summary](full-baseline/summary.csv)
- **Recovery measurements.** [Trial timings](quick/failover.csv) ·
  [Individual probes](quick/failover-probes.csv)
- **Packet capture.** [Controller-worker TCP capture](quick/worker-tcp.pcap)
  can be opened in Wireshark. It was collected in a separate run of the same
  Raft deployment.
- **Charts.** [Upload by file size](full-baseline/charts/upload-by-file-size.png) ·
  [Download by file size](full-baseline/charts/download-by-file-size.png) ·
  [Upload latency by worker delay](quick/charts/upload-latency-by-delay.png) ·
  [Goodput by packet loss](quick/charts/goodput-by-loss.png) ·
  [Goodput by bandwidth](quick/charts/goodput-by-bandwidth.png) ·
  [Goodput by concurrent clients](full-baseline/charts/goodput-by-clients.png) ·
  [Metadata latency by Raft delay](quick/charts/metadata-by-raft-delay.png) ·
  [Recovery by Raft delay](quick/charts/recovery-by-raft-delay.png)

These are controlled single-host measurements. The charts show sample
variation and the request summaries include empirical p95. With five
repetitions at single-client settings, p95 often equals the highest observation.
The runner's full impairment profile includes the additional published conditions,
including 100 MB bandwidth tests.

## Correctness verification

Go unit tests, the Go race detector, `go vet`, and Python benchmark tests passed.
The original multi-process and SQLite Compose recovery suites passed. The
three-controller Compose suite verified election, follower responses, worker
re-registration, quorum loss, network partition, an interrupted upload, full
container recreation, controller-volume loss, and checksum-verified replica
repair. The TCP capture was decoded to verify the handshake and traffic on the
worker's HTTP port.
