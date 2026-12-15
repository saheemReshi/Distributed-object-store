# TCP performance evaluation

The harness starts isolated Compose projects, exercises the existing HTTP APIs,
verifies every successful upload manifest and download SHA-256, and collects
measurements. The baseline uses the original SQLite Compose deployment. The
Raft run uses the same file format, worker API, chunk size, and replication factor.

## Run the experiments

Use a Linux Docker host with Compose, kernel support for `tc netem`, Python 3.11
or newer, and enough temporary disk space for replicated data. The benchmark
image installs traffic-control and packet-capture tools. Docker access is needed
to run the helper in each benchmark container's network namespace. The Raft
Compose file uses named network interfaces and gateway priorities.

```bash
python3 benchmarks/benchmark.py --profile quick --repetitions 5 \
  --out benchmarks/results/my-run --capture

python3 -m venv tmp/benchmark-venv
tmp/benchmark-venv/bin/pip install matplotlib
tmp/benchmark-venv/bin/python benchmarks/plot_results.py benchmarks/results/my-run
```

Choose `--profile full` for the complete matrix below. The full bandwidth experiment
can take substantially longer because each 100 MB file is transferred at rates
as low as 10 Mbit/s. Use a fresh output directory on each run. To run only
controller failure measurements, use `bash benchmarks/failover.sh --out PATH`.
To exercise one deployment, select `--backend sqlite` or `--backend raft`.
To run selected performance experiments, pass `--phase performance` and repeat
`--experiment` with the experiments to include.

| Experiment | Full matrix | Quick matrix |
| --- | --- | --- |
| Baseline | 1, 10, 100 MB × 1, 4, 8 clients | 1, 10 MB × 1, 4 clients |
| Worker delay | 0, 10, 25, 50, 100 ms at 10 MB | 0, 25, 50 ms |
| Worker packet loss | 0%, 0.1%, 1%, 3%, 5% at 10 MB | 0%, 1%, 3% |
| Worker bandwidth | 10, 50, 100, 500 Mbit/s at 100 MB | 10, 50, 100 Mbit/s at 2 MB |
| Inter-controller delay | 0, 10, 25, 50, 100 ms for empty-object create and metadata patch | 0, 25, 50 ms |
| Controller failure | Same Raft delays, plus a SQLite crash/restart reference | Same delays as quick consensus experiment |

The harness creates unique project names and chooses available host ports. It
removes its containers, local project images, networks, and volumes on exit.
Each netem change is restricted to a container owned by that benchmark project.
The SQLite service and worker links share a bridge, with filters scoped to
worker TCP port 8081. The three Raft controllers have a separate network for
port 9000. That network is internal. The harness checks that the default
route goes through the data interface before starting measurements. The chosen delay is applied to egress in each direction, so the
configured delay contributes approximately twice that value to round-trip time.
Rate applies to the shaped egress queue on each interface. The controller
shares its queue across worker destinations.

## Interpret the results

- **Request latency.** Monotonic wall time from opening the HTTP connection to
  receiving the response. Downloads hash the bytes as they arrive. Median and
  empirical nearest-rank p95 use
  successful requests. Small samples can put p95 at the slowest observation.
- **Aggregate goodput.** Verified application bytes divided by the elapsed time of
  the complete concurrent batch. Failed requests contribute zero payload. Chart
  bands span observed minimum and maximum goodput. Latency chart bands span
  median to p95.
- **Replica payload factor.** Manifest chunk bytes multiplied by the number of
  replicas, divided by acknowledged upload bytes. It measures the application
  payload cost of replication. Interface counters include protocol traffic,
  background traffic, and TCP retransmissions.
- **TCP counters.** Transmit bytes across the data and Raft interfaces and
  `Tcp.RetransSegs` across the containers are measured around a batch. They
  include control traffic and are sampled just before and after the requests.
  Worker-link congestion can also delay the return ACKs on bulk transfers.
- **Failover.** Time starts when the client launches the Docker kill command.
  Election is the first observed quorum-backed leader indication or a successful
  API response from the new leader, whichever comes first. Service recovery
  tracks the first successful metadata request, while worker recovery tracks
  four healthy workers at the active controller. Each probe round tries the
  surviving controllers. A failed round means none returned 200.
- **Durability.** The failover tool downloads and verifies the acknowledged probe
  object after worker recovery. Tests separately exercise loss of quorum,
  partitions, interruption during upload, and whole-stack restart.
- **Limitations.** These are single-host Docker measurements. Host scheduling,
  filesystem cache, background repair, loss randomness, TCP offload, and probe
  intervals affect observed timings. The SQLite crash/restart point is an operator
  restart reference with no election. GET, PATCH and empty-object POST measure
  end-to-end acknowledgment, including HTTP admission and, for Raft, quorum
  checks and log application.

`requests.csv` contains individual HTTP timings, `batches.csv` contains throughput
and counters, `failover.csv` contains recovery milestones, and
`failover-probes.csv` contains individual recovery probes. `environment.json`
records the test host and source state. The plot command generates `summary.csv`
and eight charts from the raw measurements.

Use Wireshark to open `worker-tcp.pcap`, which captures TCP headers on the
controller-worker link. The display filter `tcp.port == 8081` selects the
internal HTTP connections. To inspect retransmissions in a capture containing
loss, use `tcp.analysis.retransmission`.

Traffic shaping follows the Linux [tc-netem manual](https://man7.org/linux/man-pages/man8/tc-netem.8.html).
