#!/usr/bin/env python3
"""Run reproducible, checksum-verified HTTP/TCP workloads on disposable Compose stacks."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
from dataclasses import asdict, dataclass
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import tempfile
import threading
import time
import uuid

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
NET_IMAGE = os.environ.get("OBJECTSTORE_NET_IMAGE", "objectstore-benchmark-net:local")
WORKERS = tuple(f"worker{i}" for i in range(1, 5))
OBJECTS = "/api/v1/objects"
BLOCK = 256 * 1024


def command(args, *, env=None, timeout=240, check=True):
    result = subprocess.run(args, cwd=ROOT, env=env, timeout=timeout, check=False,
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed:\n{result.stdout}")
    return result.stdout.strip()


def free_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def request(port, method, path, body=None, headers=None, *, stream=False, timeout=300):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(method, path, body, headers or {})
        with connection.getresponse() as response:
            if not stream or response.status != 200:
                return response.status, response.read(2**20)
            digest = hashlib.sha256()
            size = 0
            while data := response.read(BLOCK):
                digest.update(data)
                size += len(data)
            return response.status, (size, digest.hexdigest())
    finally:
        connection.close()


def file_blocks(path):
    with path.open("rb") as file:
        while data := file.read(BLOCK):
            yield data


def upload(port, path, name):
    boundary = uuid.uuid4().hex
    start = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{name}"\r\n'
             'Content-Type: application/octet-stream\r\n\r\n').encode()
    finish = f"\r\n--{boundary}--\r\n".encode()

    def body():
        yield start
        yield from file_blocks(path)
        yield finish

    headers = {"Content-Type": f"multipart/form-data; boundary={boundary}",
               "Content-Length": str(len(start) + path.stat().st_size + len(finish))}
    status, data = request(port, "POST", OBJECTS, body(), headers)
    return status, json.loads(data) if status == 201 else None


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def patch(port, oid, value):
    return request(port, "PATCH", f"{OBJECTS}/{oid}/metadata",
                   json.dumps({"custom_metadata": {"sample": value}}),
                   {"Content-Type": "application/json"})


class Stack:
    def __init__(self, backend):
        self.backend = backend
        self.project = f"mos-bench-{backend}-{time.time_ns()}"
        self.env = os.environ.copy()
        self.controllers = ("controller1", "controller2", "controller3") if backend == "raft" else ("controller",)
        self.ports = dict(zip(self.controllers, free_ports(len(self.controllers)), strict=True))
        config = "compose.raft.yaml" if backend == "raft" else "compose.yaml"
        self.prefix = ["docker", "compose", "-p", self.project, "-f", config]
        for index, port in enumerate(self.ports.values(), 1):
            name = f"RAFT_CONTROLLER{index}_PORT" if backend == "raft" else "CONTROLLER_PORT"
            self.env[name] = str(port)
        self.shaped = []

    def compose(self, *args, timeout=240, check=True):
        return command([*self.prefix, *args], env=self.env, timeout=timeout, check=check)

    def container(self, service):
        cid = self.compose("ps", "-q", service)
        if len(cid.splitlines()) != 1:
            raise RuntimeError(f"expected one running container for {service}")
        return cid

    def __enter__(self):
        try:
            self.compose("up", "--build", "--wait", "--wait-timeout", "90", "-d")
            self.wait_ready()
            for controller in self.controllers:
                route = self.compose("exec", "-T", controller, "cat", "/proc/net/route")
                defaults = [fields[0] for line in route.splitlines() if len(fields := line.split()) > 1
                            and fields[1] == "00000000"]
                if defaults != ["eth0"]:
                    raise RuntimeError(f"{controller} must route external traffic over eth0, got {defaults}")
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, kind, _value, _trace):
        try:
            if kind is not None:
                print(self.compose("logs", "--tail", "20", check=False), flush=True)
        finally:
            self.close()

    def close(self):
        self.compose("down", "-v", "--rmi", "all", "--remove-orphans")

    def leader(self, *, timeout=0.9, exclude=None):
        if self.backend == "sqlite":
            return self.controllers[0]
        leaders = []
        for name, port in self.ports.items():
            if name == exclude:
                continue
            try:
                status, data = request(port, "GET", "/internal/leader", timeout=timeout)
                if status == 200 and json.loads(data)["is_leader"]:
                    leaders.append(name)
            except (OSError, http.client.HTTPException):
                pass
        return leaders[0] if len(leaders) == 1 else None

    def healthy_workers(self, leader, timeout=0.9):
        if not leader:
            return 0
        try:
            status, data = request(self.ports[leader], "GET", "/internal/workers", timeout=timeout)
            if status == 200:
                return sum(w["status"] == "healthy" for w in json.loads(data)["workers"])
        except (OSError, http.client.HTTPException):
            pass
        return 0

    def wait_ready(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            leader = self.leader()
            if self.healthy_workers(leader) == 4:
                return leader
            time.sleep(0.15)
        raise RuntimeError(f"{self.backend} did not elect a leader and register four healthy workers")

    @contextmanager
    def impair(self, scope, delay=0, loss=0, rate=0):
        services = []
        if delay or loss or rate:
            if scope == "raft":
                services = [(name, "eth1", "raft") for name in self.controllers]
            else:
                services = [(name, "eth0", "controller-data") for name in self.controllers]
                services += [(name, "eth0", "worker-data") for name in WORKERS]
        try:
            for name, device, flow in services:
                cid = self.container(name)
                self.shaped.append((cid, device, flow))
                self.netem(cid, device, flow, "apply", delay, loss, rate)
            yield
        finally:
            shaped, self.shaped = self.shaped, []
            # Stopped nodes have no running network namespace to reset.
            for cid, device, flow in reversed(shaped):
                running = command(["docker", "inspect", "--format", "{{.State.Running}}", cid])
                if running == "true":
                    self.netem(cid, device, flow, "clear", 0, 0, 0)

    def netem(self, container, device, flow, action, delay, loss, rate):
        return command(["bash", str(HERE / "netem.sh"), self.project, container, device, flow,
                        action, str(delay), str(loss), str(rate)], timeout=30)

    def counters(self):
        def sample(name):
            raft = name in self.controllers and self.backend == "raft"
            paths = ["/sys/class/net/eth0/statistics/tx_bytes", "/proc/net/snmp"]
            if raft:
                paths.insert(1, "/sys/class/net/eth1/statistics/tx_bytes")
            lines = self.compose("exec", "-T", name, "cat", *paths, timeout=20).splitlines()
            tcp = [line.split()[1:] for line in lines if line.startswith("Tcp:")]
            retrans = int(dict(zip(*tcp, strict=True))["RetransSegs"])
            return int(lines[0]), int(lines[1]) if raft else 0, retrans

        with ThreadPoolExecutor() as pool:
            totals = tuple(sum(values) for values in zip(*pool.map(sample, (*self.controllers, *WORKERS))))
        return dict(zip(("data_tx_bytes", "raft_tx_bytes", "tcp_retrans_segments"), totals, strict=True))

    def delete(self, ids):
        if not ids:
            return
        port = self.ports[self.wait_ready()]
        for oid in ids:
            status, data = request(port, "DELETE", f"{OBJECTS}/{oid}")
            if status != 204:
                raise RuntimeError(f"DELETE {oid}: {status} {data!r}")


@dataclass(frozen=True)
class Case:
    experiment: str
    size_mb: int
    clients: int = 1
    delay_ms: int = 0
    loss_pct: float = 0
    rate_mbit: int = 0


def matrix(profile):
    quick = profile == "quick"
    yield from (Case("baseline", size, n) for size in ((1, 10) if quick else (1, 10, 100))
                for n in ((1, 4) if quick else (1, 4, 8)))
    yield from (Case("latency", 10, delay_ms=delay) for delay in ((0, 25, 50) if quick else (0, 10, 25, 50, 100)))
    yield from (Case("loss", 10, loss_pct=loss) for loss in ((0, 1, 3) if quick else (0, 0.1, 1, 3, 5)))
    yield from (Case("bandwidth", 2 if quick else 100, rate_mbit=rate)
                for rate in ((10, 50, 100) if quick else (10, 50, 100, 500)))
    yield from (Case("consensus", 0, delay_ms=delay) for delay in ((0, 25, 50) if quick else (0, 10, 25, 50, 100)))


def result(operation, attempt):
    started = time.perf_counter()
    status, value, error = 0, None, ""
    try:
        status, value = operation()
    except (OSError, http.client.HTTPException, ValueError) as exc:
        error = str(exc)
    if status != attempt and not error:
        error = f"HTTP {status}"
    return status, value, (time.perf_counter() - started) * 1000, error


def measure(stack, label, phase, calls, expected, verify, requests, batches):
    before = stack.counters()
    barrier = threading.Barrier(len(calls) + 1)

    def execute(call):
        barrier.wait()
        return result(call, expected)

    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        futures = [pool.submit(execute, call) for call in calls]
        started = time.perf_counter()
        barrier.wait()
        outcomes = [future.result() for future in futures]
        seconds = time.perf_counter() - started
    after = stack.counters()
    good_bytes = replica_bytes = successes = 0
    values = []
    for ordinal, (status, value, elapsed, error) in enumerate(outcomes, 1):
        size, replica, valid = verify(status, value)
        if valid:
            good_bytes += size
            replica_bytes += replica
            successes += 1
        values.append(value if valid else None)
        requests.append({**label, "phase": phase, "client": ordinal, "status": status,
                         "latency_ms": round(elapsed, 3), "success": int(valid),
                         "bytes": size if valid else 0, "error": error or ("" if valid else "verification failed")})
    batches.append({**label, "phase": phase, "requests": len(calls), "successful": successes,
                    "elapsed_s": round(seconds, 6), "payload_bytes": good_bytes,
                    "replica_payload_bytes": replica_bytes,
                    "goodput_mbps": round(good_bytes * 8 / seconds / 1e6, 4),
                    **{key: after[key] - before[key] for key in before}})
    return values


def verify_upload(size, digest, status, value):
    if status != 201 or not isinstance(value, dict):
        return 0, 0, False
    chunks = value.get("chunks", [])
    expected_sizes = [min(1_000_000, size - i) for i in range(0, size, 1_000_000)]
    valid = (bool(value.get("object_id")) and value.get("size") == size and value.get("checksum") == digest
             and value.get("chunk_count") == len(expected_sizes)
             and [ch["size"] for ch in chunks] == expected_sizes
             and all(ch["index"] == i and len(ch["replicas"]) == len(set(ch["replicas"])) == 2
                     for i, ch in enumerate(chunks)))
    replica = sum(ch["size"] * len(ch["replicas"]) for ch in chunks)
    return size, replica, valid


def run_case(stack, case, repetitions, payload, requests, batches):
    size = case.size_mb * 1_000_000
    digest = sha256(payload)
    created = []
    control = case.experiment == "consensus"
    try:
        with stack.impair("raft" if control else "data", case.delay_ms, case.loss_pct, case.rate_mbit):
            leader = stack.wait_ready()
            port = stack.ports[leader]
            for rep in range(1, repetitions + 1):
                label = {"backend": stack.backend, **asdict(case), "repetition": rep}
                calls = [lambda i=i: upload(port, payload, f"bench-{rep}-{i}.bin") for i in range(case.clients)]
                objects = measure(stack, label, "create" if control else "upload", calls, 201,
                                  lambda status, value: verify_upload(size, digest, status, value),
                                  requests, batches)
                ids = [obj["object_id"] for obj in objects if obj]
                created.extend(ids)
                if not ids:
                    continue
                if control:
                    calls = [lambda oid=oid: patch(port, oid, f"rep-{rep}") for oid in ids]
                    measure(stack, label, "patch", calls, 200,
                            lambda status, data: (0, 0, status == 200 and json.loads(data)["custom_metadata"]["sample"] == f"rep-{rep}"),
                            requests, batches)
                else:
                    calls = [lambda oid=oid: request(port, "GET", f"{OBJECTS}/{oid}", stream=True) for oid in ids]
                    measure(stack, label, "download", calls, 200,
                            lambda status, value: (size, 0, status == 200 and value == (size, digest)),
                            requests, batches)
    finally:
        stack.delete(created)
    print(f"{stack.backend} {case} completed", flush=True)


def run_failover(stack, payload, repetitions, delays):
    rows, samples = [], []
    leader = stack.wait_ready()
    status, obj = upload(stack.ports[leader], payload, "failover-probe.bin")
    if not verify_upload(payload.stat().st_size, sha256(payload), status, obj)[2]:
        raise RuntimeError("could not seed failover probe")
    oid = obj["object_id"]
    digest = sha256(payload)
    try:
        for delay in delays:
            for rep in range(1, repetitions + 1):
                with stack.impair("raft", delay):
                    before = stack.wait_ready()
                    rows.append(failover_trial(stack, oid, digest, before, delay, rep, samples))
                stack.wait_ready()
                print(f"{stack.backend} failover delay={delay}ms rep={rep}: {rows[-1]}", flush=True)
        return rows, samples
    finally:
        stack.delete([oid])


def failover_trial(stack, oid, digest, before, delay, rep, samples):
    label = {"backend": stack.backend, "delay_ms": delay, "repetition": rep, "old_controller": before}

    def probe(name):
        try:
            status, _ = request(stack.ports[name], "GET", f"{OBJECTS}/{oid}/metadata", timeout=0.7)
            return name, status
        except (OSError, http.client.HTTPException):
            return name, 0

    with ThreadPoolExecutor(max_workers=5) as pool:
        started = time.perf_counter()
        kill = pool.submit(stack.compose, "kill", "-s", "SIGKILL", before)
        restart = None
        election_ms = api_ms = workers_ms = None
        leader = ""
        failed_rounds = 0
        while time.perf_counter() - started < 55:
            if kill.done():
                kill.result()
                if stack.backend == "sqlite" and restart is None:
                    restart = pool.submit(stack.compose, "start", before)
            if restart and restart.done():
                restart.result()
            candidates = tuple(name for name in stack.controllers if name != before or stack.backend == "sqlite")
            available = list(pool.map(probe, candidates))
            elapsed = (time.perf_counter() - started) * 1000
            if not any(status == 200 for _, status in available):
                failed_rounds += 1
            for name, status in available:
                samples.append({**label, "target": name, "elapsed_ms": round(elapsed, 3), "status": status})
            if stack.backend == "raft" and not leader:
                leader = stack.leader(timeout=0.6, exclude=before) or ""
                if leader:
                    election_ms = (time.perf_counter() - started) * 1000
            if stack.backend == "sqlite" and restart is not None:
                leader = before
            if leader and api_ms is None and (leader, 200) in available:
                api_ms = elapsed
                if election_ms is not None:
                    election_ms = min(election_ms, api_ms)
            if leader and stack.healthy_workers(leader) == 4:
                workers_ms = workers_ms or (time.perf_counter() - started) * 1000
            if kill.done() and api_ms is not None and workers_ms is not None:
                break
            time.sleep(0.12)

    if not leader or api_ms is None or workers_ms is None:
        raise RuntimeError(f"recovery not observed for {stack.backend} with {delay}ms delay")
    status, data = request(stack.ports[leader], "GET", f"{OBJECTS}/{oid}", stream=True)
    if status != 200 or data[1] != digest:
        raise RuntimeError("acknowledged object did not verify after failover")
    if stack.backend == "raft":
        stack.compose("start", before)
    return {**label, "new_controller": leader, "election_ms": round(election_ms, 3) if election_ms is not None else "",
            "service_ms": round(api_ms, 3), "workers_ms": round(workers_ms, 3), "failed_rounds": failed_rounds,
            "acknowledged_object_verified": 1}


def capture(stack, payload, out):
    leader = stack.wait_ready()
    cid = stack.container(leader)
    name = f"{stack.project}-capture"
    with tempfile.TemporaryDirectory(prefix="capture-", dir=out) as scratch:
        capture_file = Path(scratch) / "worker-tcp.pcap"
        command(["docker", "run", "-d", "--name", name, "--network", f"container:{cid}",
                 "--volume", f"{scratch}:/capture", NET_IMAGE, "tcpdump", "-U", "--immediate-mode",
                 "-i", "eth0", "-s", "96", "-c", "800", "-w", "/capture/worker-tcp.pcap", "tcp", "port", "8081"])
        try:
            for _ in range(30):
                if "listening on" in command(["docker", "logs", name]):
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("tcpdump did not start")
            status, obj = upload(stack.ports[leader], payload, "tcp-capture.bin")
            if status != 201:
                raise RuntimeError(f"capture upload returned {status}")
            stack.delete([obj["object_id"]])
            for _ in range(50):
                if capture_file.is_file() and capture_file.stat().st_size > 24:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("tcpdump captured no TCP packets")
        finally:
            command(["docker", "stop", "-t", "2", name], check=False)
            command(["docker", "rm", name])
        capture_file.replace(out / "worker-tcp.pcap")


def build_net_image():
    command(["docker", "build", "-t", NET_IMAGE, "-f", "benchmarks/Dockerfile.net", "benchmarks"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("quick", "full"), default="quick")
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--backend", choices=("both", "sqlite", "raft"), default="both")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--phase", choices=("all", "performance", "failover"), default="all")
    parser.add_argument("--capture", action="store_true")
    parser.add_argument("--experiment", action="append",
                        choices=("baseline", "latency", "loss", "bandwidth", "consensus"),
                        help="only run these performance experiments, repeatable")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        parser.error("--out must point to an empty results directory")
    cases = [case for case in matrix(args.profile)
             if not args.experiment or case.experiment in args.experiment]
    backends = ("sqlite", "raft") if args.backend == "both" else (args.backend,)
    requests, batches, failovers, probes = [], [], [], []
    environment = {
        "measured_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "profile": args.profile, "phase": args.phase, "repetitions": args.repetitions, "backends": backends,
        "experiments": args.experiment or ["baseline", "latency", "loss", "bandwidth", "consensus"],
        "git_head": command(["git", "rev-parse", "HEAD"]),
        "git_working_tree": command(["git", "status", "--short", "--", "cmd", "internal", "go.mod", "go.sum", "compose.raft.yaml"]),
        "platform": platform.platform(), "cpu_count": os.cpu_count(),
        "docker_version": command(["docker", "version", "--format", "{{.Server.Version}}"]),
        "compose_version": command(["docker", "compose", "version"]),
    }
    (out / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")
    build_net_image()
    with tempfile.TemporaryDirectory(prefix="objectstore-benchmark-") as scratch:
        payloads = {}
        for size in sorted({case.size_mb for case in cases} | {1}):
            path = Path(scratch) / f"{size}mb.bin"
            with path.open("wb") as file:
                remaining = size * 1_000_000
                while remaining:
                    data = os.urandom(min(BLOCK, remaining))
                    file.write(data)
                    remaining -= len(data)
            payloads[size] = path
        for backend in backends:
            try:
                with Stack(backend) as stack:
                    if args.phase in ("all", "performance"):
                        for case in cases:
                            if backend == "sqlite" and case.experiment == "consensus" and case.delay_ms:
                                continue # SQLite has no consensus link to shape.
                            run_case(stack, case, args.repetitions, payloads[case.size_mb], requests, batches)
                            write_csv(out / "requests.csv", requests)
                            write_csv(out / "batches.csv", batches)
                    if args.phase in ("all", "failover"):
                        delays = (0,) if backend == "sqlite" else ((0, 25, 50) if args.profile == "quick" else (0, 10, 25, 50, 100))
                        rows, samples = run_failover(stack, payloads[1], args.repetitions, delays)
                        failovers.extend(rows)
                        probes.extend(samples)
                    if args.capture and backend == backends[-1]:
                        capture(stack, payloads[1], out)
            finally:
                write_csv(out / "requests.csv", requests)
                write_csv(out / "batches.csv", batches)
                write_csv(out / "failover.csv", failovers)
                write_csv(out / "failover-probes.csv", probes)


if __name__ == "__main__":
    main()
