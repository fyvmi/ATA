"""Standard-library-only IPC comparison. Does not import/start the aircraft app."""
import argparse
import gc
import json
import math
import multiprocessing as mp
from multiprocessing.managers import SyncManager
import os
from pathlib import Path
import pickle
import platform
import queue
import statistics
import sys
import threading
import time
import traceback


def cpu_seconds():
    return time.process_time()


class BenchManager(SyncManager):
    pass


BenchManager.register("cpu_seconds", callable=cpu_seconds)

# Rates are workload assumptions, not measured flight rates. Current reads model
# ataserver (2), CV with detections + selected target (4), and HSA (1).
PROFILES = (("ataserver", 100.0, 2), ("cv", 20.0, 4), ("hsa", 20.0, 1))


def make_estimates(targets, sequence):
    """Match kestirim_handler's published field names and Python list types."""
    result = {}
    for target in range(1, targets + 1):
        result[target] = {
            "konum": {"ortalama": [100.0 + target + sequence * .01, 30.0, -100.0],
                      "cov": [[4.0, 0.0, 0.0], [0.0, 4.0, 0.0], [0.0, 0.0, 4.0]]},
            "hiz": {"airspeed": [25.0, 1.0, 0.0], "wind": [2.0, 0.0, 0.0],
                    "groundspeed": [27.0, 1.0, 0.0],
                    "groundspeed_cov": [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]]},
            "ivme": {"ortalama": [0.1, 0.0, 0.0],
                     "cov": [[.1, 0.0, 0.0], [0.0, .1, 0.0], [0.0, 0.0, .1]]},
            "heading": .04, "course": .037, "bank": .01,
        }
    return result


def distribution(values):
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    def percentile(p):
        return ordered[min(len(ordered) - 1, math.ceil(p * len(ordered)) - 1)]
    return {"count": len(values), "mean": statistics.fmean(values),
            "p50": percentile(.50), "p95": percentile(.95),
            "p99": percentile(.99), "max": ordered[-1]}


def pause_until(deadline):
    remaining = deadline - time.perf_counter()
    if remaining > 0:
        time.sleep(remaining)


def guarded(function, *args):
    try:
        function(*args)
    except BaseException:
        traceback.print_exc()
        raise


def producer(mode, shared, senders, ready, start, epoch, results, options):
    ready.put("producer")
    start.wait()
    begin = epoch.value
    measurement_start = begin + options.warmup
    end = measurement_start + options.seconds
    period = 1.0 / options.producer_hz
    deadline = begin
    sequence = 0
    measured = 0
    payload_bytes = 0
    durations, lateness = [], []
    cpu_start = None
    missed_slots = 0
    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measurement_start
        if measuring and cpu_start is None:
            cpu_start = time.process_time()
        data = make_estimates(options.targets, sequence)
        published = time.perf_counter()
        envelope = (sequence, published, data)
        if mode == "pickle_pipe":
            packet = pickle.dumps(envelope, protocol=options.protocol)
            for sender in senders:
                sender.send_bytes(packet)
            if measuring:
                payload_bytes += len(packet) * len(senders)
        else:
            shared["kestirim"] = envelope
        finished = time.perf_counter()
        if measuring:
            measured += 1
            durations.append((finished - published) * 1000)
            lateness.append((now - deadline) * 1000)
        sequence += 1
        deadline += period
        if finished > deadline:
            skipped = math.floor((finished - deadline) / period) + 1
            if measuring:
                missed_slots += skipped
            deadline += skipped * period
    cpu = time.process_time() - cpu_start if cpu_start is not None else 0.0
    for sender in senders:
        sender.send_bytes(b"")
        sender.close()
    results.put({"role": "producer", "cpu_seconds": cpu,
                 "updates": measured, "missed_slots": missed_slots,
                 "publish_cost_ms": distribution(durations),
                 "scheduling_lateness_ms": distribution(lateness),
                 "pipe_payload_bytes": payload_bytes if mode == "pickle_pipe" else None})


def consumer(mode, shared, receiver, profile, ready, start, epoch, results, options):
    name, hz, reads_per_tick = profile
    latest = [None]
    lock = threading.Lock()
    reader_errors = []
    received_measured = [0]

    def receive_loop():
        try:
            while True:
                packet = receiver.recv_bytes()
                if not packet:
                    break
                envelope = pickle.loads(packet)
                now = time.perf_counter()
                with lock:
                    latest[0] = envelope
                    if epoch.value + options.warmup <= now < epoch.value + options.warmup + options.seconds:
                        received_measured[0] += 1
        except BaseException:
            reader_errors.append(traceback.format_exc())

    reader = None
    if receiver is not None:
        reader = threading.Thread(target=receive_loop, daemon=True)
        reader.start()
    ready.put(name)
    start.wait()
    begin = epoch.value
    measurement_start = begin + options.warmup
    end = measurement_start + options.seconds
    period = 1.0 / hz
    deadline = begin
    ages, observed_delays, read_costs, lateness = [], [], [], []
    last_sequence = None
    repeated = 0
    ticks = 0
    empty = 0
    manager_reads = 0
    missed_slots = 0
    checksum = 0.0
    cpu_start = None
    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measurement_start
        if measuring and cpu_start is None:
            cpu_start = time.process_time()
        read_start = time.perf_counter()
        if mode == "pickle_pipe":
            with lock:
                envelope = latest[0]
        else:
            count = reads_per_tick if mode == "manager_current" else 1
            envelope = None
            for _ in range(count):
                envelope = shared.get("kestirim")
            if measuring:
                manager_reads += count
        observed = time.perf_counter()
        if envelope is not None:
            sequence, published, data = envelope
            # Identical minimal payload use for all variants; no IMM/CV compute.
            if len(data) != options.targets:
                raise RuntimeError("Payload target count mismatch")
            checksum += data[1]["konum"]["ortalama"][0]
            if measuring:
                age = (observed - published) * 1000
                ages.append(age)
                if sequence == last_sequence:
                    repeated += 1
                else:
                    observed_delays.append(age)
            last_sequence = sequence
        elif measuring:
            empty += 1
        if measuring:
            ticks += 1
            read_costs.append((observed - read_start) * 1000)
            lateness.append((now - deadline) * 1000)
        # Optional slow application tick; pipe receiver keeps draining into latest.
        if name == options.slow_consumer and measuring:
            time.sleep(options.slow_ms / 1000)
        finished = time.perf_counter()
        deadline += period
        if finished > deadline:
            skipped = math.floor((finished - deadline) / period) + 1
            if measuring:
                missed_slots += skipped
            deadline += skipped * period
    cpu = time.process_time() - cpu_start if cpu_start is not None else 0.0
    if reader is not None:
        reader.join(timeout=10)
        if reader.is_alive():
            raise RuntimeError("Pipe reader did not finish")
        receiver.close()
    if reader_errors:
        raise RuntimeError(reader_errors[0])
    results.put({"role": name, "cpu_seconds": cpu, "ticks": ticks,
                 "empty_ticks": empty, "repeated_version_ticks": repeated,
                 "new_versions_observed": len(observed_delays), "missed_slots": missed_slots,
                 "manager_full_reads": manager_reads,
                 "pipe_packets_received": received_measured[0] if reader else None,
                 "data_age_ms": distribution(ages),
                 "first_observation_delay_ms": distribution(observed_delays),
                 "read_cost_ms": distribution(read_costs),
                 "scheduling_lateness_ms": distribution(lateness), "checksum": checksum})


def run_once(mode, options):
    ctx = mp.get_context("spawn")
    manager = None
    processes = []
    connections = []
    ready, results = ctx.Queue(), ctx.Queue()
    start = ctx.Event()
    epoch = ctx.Value("d", 0.0, lock=False)
    profiles = PROFILES if options.scenario == "multi" else PROFILES[:1]
    try:
        shared = None
        if mode != "pickle_pipe":
            manager = BenchManager(ctx=ctx)
            manager.start()
            shared = manager.dict()
        senders, receivers = [], []
        if mode == "pickle_pipe":
            for _ in profiles:
                receiver, sender = ctx.Pipe(duplex=False)
                receivers.append(receiver)
                senders.append(sender)
                connections.extend((receiver, sender))
        else:
            receivers = [None] * len(profiles)
        for profile, receiver in zip(profiles, receivers):
            processes.append(ctx.Process(target=guarded, args=(consumer, mode, shared,
                receiver, profile, ready, start, epoch, results, options), name=profile[0]))
        processes.append(ctx.Process(target=guarded, args=(producer, mode, shared,
            senders, ready, start, epoch, results, options), name="producer"))
        for process in processes:
            process.start()
        for _ in processes:
            ready.get(timeout=60)
        for connection in connections:
            connection.close()
        epoch.value = time.perf_counter() + .2
        start.set()
        pause_until(epoch.value + options.warmup)
        manager_cpu_start = manager.cpu_seconds()._getvalue() if manager else 0.0
        pause_until(epoch.value + options.warmup + options.seconds)
        manager_cpu_end = manager.cpu_seconds()._getvalue() if manager else 0.0
        rows = []
        for _ in processes:
            rows.append(results.get(timeout=30))
        for process in processes:
            process.join(timeout=10)
            if process.is_alive() or process.exitcode != 0:
                raise RuntimeError(f"Worker failed: {process.name}, exit={process.exitcode}")
        manager_cpu = manager_cpu_end - manager_cpu_start
        total_cpu = sum(row["cpu_seconds"] for row in rows) + manager_cpu
        return {"workers": sorted(rows, key=lambda row: row["role"]),
                "manager_cpu_seconds": manager_cpu,
                "total_cpu_seconds": total_cpu,
                "cpu_percent_one_core": total_cpu / options.seconds * 100}
    except queue.Empty as exc:
        raise RuntimeError("Worker timeout; inspect traceback above") from exc
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
            if process.pid is not None:
                process.join(timeout=5)
        for connection in connections:
            connection.close()
        if manager is not None:
            manager.shutdown()
        ready.close()
        results.close()


def main(mode):
    parser = argparse.ArgumentParser(description=f"IPC benchmark: {mode}")
    parser.add_argument("--targets", type=int, default=10)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--warmup", type=float, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--producer-hz", type=float, default=20)
    parser.add_argument("--scenario", choices=("single", "multi"), default="single")
    parser.add_argument("--protocol", type=int, choices=range(2, pickle.HIGHEST_PROTOCOL + 1), default=pickle.DEFAULT_PROTOCOL)
    parser.add_argument("--slow-consumer", choices=("none", "ataserver", "cv", "hsa"), default="none")
    parser.add_argument("--slow-ms", type=float, default=0)
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    if min(options.targets, options.seconds, options.repeats, options.producer_hz) <= 0 or min(options.warmup, options.slow_ms) < 0:
        parser.error("Counts/rates/duration must be positive; warmup and slow-ms nonnegative")
    if options.scenario == "single" and options.slow_consumer in ("cv", "hsa"):
        parser.error("single scenario only has ataserver")
    # Manager uses multiprocessing's default serializer protocol. Keep the direct
    # path identical for an apples-to-apples run unless explicitly exploring it.
    if options.protocol != pickle.DEFAULT_PROTOCOL:
        print(f"NOTE: direct protocol={options.protocol}, Manager default={pickle.DEFAULT_PROTOCOL}; record this difference.", flush=True)
    output = options.output or Path("results") / f"{mode}_{options.scenario}_{options.targets}_{time.time_ns()}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    metadata = {"mode": mode, "python": sys.version, "platform": platform.platform(),
                "machine": platform.machine(), "logical_cpus": os.cpu_count(),
                "start_method": "spawn", "pickle_default_protocol": pickle.DEFAULT_PROTOCOL,
                "gc_enabled": gc.isenabled(), "options": {k: str(v) if isinstance(v, Path) else v for k, v in vars(options).items()},
                "sample_pickle_bytes": len(pickle.dumps((0, 0.0, make_estimates(options.targets, 0)), protocol=options.protocol)),
                "profiles": PROFILES if options.scenario == "multi" else PROFILES[:1]}
    report = {"metadata": metadata, "runs": []}
    for repeat in range(options.repeats):
        print(f"{mode}: repeat {repeat + 1}/{options.repeats}, targets={options.targets}, scenario={options.scenario}", flush=True)
        run = run_once(mode, options)
        report["runs"].append(run)
        output.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
        print(f"  total CPU: {run['cpu_percent_one_core']:.2f}% of one core", flush=True)
        for row in run["workers"]:
            if "data_age_ms" in row:
                print(f"  {row['role']}: age p95={row['data_age_ms'].get('p95', float('nan')):.3f} ms, full reads={row['manager_full_reads']}, missed ticks={row['missed_slots']}", flush=True)
    print(f"Saved: {output.resolve()}")

