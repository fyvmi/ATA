import argparse
import multiprocessing as mp
import time
from bench_common import PROFILES, pause_until

# ===== ADDED (step 6): the guide says to import make_estimates from bench_common for the same data C0 uses.
# ctypes and shared_memory are needed for steps 7-8. =====
import ctypes
from multiprocessing import shared_memory
from bench_common import make_estimates
# ===== END ADDED =====
# ===== ADDED (step 10): distribution gives mean/p50/p95/p99/max, which every metric in step 10 needs. =====
from bench_common import distribution
# ===== END ADDED =====
# ===== ADDED (steps 12, 14): needed to write the JSON result file and the environment info. =====
import json
import os
import platform
import sys
from pathlib import Path
# ===== END ADDED =====
# ===== ADDED (fix 3): queue.Empty is needed by get_result below. =====
import queue
# ===== END ADDED =====

# ===== ADDED (step 7): memory layout. Fixed-size numeric fields only, c_double, natural alignment (no _pack_).
# Fields follow step 1's list. The segment has room for 30 targets; the active count is in the header. =====
MAX_TARGETS = 30
SCHEMA_VERSION = 1
# CHANGED (step 11): the lock timeout constant that was here is now the --lock-timeout option (opts.lock_timeout),
# so the stalled-writer test can use a short timeout.


# CHANGED (fix 4): field order is now schema_version, sequence, target_count, published_time (the guide's
# step 2 order). Natural alignment puts 4 bytes of padding after schema_version and after target_count, so
# by my calculation Header is 32 bytes (was 24) and Snapshot 11072 (was 11064). The program prints the real
# size, and the sizes/offsets written to the JSON come from ctypes at run time, so they stay correct.
class Header(ctypes.Structure):
    _fields_ = [("schema_version", ctypes.c_uint32),
                ("sequence", ctypes.c_uint64),
                ("target_count", ctypes.c_uint32),
                ("published_time", ctypes.c_double)]


class Target(ctypes.Structure):
    _fields_ = [("target_id", ctypes.c_uint32),
                ("konum", ctypes.c_double * 3),
                ("konum_cov", ctypes.c_double * 9),
                ("airspeed", ctypes.c_double * 3),
                ("wind", ctypes.c_double * 3),
                ("groundspeed", ctypes.c_double * 3),
                ("groundspeed_cov", ctypes.c_double * 9),
                ("ivme", ctypes.c_double * 3),
                ("ivme_cov", ctypes.c_double * 9),
                ("heading", ctypes.c_double),
                ("course", ctypes.c_double),
                ("bank", ctypes.c_double)]


class Snapshot(ctypes.Structure):
    _fields_ = [("header", Header),
                ("targets", Target * MAX_TARGETS)]
# ===== END ADDED =====


# ===== ADDED (step 9): full verification. Step 9: "her alanı beklenen sequence/ID değerleriyle karşılaştır".
# The expected data is rebuilt from the sequence stored in the snapshot's own header, so a half-old /
# half-new snapshot (torn read) produces a mismatch. Returns a list of problem strings; empty = OK.
# Only runs with --verify, because it costs extra CPU (the guide wants it in a separate run). =====
def verify_snapshot(snap, targets):
    problems = []
    header = snap.header
    expected = make_estimates(targets, header.sequence)

    def flat(matrix):
        return [v for row in matrix for v in row]

    if header.schema_version != SCHEMA_VERSION:
        problems.append(f"schema_version {header.schema_version}")
    if header.target_count != targets:
        problems.append(f"target_count {header.target_count} expected {targets}")
    for i in range(min(header.target_count, targets)):
        t = snap.targets[i]
        e = expected[i + 1]
        checks = (("target_id", t.target_id, i + 1),
                  ("konum", list(t.konum), e["konum"]["ortalama"]),
                  ("konum_cov", list(t.konum_cov), flat(e["konum"]["cov"])),
                  ("airspeed", list(t.airspeed), e["hiz"]["airspeed"]),
                  ("wind", list(t.wind), e["hiz"]["wind"]),
                  ("groundspeed", list(t.groundspeed), e["hiz"]["groundspeed"]),
                  ("groundspeed_cov", list(t.groundspeed_cov), flat(e["hiz"]["groundspeed_cov"])),
                  ("ivme", list(t.ivme), e["ivme"]["ortalama"]),
                  ("ivme_cov", list(t.ivme_cov), flat(e["ivme"]["cov"])),
                  ("heading", t.heading, e["heading"]),
                  ("course", t.course, e["course"]),
                  ("bank", t.bank, e["bank"]))
        for field, got, want in checks:
            if got != want:
                problems.append(f"target {i + 1} field {field} expected {want} got {got}")
    return problems
# ===== END ADDED =====


# ===== ADDED (fix 3): wait for a queue item, but notice a crashed worker within about 0.2 s instead of
# waiting out the whole timeout. If any worker has already exited with a nonzero code, raise at once. A worker
# that exited normally (code 0) is fine: its row is already in the queue. The timeout still applies. =====
def get_result(q, procs, roles, timeout, what):
    give_up = time.monotonic() + timeout
    while True:
        try:
            return q.get(timeout=0.2)
        except queue.Empty:
            pass
        crashed = [role for p, (role, _hz) in zip(procs, roles) if p.exitcode not in (None, 0)]
        if crashed:
            raise RuntimeError(f"worker crashed while waiting for {what}: {crashed}")
        if time.monotonic() >= give_up:
            raise RuntimeError(f"timed out after {timeout} s waiting for {what}")
# ===== END ADDED =====


# ORIGINAL: def worker(name, hz, ready, start, epoch, warmup, seconds, results):
# CHANGED: appended lock, shm_name, targets (steps 6-8), and opts (steps 9-11: verify, slow/stop options,
# offset, stall time, lock timeout). Spawned processes share nothing automatically, so all of these
# must be passed in.
def worker(name, hz, ready, start, epoch, warmup, seconds, results, lock, shm_name, targets, opts):
    # ===== ADDED (step 7): attach to the segment the parent created, before reporting ready, so the clock
    # only starts once everyone is connected. Only the producer needs a writable ctypes view;
    # consumers copy from segment.buf. =====
    segment = shared_memory.SharedMemory(name=shm_name)
    shared = Snapshot.from_buffer(segment.buf) if name == "producer" else None
    # ===== END ADDED =====
    ready.put(name)
    start.wait()

    begin = epoch.value
    measure_start = begin + warmup
    end = measure_start + seconds
    period = 1.0 /hz
    deadline = begin
    ticks = 0
    missed = 0 

    # ===== ADDED (steps 6, 8): state the work below needs. sequence increases each publish (step 2);
    # local is the consumer's last good private copy; checksum is C0's small consumer calc;
    # lock_timeouts is the count step 8 says to report. =====
    sequence = 0
    local = None
    dst = None
    checksum = 0.0
    lock_timeouts = 0
    # ===== END ADDED =====

    # ===== ADDED (steps 9-11): state for the step 10 metrics. =====
    cpu_start = None            # step 10: CPU is measured over the measuring window only
    lock_waits = []             # step 8/10: time spent waiting to get the lock (ms)
    updates = 0                 # step 10: producer, number of successful publishes
    publish_costs = []          # step 10: producer, lock wait + copy into shared memory (ms)
    read_costs = []             # step 10: consumer, lock wait + snapshot copy (ms)
    ages = []                   # step 10: data age at the moment the application reads it (ms)
    first_seen = []             # step 10: age when a new version is seen for the first time (ms)
    last_sequence = None        # step 10: to tell a new version from a repeated one
    empty = 0                   # step 10: reads before the first publish
    repeated = 0                # step 10: reads of an already-seen (older) version
    verify_errors = 0           # step 9: number of reads that failed full verification
    first_verify_problem = None
    error_state = None          # step 11: "lock timeout" while the latest lock attempt failed, else None
    stalled = False             # step 11: True only in the TEST ONLY stop runs

    # step 11: shifted consumer start. Producer keeps the common start; consumers start later.
    if name != "producer":
        deadline += opts.consumer_offset_ms / 1000

    def build_row():
        # One place that builds the result row, because the TEST ONLY stop runs must report before
        # they stop. The four original keys come first.
        row = {"name": name, "hz": hz, "ticks": ticks, "missed": missed,
               "cpu_seconds": time.process_time() - cpu_start if cpu_start is not None else 0.0,
               "lock_timeouts": lock_timeouts,
               "lock_wait_ms": distribution(lock_waits),
               "stalled": stalled}
        if name == "producer":
            row.update(updates=updates, publish_cost_ms=distribution(publish_costs))
        else:
            row.update(empty_ticks=empty, repeated_version_ticks=repeated,
                       new_versions_observed=len(first_seen),
                       verify_errors=verify_errors, first_verify_problem=first_verify_problem,
                       error_state=error_state,
                       data_age_ms=distribution(ages),
                       first_observation_delay_ms=distribution(first_seen),
                       read_cost_ms=distribution(read_costs),
                       checksum=checksum)
        return row
    # ===== END ADDED =====

    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measure_start
        if measuring:
            ticks += 1
        # ===== ADDED (step 10): the CPU window starts at the first measured tick. =====
        if measuring and cpu_start is None:
            cpu_start = time.process_time()
        # ===== END ADDED =====
        
        #veri uretme gelckk

        # ===== ADDED (steps 6, 8, 9, 10, 11): the work that replaces the placeholder comment above. =====
        if name == "producer":
            # Step 8: prepare locally first, then copy in under a short lock.
            data = make_estimates(targets, sequence)
            # CHANGED (fix 1): the publication-cost clock starts here, BEFORE the lock attempt, so the cost
            # includes lock waiting + the shared-memory copy. The published timestamp is no longer taken
            # here: it is taken after the lock is acquired (below).
            publish_t0 = time.perf_counter()
            got = lock.acquire(timeout=opts.lock_timeout)
            if measuring:
                lock_waits.append((time.perf_counter() - publish_t0) * 1000)
            if got:
                try:
                    # CHANGED (fix 1): timestamp taken after the lock is acquired, immediately before the
                    # snapshot is written. Timestamp, sequence, target count, schema version and target data
                    # are all written under this same lock hold.
                    published = time.perf_counter()
                    shared.header.schema_version = SCHEMA_VERSION
                    shared.header.target_count = targets
                    shared.header.sequence = sequence
                    shared.header.published_time = published
                    # TEST ONLY (step 11, "Yazıcı durmuş"): the writer stops in the middle of writing,
                    # while holding the lock. It reports first, then stays here until the manager's
                    # time limit terminates it. The lock is never released.
                    if opts.stop_writer and measuring and now >= measure_start + opts.stall_after:
                        stalled = True
                        results.put(build_row())
                        while True:
                            time.sleep(1)
                    for i in range(targets):
                        src = data[i + 1]
                        dst = shared.targets[i]
                        dst.target_id = i + 1
                        dst.konum[:] = src["konum"]["ortalama"]
                        dst.konum_cov[:] = [v for row in src["konum"]["cov"] for v in row]
                        dst.airspeed[:] = src["hiz"]["airspeed"]
                        dst.wind[:] = src["hiz"]["wind"]
                        dst.groundspeed[:] = src["hiz"]["groundspeed"]
                        dst.groundspeed_cov[:] = [v for row in src["hiz"]["groundspeed_cov"] for v in row]
                        dst.ivme[:] = src["ivme"]["ortalama"]
                        dst.ivme_cov[:] = [v for row in src["ivme"]["cov"] for v in row]
                        dst.heading = src["heading"]
                        dst.course = src["course"]
                        dst.bank = src["bank"]
                finally:
                    lock.release()
                # CHANGED (fix 1): publication cost is recorded only for a successful publication.
                if measuring:
                    updates += 1
                    publish_costs.append((time.perf_counter() - publish_t0) * 1000)
            elif measuring:
                lock_timeouts += 1
            # sequence increment behavior is unchanged: it advances every producer tick.
            sequence += 1
        else:
            # TEST ONLY (step 11, "Alıcı durmuş"): the chosen consumer stops completely, outside the lock.
            # It reports first, then stays here until the manager's time limit terminates it.
            if name == opts.stop_consumer and measuring and now >= measure_start + opts.stall_after:
                stalled = True
                results.put(build_row())
                while True:
                    time.sleep(1)

            # Step 8: take a private copy under a short lock, release, then work on the copy.
            # On timeout keep using the previous good copy.
            # ADDED (step 10): read cost starts here, so it includes lock wait + snapshot copy.
            read_start = time.perf_counter()
            got = lock.acquire(timeout=opts.lock_timeout)
            if measuring:
                lock_waits.append((time.perf_counter() - read_start) * 1000)
            if got:
                try:
                    local = Snapshot.from_buffer_copy(segment.buf)
                finally:
                    lock.release()
                error_state = None
            else:
                # CHANGED (step 11): previous valid snapshot is kept, and an error state is reported.
                # The wait is the timed acquire itself, so there is no busy loop.
                error_state = "lock timeout"
                if measuring:
                    lock_timeouts += 1
            observed = time.perf_counter()

            # Step 6: same small calc and target-count check as C0. target_count == 0 means the producer
            # has not published yet, so there is nothing to check or sum.
            if local is not None and local.header.target_count > 0:
                if local.header.target_count != targets:
                    raise RuntimeError("Payload target count mismatch")
                checksum += local.targets[0].konum[0]
                seen = local.header.sequence
                # Step 9: full field check, only in --verify runs.
                if opts.verify:
                    problems = verify_snapshot(local, targets)
                    if problems:
                        verify_errors += 1
                        first_verify_problem = first_verify_problem or problems[0]
                # Step 10: data age at the moment of use, and new-vs-repeated version (same logic as C0).
                if measuring:
                    age = (observed - local.header.published_time) * 1000
                    ages.append(age)
                    if seen == last_sequence:
                        repeated += 1
                    else:
                        first_seen.append(age)
                last_sequence = seen
            elif measuring:
                empty += 1

            if measuring:
                read_costs.append((observed - read_start) * 1000)

            # Step 11 "Yavaş CV": slow application tick, same as C0 (sleep only while measuring).
            if name == opts.slow_consumer and measuring:
                time.sleep(opts.slow_ms / 1000)
        # ===== END ADDED =====
        
        finished = time.perf_counter()
        deadline += period
        if finished > deadline:
            skipped = int((finished - deadline) / period) + 1
            if measuring:
                missed += skipped
            deadline += skipped * period
        

    # ORIGINAL: results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed})
    # CHANGED: build_row() starts with the same four keys, then adds the step 8-11 measurements.
    results.put(build_row())

    # ===== ADDED (step 8, "Kapanış", fix 2): drop every ctypes/buffer reference first, then close().
    # dst is set to None because it still points into the buffer after the loop. Workers never unlink.
    # This runs on a normal exit; a worker that crashes just ends its process and the parent's finally
    # block (below) terminates it if needed and removes the segment. =====
    shared = None
    local = None
    dst = None
    segment.close()
    # ===== END ADDED =====


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=("single", "multi"), default="single")
    parser.add_argument("--warmup", type=float, default=5.0)
    parser.add_argument("--seconds", type=float, default=2.0)
    # ===== ADDED (step 6): the target-count check needs a target count. README commands also use --targets. =====
    parser.add_argument("--targets", type=int, default=10)
    # ===== END ADDED =====
    # ===== ADDED (steps 8, 9, 11): options for the lock timeout, verification, and the step 11 runs.
    # --slow-consumer/--slow-ms are the same names the guide uses for C0's slow CV run. =====
    parser.add_argument("--lock-timeout", type=float, default=1.0,
                        help="seconds to wait for the shared lock before counting a timeout (step 8)")
    parser.add_argument("--verify", action="store_true",
                        help="check every field of every read (step 9); adds CPU, use in a separate run")
    parser.add_argument("--slow-consumer", choices=("none", "ataserver", "cv", "hsa"), default="none",
                        help="step 11: which consumer gets the extra delay")
    parser.add_argument("--slow-ms", type=float, default=0,
                        help="step 11: delay added to every tick of --slow-consumer")
    parser.add_argument("--consumer-offset-ms", type=float, default=0,
                        help="step 11: start all consumers this many ms after the producer (e.g. 10, 25)")
    parser.add_argument("--stop-consumer", choices=("none", "ataserver", "cv", "hsa"), default="none",
                        help="TEST ONLY (step 11): this consumer stops completely after --stall-after seconds")
    parser.add_argument("--stop-writer", action="store_true",
                        help="TEST ONLY (step 11): producer stops while holding the lock after --stall-after seconds")
    parser.add_argument("--stall-after", type=float, default=1.0,
                        help="TEST ONLY (step 11): seconds after measurement starts when the stop happens")
    # ===== END ADDED =====
    # ===== ADDED (steps 12, 14): the README/guide commands pass these three options, so D must accept them. =====
    parser.add_argument("--repeats", type=int, default=1,
                        help="accepted for command compatibility; this file runs exactly one repeat per command")
    parser.add_argument("--protocol", type=int, default=4,
                        help="accepted for command compatibility only; D does not use pickle")
    parser.add_argument("--output", type=Path,
                        help="result JSON path; an existing file is never overwritten")
    # ===== END ADDED =====
    opts = parser.parse_args()

    # ===== ADDED (fix 6): print as UTF-8 even when the output is piped or redirected. On Windows a pipe
    # (for example '| Where-Object') or '>' makes Python use the legacy cp1252 code page, and the
    # print("hazır", ...) below then crashes on the letter ı. Linux/Jetson is UTF-8 already. =====
    sys.stdout.reconfigure(encoding="utf-8")
    # ===== END ADDED =====

    # ===== ADDED (step 7): the segment holds 30 targets, so reject anything outside 1..30. =====
    if not 1 <= opts.targets <= MAX_TARGETS:
        parser.error(f"--targets must be between 1 and {MAX_TARGETS}")
    # ===== END ADDED =====
    # ===== ADDED (steps 8, 11): input checks, same spirit as C0's main(). =====
    if opts.scenario == "single" and (opts.slow_consumer in ("cv", "hsa") or opts.stop_consumer in ("cv", "hsa")):
        parser.error("single scenario only has ataserver")
    if opts.lock_timeout <= 0 or min(opts.slow_ms, opts.consumer_offset_ms, opts.stall_after) < 0:
        parser.error("lock-timeout must be positive; slow-ms, consumer-offset-ms, stall-after nonnegative")
    # ===== END ADDED =====
    # ===== ADDED (fix 5): the two checks that were missing. All validation happens here, before any
    # shared-memory resource is created further down. =====
    if opts.seconds <= 0:
        parser.error("--seconds must be positive")
    if opts.warmup < 0:
        parser.error("--warmup must be nonnegativ")
    # ===== END ADDED =====
    # ===== ADDED (steps 12, 14): one repeat per command (the guide's commands all use --repeats 1 and the
    # paired repeats are separate commands), and a result file is never overwritten ("dosya üzerine yazma").
    # Checked before the run starts so a wrong name does not cost a 30 s measurement. =====
    if opts.repeats != 1:
        parser.error("this file runs one repeat per command; for more repeats run it again with a different --output")
    output = opts.output or Path("results") / f"cstruct_lock_{opts.scenario}_{opts.targets}_{time.time_ns()}.json"
    if output.exists():
        parser.error(f"{output} already exists; use a different --output name (result files are never overwritten)")
    # ===== END ADDED =====

    profiles = PROFILES if opts.scenario == "multi" else PROFILES[:1]
    roles = [("producer", 20.0)] + [(name, hz) for name, hz, _reads in profiles]
        
    ctx = mp.get_context("spawn")
    ready = ctx.Queue()
    results = ctx.Queue()
    start = ctx.Event() 
    epoch = ctx.Value("d", 0.0, lock = False)

    # ===== ADDED (steps 7-8): one lock shared by all workers, and the segment. The parent creates it,
    # so the parent unlinks it (now in the finally block below, exactly once). =====
    lock = ctx.Lock()
    segment = shared_memory.SharedMemory(create=True, size=ctypes.sizeof(Snapshot))
    # ===== END ADDED =====

    # ===== ADDED (fix 2): from here on the parent is protected by try/finally. procs starts empty so the
    # finally block works even if creating or starting the workers fails. The lines inside the try are your
    # original lines, indented one level (that is the only change to them except where marked CHANGED). =====
    procs = []
    try:
        # ORIGINAL: procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results)) for name, hz in roles]
        # CHANGED: appended lock, segment.name, opts.targets, opts to match the extended worker signature.
        procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results, lock, segment.name, opts.targets, opts)) for name, hz in roles]
        for p in procs:
            p.start()

        for _ in procs: 
            # ORIGINAL: print("hazır", ready.get(timeout=30))
            # CHANGED (fix 3): same 30 s limit, but a worker that crashes before reporting ready is noticed
            # within about 0.2 s.
            print("hazır", get_result(ready, procs, roles, 30, "ready"))
        epoch.value = time.perf_counter()  + 0.2
        start.set()


        # ORIGINAL: rows = [results.get(timeout=opts.warmup + opts.seconds + 30.0) for _ in procs]
        # CHANGED (fix 3): same time limit, but a crashed worker is noticed within about 0.2 s and the
        # parent stops waiting for its row.
        rows = [get_result(results, procs, roles, opts.warmup + opts.seconds + 30.0, "results") for _ in procs]
        # ===== ADDED (step 11): manager time limit. A worker stopped by a TEST ONLY option never exits on its
        # own, so the plain join() below would wait forever. Give each worker 5 s, then terminate it and
        # remember which ones had to be terminated. =====
        stuck = []
        for p, (role_name, _hz) in zip(procs, roles):
            p.join(timeout=5)
            if p.is_alive():
                p.terminate()
                stuck.append(role_name)
        # ===== END ADDED =====
        for p in procs:
            p.join()
        for row in sorted(rows, key=lambda r: r["name"]):
            print(row)

        # ===== ADDED (fix 3): exit-code check. Only the worker a TEST ONLY option stops on purpose may be
        # terminated by the manager. Anything else (a worker terminated when it should not be, or any worker
        # that ends with a nonzero exit code) makes the run invalid: it raises, the finally block cleans up,
        # and no result file is written. =====
        expected_stopped = set()
        if opts.stop_writer:
            expected_stopped.add("producer")
        if opts.stop_consumer != "none":
            expected_stopped.add(opts.stop_consumer)
        exit_codes = {}
        unexpected = []
        for p, (role_name, _hz) in zip(procs, roles):
            exit_codes[role_name] = p.exitcode
            if role_name in stuck:
                if role_name not in expected_stopped:
                    unexpected.append(f"{role_name} had to be terminated (not an expected stop)")
            elif p.exitcode != 0:
                unexpected.append(f"{role_name} exited with code {p.exitcode}")
        if unexpected:
            raise RuntimeError("Run is not valid: " + "; ".join(unexpected))
        # ===== END ADDED =====

        # ===== ADDED (steps 9, 10, 11): total CPU over all workers (100% = one core; D has no helper
        # processes or threads), the verification choice, the struct size, and which workers were terminated. =====
        total_cpu = sum(r["cpu_seconds"] for r in rows)
        print(f"total CPU: {total_cpu / opts.seconds * 100:.2f}% of one core ({total_cpu:.3f} s over {opts.seconds} s)")
        print(f"verify={'on' if opts.verify else 'off'}, struct size={ctypes.sizeof(Snapshot)} bytes, "
              f"targets={opts.targets}, lock_timeout={opts.lock_timeout} s")
        if stuck:
            print("terminated after the time limit:", stuck)
        # ===== END ADDED =====
    # ===== ADDED (fix 2): runs on success AND on any failure (worker startup, a crashed worker, a timeout,
    # Ctrl+C). Terminates and joins any worker that is still alive, then closes and unlinks the segment.
    # This is the ONLY close/unlink in the parent (the one that used to sit after the joins was removed), so
    # the segment cannot be unlinked twice. Only workers that were actually started are joined. =====
    finally:
        for p in procs:
            if p.is_alive():
                p.terminate()
        for p in procs:
            if p.pid is not None:
                p.join(timeout=5)
        ready.close()
        results.close()
        try:
            segment.close()
        finally:
            segment.unlink()
    # ===== END ADDED =====

    # ===== ADDED (steps 12, 14): write the raw result JSON. The fields follow step 15's list: method,
    # scenario, target count, repeat, wait policy, protocol/struct layout (step 7: sizeof and offsets),
    # rates, durations, environment, and every counter. It is only reached after a complete, valid run
    # (any failure above raises first), so a run that crashed leaves no file. Step 14: --protocol is
    # recorded as not applicable. The file is created with mode "x", which fails instead of overwriting. =====
    test_run = opts.stop_writer or opts.stop_consumer != "none" or opts.consumer_offset_ms > 0
    report = {
        "metadata": {
            "method": "cstruct_lock",
            "scenario": opts.scenario,
            "targets": opts.targets,
            "repeat": 1,
            "wait_policy": "none: every read takes the latest available snapshot and never waits for a new version",
            "pickle_used": False,
            "protocol_option": opts.protocol,
            "protocol_applicable": False,
            "lock": "multiprocessing.Lock with timeout",
            "lock_timeout_seconds": opts.lock_timeout,
            "verify": opts.verify,
            "test_run": test_run,
            "warmup_seconds": opts.warmup,
            "measure_seconds": opts.seconds,
            "producer_hz": roles[0][1],
            "profiles": profiles,
            "python": sys.version,
            "platform": platform.platform(),
            "machine": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "start_method": "spawn",
            "struct_layout": {
                "alignment": "natural (no _pack_), c_double values",
                "max_targets": MAX_TARGETS,
                "sizeof_Snapshot": ctypes.sizeof(Snapshot),
                "sizeof_Header": ctypes.sizeof(Header),
                "sizeof_Target": ctypes.sizeof(Target),
                "offsets_Snapshot": {"header": Snapshot.header.offset, "targets": Snapshot.targets.offset},
                "offsets_Header": {f: getattr(Header, f).offset for f, _ in Header._fields_},
                "offsets_Target": {f: getattr(Target, f).offset for f, _ in Target._fields_},
            },
            "options": {k: str(v) if isinstance(v, Path) else v for k, v in vars(opts).items()},
        },
        "runs": [{"workers": sorted(rows, key=lambda r: r["name"]),
                  "terminated_workers": stuck,
                  "worker_exit_codes": exit_codes,
                  "valid": True,
                  "total_cpu_seconds": total_cpu,
                  "cpu_percent_one_core": total_cpu / opts.seconds * 100}],
    }
    text = json.dumps(report, indent=2, allow_nan=False)
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "x", encoding="utf-8") as f:
        f.write(text)
    print(f"Saved: {output.resolve()}")
    # ===== END ADDED =====