import argparse
import multiprocessing as mp
import time
from bench_common import PROFILES, pause_until

# ===== ADDED (step 6): the guide says to import make_estimates from bench_common for the same data C0 uses.
# ctypes and shared_memory are needed for steps 7-8. =====
import ctypes
from multiprocessing import shared_memory
from bench_common import make_estimates

# ===== ADDED (step 7): memory layout. Fixed-size numeric fields only, c_double, natural alignment (no _pack_).
# Fields follow step 1's list. The segment has room for 30 targets; the active count is in the header. =====
MAX_TARGETS = 30
SCHEMA_VERSION = 1
LOCK_TIMEOUT = 1.0   # step 8: "Kilit için süre sınırı kullan" (seconds)


class Header(ctypes.Structure):
    _fields_ = [("schema_version", ctypes.c_uint32),
                ("target_count", ctypes.c_uint32),
                ("sequence", ctypes.c_uint64),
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

# ORIGINAL: def worker(name, hz, ready, start, epoch, warmup, seconds, results):
# CHANGED: appended lock, shm_name, targets. Spawned processes share nothing automatically, so the lock,
# the segment name and the target count must be passed in.
def worker(name, hz, ready, start, epoch, warmup, seconds, results, lock, shm_name, targets):
    # ===== ADDED (step 7): attach to the segment the parent created, before reporting ready, so the clock
    # only starts once everyone is connected. Only the producer needs a writable ctypes view;
    # consumers copy from segment.buf. =====
    segment = shared_memory.SharedMemory(name=shm_name)
    shared = Snapshot.from_buffer(segment.buf) if name == "producer" else None
    # ===== END ADDED =====
    ready.put(name) #her processi kontrol eden, teknik direktor varimsi fonksiyonumuz, name yani producer mi consumer mi, hazir mi, ve hazir atesi verildi mi seyi veren, fatih terim kisaca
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

    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measure_start
        if measuring:
            ticks += 1
        
        #veri uretme gelckk

        # ===== ADDED (steps 6, 8): the work that replaces the placeholder comment above. =====
        if name == "producer":
            # Step 8: prepare locally first, then copy in under a short lock.
            data = make_estimates(targets, sequence)
            published = time.perf_counter()   # step 2: after data is ready, right before publishing
            if lock.acquire(timeout=LOCK_TIMEOUT):
                try:
                    # sequence and time are updated in the same locked section as the data (step 8)
                    shared.header.schema_version = SCHEMA_VERSION
                    shared.header.target_count = targets
                    shared.header.sequence = sequence
                    shared.header.published_time = published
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
            elif measuring:
                lock_timeouts += 1
            sequence += 1
        else:
            # Step 8: take a private copy under a short lock, release, then work on the copy.
            # On timeout keep using the previous good copy.
            if lock.acquire(timeout=LOCK_TIMEOUT):
                try:
                    local = Snapshot.from_buffer_copy(segment.buf)
                finally:
                    lock.release()
            elif measuring:
                lock_timeouts += 1
            # Step 6: same small calc and target-count check as C0. target_count == 0 means the producer
            # has not published yet, so there is nothing to check or sum.
            if local is not None and local.header.target_count > 0:
                if local.header.target_count != targets:
                    raise RuntimeError("Payload target count mismatch")
                checksum += local.targets[0].konum[0]
        # ===== END ADDED =====
        
        finished = time.perf_counter()
        deadline += period
        if finished > deadline:
            skipped = int((finished - deadline) / period) + 1
            if measuring:
                missed += skipped
            deadline += skipped * period
        

    # ORIGINAL: results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed})
    # CHANGED: same four keys, plus the two values added above (step 8: timeout count; step 6: checksum).
    results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed,
                 "lock_timeouts": lock_timeouts, "checksum": checksum})

    # ===== ADDED (step 8, "Kapanış"): drop every ctypes/buffer reference first, then close().
    # dst is set to None because it still points into the buffer after the loop. Workers never unlink. =====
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
    opts = parser.parse_args()

    # ===== ADDED (step 7): the segment holds 30 targets, so reject anything outside 1..30. =====
    if not 1 <= opts.targets <= MAX_TARGETS:
        parser.error(f"--targets must be between 1 and {MAX_TARGETS}")
    # ===== END ADDED =====

    profiles = PROFILES if opts.scenario == "multi" else PROFILES[:1]
    roles = [("producer", 20.0)] + [(name, hz) for name, hz, _reads in profiles]
        
    ctx = mp.get_context("spawn")
    ready = ctx.Queue()
    results = ctx.Queue()
    start = ctx.Event() 
    epoch = ctx.Value("d", 0.0, lock = False)

    # ===== ADDED (steps 7-8): one lock shared by all workers, and the segment. The parent creates it,
    # so the parent unlinks it at the end. =====
    lock = ctx.Lock()
    segment = shared_memory.SharedMemory(create=True, size=ctypes.sizeof(Snapshot))
    # ===== END ADDED =====

    # ORIGINAL: procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results)) for name, hz in roles]
    # CHANGED: appended lock, segment.name, opts.targets to match the extended worker signature.
    procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results, lock, segment.name, opts.targets)) for name, hz in roles]
    for p in procs:
        p.start()

    for _ in procs: 
        print("hazır", ready.get(timeout=30))
    epoch.value = time.perf_counter()  + 0.2
    start.set()


    rows = [results.get(timeout=opts.warmup + opts.seconds + 30.0) for _ in procs]
    for p in procs:
        p.join()
    for row in sorted(rows, key=lambda r: r["name"]):
        print(row)

    # ===== ADDED (step 8, "Kapanış"): after all workers have exited, close() and then unlink(), once,
    # by the creator. =====
    segment.close()
    segment.unlink()
    # ===== END ADDED =====import argparse
import multiprocessing as mp
import time
from bench_common import PROFILES, pause_until

# ===== ADDED (step 6): the guide says to import make_estimates from bench_common for the same data C0 uses.
# ctypes and shared_memory are needed for steps 7-8. =====
import ctypes
from multiprocessing import shared_memory
from bench_common import make_estimates

# ===== ADDED (step 7): memory layout. Fixed-size numeric fields only, c_double, natural alignment (no _pack_).
# Fields follow step 1's list. The segment has room for 30 targets; the active count is in the header. =====
MAX_TARGETS = 30
SCHEMA_VERSION = 1
LOCK_TIMEOUT = 1.0   # step 8: "Kilit için süre sınırı kullan" (seconds)


class Header(ctypes.Structure):
    _fields_ = [("schema_version", ctypes.c_uint32),
                ("target_count", ctypes.c_uint32),
                ("sequence", ctypes.c_uint64),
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

# ORIGINAL: def worker(name, hz, ready, start, epoch, warmup, seconds, results):
# CHANGED: appended lock, shm_name, targets. Spawned processes share nothing automatically, so the lock,
# the segment name and the target count must be passed in.
def worker(name, hz, ready, start, epoch, warmup, seconds, results, lock, shm_name, targets):
    # ===== ADDED (step 7): attach to the segment the parent created, before reporting ready, so the clock
    # only starts once everyone is connected. Only the producer needs a writable ctypes view;
    # consumers copy from segment.buf. =====
    segment = shared_memory.SharedMemory(name=shm_name)
    shared = Snapshot.from_buffer(segment.buf) if name == "producer" else None
    # ===== END ADDED =====
    ready.put(name) #her processi kontrol eden, teknik direktor varimsi fonksiyonumuz, name yani producer mi consumer mi, hazir mi, ve hazir atesi verildi mi seyi veren, fatih terim kisaca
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

    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measure_start
        if measuring:
            ticks += 1
        
        #veri uretme gelckk

        # ===== ADDED (steps 6, 8): the work that replaces the placeholder comment above. =====
        if name == "producer":
            # Step 8: prepare locally first, then copy in under a short lock.
            data = make_estimates(targets, sequence)
            published = time.perf_counter()   # step 2: after data is ready, right before publishing
            if lock.acquire(timeout=LOCK_TIMEOUT):
                try:
                    # sequence and time are updated in the same locked section as the data (step 8)
                    shared.header.schema_version = SCHEMA_VERSION
                    shared.header.target_count = targets
                    shared.header.sequence = sequence
                    shared.header.published_time = published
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
            elif measuring:
                lock_timeouts += 1
            sequence += 1
        else:
            # Step 8: take a private copy under a short lock, release, then work on the copy.
            # On timeout keep using the previous good copy.
            if lock.acquire(timeout=LOCK_TIMEOUT):
                try:
                    local = Snapshot.from_buffer_copy(segment.buf)
                finally:
                    lock.release()
            elif measuring:
                lock_timeouts += 1
            # Step 6: same small calc and target-count check as C0. target_count == 0 means the producer
            # has not published yet, so there is nothing to check or sum.
            if local is not None and local.header.target_count > 0:
                if local.header.target_count != targets:
                    raise RuntimeError("Payload target count mismatch")
                checksum += local.targets[0].konum[0]
        # ===== END ADDED =====
        
        finished = time.perf_counter()
        deadline += period
        if finished > deadline:
            skipped = int((finished - deadline) / period) + 1
            if measuring:
                missed += skipped
            deadline += skipped * period
        

    # ORIGINAL: results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed})
    # CHANGED: same four keys, plus the two values added above (step 8: timeout count; step 6: checksum).
    results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed,
                 "lock_timeouts": lock_timeouts, "checksum": checksum})

    # ===== ADDED (step 8, "Kapanış"): drop every ctypes/buffer reference first, then close().
    # dst is set to None because it still points into the buffer after the loop. Workers never unlink. =====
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
    opts = parser.parse_args()

    # ===== ADDED (step 7): the segment holds 30 targets, so reject anything outside 1..30. =====
    if not 1 <= opts.targets <= MAX_TARGETS:
        parser.error(f"--targets must be between 1 and {MAX_TARGETS}")
    # ===== END ADDED =====

    profiles = PROFILES if opts.scenario == "multi" else PROFILES[:1]
    roles = [("producer", 20.0)] + [(name, hz) for name, hz, _reads in profiles]
        
    ctx = mp.get_context("spawn")
    ready = ctx.Queue()
    results = ctx.Queue()
    start = ctx.Event() 
    epoch = ctx.Value("d", 0.0, lock = False)

    # ===== ADDED (steps 7-8): one lock shared by all workers, and the segment. The parent creates it,
    # so the parent unlinks it at the end. =====
    lock = ctx.Lock()
    segment = shared_memory.SharedMemory(create=True, size=ctypes.sizeof(Snapshot))
    # ===== END ADDED =====

    # ORIGINAL: procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results)) for name, hz in roles]
    # CHANGED: appended lock, segment.name, opts.targets to match the extended worker signature.
    procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results, lock, segment.name, opts.targets)) for name, hz in roles]
    for p in procs:
        p.start()

    for _ in procs: 
        print("hazır", ready.get(timeout=30))
    epoch.value = time.perf_counter()  + 0.2
    start.set()


    rows = [results.get(timeout=opts.warmup + opts.seconds + 30.0) for _ in procs]
    for p in procs:
        p.join()
    for row in sorted(rows, key=lambda r: r["name"]):
        print(row)

    # ===== ADDED (step 8, "Kapanış"): after all workers have exited, close() and then unlink(), once,
    # by the creator. =====
    segment.close()
    segment.unlink()
    # ===== END ADDED =====