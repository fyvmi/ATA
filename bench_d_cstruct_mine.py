import argparse
import multiprocessing as mp
import time
from bench_common import PROFILES, pause_until

import ctypes as c
from multiprocessing import shared_memory
from bench_common import make_estimates

MAX_TARGETS = 30
SCHEMA_VERSION = 1
LOCK_TIMEOUT = 1 #kilit icin sure siniri

class Header(c.Structure):
    _fields_=[("schema_version", c.c_uint32),
              ("target_count", c.c_uint32),
              ("sequence", c.c_uint64),
              ("published_time", c.c_double)]
    

class Target(c.Structure):
    _fields_ = [("target_id", c.c_uint32),
                ("konum", c.c_double * 3),
                ("konum_cov", c.c_double * 9),
                ("airspeed", c.c_double * 3),
                ("wind", c.c_double * 3),
                ("groundspeed", c.c_double * 3),
                ("groundspeed_cov", c.c_double * 9),
                ("ivme", c.c_double * 3),
                ("ivme_cov", c.c_double * 9),
                ("heading", c.c_double),
                ("course", c.c_double),
                ("bank", c.c_double),]
    


def worker(name, hz, ready, start, epoch, warmup, seconds, results, lock, shm_name, targets):

    segment = shared_memory.SharedMemory(name=shm_name)
    shared = Snapshot.from_buffer(segment.buf) if name == "producer" else None 
    #

    ready.put(name)
    start.wait()

    begin = epoch.value
    measure_start = begin + warmup
    end = measure_start + seconds
    period = 1.0 /hz
    deadline = begin
    ticks = 0
    missed = 0 

    sequence = 0
    local = None
    dst = None
    checksum = 0.0
    lock_timeouts = 0

    while deadline < end:
        pause_until(deadline)
        now = time.perf_counter()
        if now >= end:
            break
        measuring = now >= measure_start
        if measuring:
            ticks += 1
        
        #veri uretme gelckk
        if name == "producer":
            data = make_estimates(targets, sequence)
            published = time.perf_counter()
            if lock.acquire(timeout=LOCK_TIMEOUT):
                try:
                    shared.data = data
                    shared.published = published
                finally:
                    lock.release()

        finished = time.perf_counter()
        deadline += period
        if finished > deadline:
            skipped = int((finished - deadline) / period) + 1
            if measuring:
                missed += skipped
            deadline += skipped * period
        

    results.put({"name": name, "hz": hz, "ticks": ticks, "missed": missed})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=("single", "multi"), default="single")
    parser.add_argument("--warmup", type=float, default=5.0)
    parser.add_argument("--seconds", type=float, default=2.0)
    opts = parser.parse_args()

    profiles = PROFILES if opts.scenario == "multi" else PROFILES[:1]
    roles = [("producer", 20.0)] + [(name, hz) for name, hz, _reads in profiles]
        
    ctx = mp.get_context("spawn")
    ready = ctx.Queue()
    results = ctx.Queue()
    start = ctx.Event() 
    epoch = ctx.Value("d", 0.0, lock = False)

    procs = [ctx.Process(target=worker, args=(name, hz, ready, start, epoch, opts.warmup, opts.seconds, results)) for name, hz in roles]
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