README - D (C-Struct + Shared Memory) Benchmark
================================================

1. PURPOSE
----------

bench_d_cstruct.py implements method D for comparison with the supplied C0
implementation (pickle + Pipe + local latest copy).

D uses a fixed-layout ctypes structure in shared memory. A single
multiprocessing lock protects publication and snapshot copying:

- The producer generates the benchmark data locally at 20 Hz.
- It acquires the lock and copies the prepared data into shared memory.
- Each consumer briefly acquires the same lock and copies the latest snapshot
  into its own local memory.
- The consumer releases the lock before using its local copy.
- Consumers do not wait for a new sequence/version; they use the latest
  available snapshot, just as C0 does.

This is a benchmark of the data-transfer mechanism, not the aircraft
application. It uses synthetic data from bench_common.make_estimates() and
does not start cameras, DroneKit, IMM, or other application modules. The
consumer workload is intentionally small: it checks the target count and
updates a checksum. Full field-by-field verification is available separately
with --verify.

D does not use pickle or Pipe. It still makes a local snapshot copy for each
consumer, so it should not be described as a completely zero-copy design.


2. FILES AND REQUIREMENTS
------------------------

Keep these files in the same directory:

    bench_d_cstruct.py
    bench_common.py

The helper must be named exactly bench_common.py because the D script imports
it as a Python module. If your downloaded files have extra suffixes added to
their names, rename them to the names above before running the benchmark.

Also create (or allow the script to create) a results directory for JSON
output. The script creates the output's parent directory automatically.

Requirements:
- Python 3 with multiprocessing.shared_memory and ctypes support.
- No third-party Python packages are required; the benchmark uses the Python
  standard library and bench_common.py.
- Run the script from the directory containing both Python files, or otherwise
  ensure that directory is on Python's import path.

Do not modify bench_common.py for the D benchmark. It provides the shared
workload profiles, deterministic data generator, timing helper, and summary
statistics used by the comparison.


3. QUICK START
--------------

Windows:

    python bench_d_cstruct.py --targets 10 --scenario single --warmup 1 --seconds 2 --output results/d_quick.json

Linux / Jetson:

    python3 bench_d_cstruct.py --targets 10 --scenario single --warmup 1 --seconds 2 --output results/d_quick.json

A successful run prints the worker results and total worker CPU usage, then
prints the path of the saved JSON file. The output path must not already exist;
the script will refuse to overwrite an existing result file.

To see every command-line option:

    python bench_d_cstruct.py --help


4. SCENARIOS AND WORKLOAD
-------------------------

The producer runs at 20 Hz in both scenarios.

single:
- One ataserver consumer at 100 Hz.

multi:
- ataserver consumer at 100 Hz
- CV consumer at 20 Hz
- HSA consumer at 20 Hz

The shared-memory structure has capacity for 30 targets. The active target
count is stored in the header. Valid values for --targets are 1 through 30;
the assignment's main comparison uses 1, 10, and 30 targets.

The structure uses fixed-size numeric fields and ctypes.c_double values with
natural alignment (no custom _pack_ setting). The JSON output records the
runtime structure sizes and field offsets so the memory layout can be checked
for the machine on which the run was performed.


5. RECOMMENDED PC CHECKS
------------------------

These short runs check that processes start, share memory, produce snapshots,
exit, and write JSON. They are functional checks, not performance results.
Run each command separately and use a different output filename each time.

Check 1 target:

    python bench_d_cstruct.py --targets 1 --scenario multi --warmup 1 --seconds 2 --repeats 1 --protocol 4 --output results/pc_d_1.json

Check 30 targets:

    python bench_d_cstruct.py --targets 30 --scenario multi --warmup 1 --seconds 2 --repeats 1 --protocol 4 --output results/pc_d_30.json

Run separate full-verification checks:

    python bench_d_cstruct.py --targets 1 --scenario multi --warmup 1 --seconds 2 --verify --output results/pc_d_1_verify.json

    python bench_d_cstruct.py --targets 30 --scenario multi --warmup 1 --seconds 2 --verify --output results/pc_d_30_verify.json

With --verify enabled, every consumer checks the header and every field of
every active target against the deterministic expected data. Open the JSON and
confirm that each consumer's verify_errors value is 0. Verification adds work
and CPU cost, so keep it separate from the normal performance measurements
unless the same verification workload is also enabled for C0.


6. MAIN JETSON MEASUREMENT
-------------------------

Use the same Jetson, Python environment, target count, scenario, warmup,
measurement duration, and monitoring conditions for C0 and D. Do not run the
two methods at the same time.

The assignment guide recommends starting with multi / 10 targets. Example D
command for one 30-second measurement:

    python3 bench_d_cstruct.py --targets 10 --scenario multi --warmup 5 --seconds 30 --repeats 1 --protocol 4 --output results/d_10_r1.json

The script runs exactly one repeat per invocation. --repeats must be 1; to
collect another repeat, run the command again with a new output filename.
For four paired comparisons, alternate the methods in this order:

    C0 run 1, then D run 1 (d_10_r1.json)
    D run 2 (d_10_r2.json), then C0 run 2
    C0 run 3, then D run 3 (d_10_r3.json)
    D run 4 (d_10_r4.json), then C0 run 4

For each D run, use the same command above and change only the output filename
to d_10_r2.json, d_10_r3.json, or d_10_r4.json as appropriate. Use a unique
output filename for every C0 run as well. Follow the assignment guide for the
remaining single/multi and 1/10/30-target combinations. Record the Jetson
model, Python version, JetPack/L4T version, power mode, temperature, and
background conditions alongside the raw JSON files.

The --protocol option is accepted for command-line compatibility with C0.
D does not use pickle, so this option does not change D's transport protocol;
the JSON metadata marks it as not applicable.


7. OPTIONAL TIMING AND FAILURE TESTS
------------------------------------

These are separate diagnostic runs. Do not mix their results into the normal
performance comparison.

Add 100 ms to each measured CV tick (multi scenario):

    python bench_d_cstruct.py --targets 10 --scenario multi --slow-consumer cv --slow-ms 100 --warmup 1 --seconds 3 --output results/d_slow_cv.json

Start consumers 10 ms after the producer:

    python bench_d_cstruct.py --targets 10 --scenario multi --consumer-offset-ms 10 --warmup 1 --seconds 3 --output results/d_offset_10ms.json

Stop the ataserver consumer after the selected delay (single scenario):

    python bench_d_cstruct.py --targets 10 --scenario single --stop-consumer ataserver --stall-after 1 --lock-timeout 0.2 --warmup 1 --seconds 3 --output results/d_stopped_consumer.json

Stop the producer while it holds the lock:

    python bench_d_cstruct.py --targets 10 --scenario single --stop-writer --stall-after 1 --lock-timeout 0.2 --warmup 1 --seconds 3 --output results/d_stopped_writer.json

The stopped-consumer and stopped-writer options are TEST ONLY. In these runs,
the parent process applies a time limit and may deliberately terminate the
worker that was configured to stop. These are fault-behavior tests, not normal
benchmark runs. --stall-after is measured from the beginning of the measuring
window. --lock-timeout controls how long a worker waits to acquire the shared
lock before recording a timeout.


8. COMMAND-LINE OPTIONS
-----------------------

--targets N
    Number of active targets (1 to 30). Default: 10.

--scenario single|multi
    Select the consumer workload. Default: single.

--warmup SECONDS
    Warmup duration before metrics are collected. Default: 5.

--seconds SECONDS
    Measurement duration. Must be greater than zero. Default: 2.

--lock-timeout SECONDS
    Maximum time to wait for the shared lock. Must be greater than zero.
    Default: 1.0.

--verify
    Enable full field-by-field snapshot verification. This adds CPU work and
    is intended for a separate verification run.

--slow-consumer none|ataserver|cv|hsa
    Select a consumer to slow down during measured ticks. Default: none.

--slow-ms MILLISECONDS
    Additional delay per measured tick for the selected slow consumer.
    Default: 0.

--consumer-offset-ms MILLISECONDS
    Delay the consumers' start relative to the producer. Default: 0.

--stop-consumer none|ataserver|cv|hsa
    TEST ONLY: stop the selected consumer after --stall-after seconds into the
    measuring window. Default: none.

--stop-writer
    TEST ONLY: stop the producer while it holds the lock after --stall-after
    seconds into the measuring window.

--stall-after SECONDS
    Time into the measuring window before a stop test is triggered. Default: 1.

--repeats 1
    Accepted for compatibility with C0's command line. Values other than 1
    are rejected; start a new process for each repeat.

--protocol N
    Accepted for compatibility with C0's command line. D does not use pickle,
    so the value has no effect on D's transport.

--output PATH
    JSON output path. If omitted, a unique name is generated under results/.
    Existing files are never overwritten.

--help
    Display the command-line help.

In single scenario, CV and HSA cannot be selected for --slow-consumer or
--stop-consumer because those consumers are not running.


9. OUTPUT AND METRICS
--------------------

Each successful run writes one JSON file containing metadata and one run. The
metadata includes the method, scenario, target count, selected options,
platform/Python information, worker rates, and ctypes sizes/offsets.

Worker results include, where applicable:
- CPU seconds for each worker; total CPU is the sum across producer and
  consumers. CPU percentage is expressed relative to one core (100% = one
  core).
- lock_wait_ms: lock acquisition wait-time distribution.
- publish_cost_ms (producer): lock wait plus shared-memory publication cost;
  only successful publications are included.
- read_cost_ms (consumers): lock wait plus snapshot-copy time.
- data_age_ms: age of the snapshot when the consumer obtains/uses it.
- first_observation_delay_ms: age of a version when first observed by that
  consumer. This also depends on consumer scheduling; it is not pure IPC
  latency.
- missed: producer/consumer schedule slots skipped because work overran the
  next deadline.
- empty_ticks, repeated_version_ticks, and new_versions_observed for readers.
- lock_timeouts and error_state when a lock cannot be acquired in time.
- verify_errors and first_verify_problem when --verify is enabled.

Distributions report count, mean, p50, p95, p99, and maximum when samples are
available. An empty distribution reports count 0. The producer's sequence
number advances on every production tick. The shared-memory timestamp is
captured after the producer acquires the lock, immediately before publication.

A normal run should finish with all workers exiting successfully, no
unexpected worker termination, and a JSON file saved. For a verification run,
check that every consumer reports verify_errors: 0. A stopped-worker test may
show an intentional termination in terminated_workers; interpret it as a
fault-test result, not as a failed normal benchmark.

If a worker crashes or a startup/result timeout occurs, the script raises an
error, performs shared-memory cleanup, and does not save a normal result JSON
for that failed run. Output files are never overwritten.


10. IMPORTANT COMPARISON NOTES
------------------------------

- Keep the C0 reference implementation unchanged.
- Use the same generated data and consumer rates for both methods.
- Keep verification disabled for both normal performance runs, or apply the
  same verification workload to both methods.
- Do not compare D's lock-protected snapshot-copy cost with only C0's local
  reference lookup and ignore C0's background receiving work; consider total
  worker CPU as well as read/publication costs.
- Do not call D "zero-copy": consumers copy the shared snapshot into local
  memory.
- Do not assume D is faster before examining repeated Jetson measurements,
  data age, missed deadlines, lock timeouts, and verification results.

