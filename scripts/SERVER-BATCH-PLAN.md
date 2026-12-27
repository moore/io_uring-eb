# Carrying a group of GETs through the server

How much work can the server share after parsing one receive? Test FIFO
grouping, clock sharing and grouped read submission separately. Measure
correct replies that reach the client before their original deadline.
Keep the [previous Redis comparison](REDIS-MATCH-PLAN.md) as a historical
reference and rerun Redis in the same blocks as the prototype.

## Controls

Use the same release binary, buffered io_uring file reads, direct grouped
writes and receive timestamp in all native runs. The fixed server has
room for 128 outstanding GETs, 16 per stream, 32 simultaneous reads and
64 buffers. Hold those limits constant when changing the group width.

| Stage | Server work shared by arriving GETs |
| --- | --- |
| `off` | One receive timestamp. One FIFO entry and one read publication per eligible GET. |
| `queue` | Also store up to 16 GETs from one receive as one FIFO entry. |
| `clock` | Also share a dispatch timestamp per slice and a fresh pre-read timestamp after reserving all the hit buffers in the slice. |
| `full` | Also publish the surviving reads to the SQ together and retain group membership through the ready queue. |
| `redis` | Fresh Redis process using pipelined single-key RESP2 GETs. |

All modes can combine replies. The original reactor can already flush
many SQEs with a single kernel entry. Measure **SQ publications** and
**kernel entries** separately. One SQE and one CQE per 4 KiB hit remain
necessary on this path. Compare `queue` to `off`, `clock` to `queue` and
`full` to `clock` within each seed. The last contrast combines read
publication and ready-queue changes. The clock contrast also changes
the order of buffer reservation and SQ preparation.

Use the [same adaptive client](adaptive_client.py) for every stage. Four
generators use eight persistent loopback TCP connections. Each stream
allows 16 live GETs, 16 waiting and up to 16 per write. Use the same
scheduled starts, key sequence, independent budgets and response checks
on both protocols. Each server gets one logical CPU, including its
admission helper if enabled. The four generators use four other cores.
Start a fresh server per trial, one at a time. The client adapts every
20 ms, so the subset actually sent can differ between servers.

Use 4,096 records of 4 KiB each, with every twentieth key absent. Warm the
native file and load the same bytes into the private Redis instance.
Feedback variants start at 32 and adjust the global cap up to 128 every
4 ms, targeting 700 µs mean server residence for the 2 ms budget or
175 µs for 500 µs. All other native variants hold the cap at 128.

## Schedule

Each repetition uses seed base plus the one-based repetition number.
Rotate the order by repetition and case so every variant occupies every
position equally often over a cycle. For the primary block, reverse the
rows in the second cycle to balance which variant comes immediately
before each other variant. Exclude the first phase from client outcomes.
Steady runs use one-second phases unless otherwise indicated.

| Suite | Offered GETs/s | Measured time per trial | Variants | Repeats | Seed base |
| --- | --- | ---: | --- | ---: | ---: |
| stages | 300k, 450k | 10 s | All five stages | 10 | 4100 |
| sustained | 200k | 30 s | All five stages | 5 | 4200 |
| confirm | 300k | 30 s | Off, clock, full, feedback full, Redis | 5 | 4300 |
| width | 450k | 5 s | Full at widths 1, 2, 4, 8, 16 | 5 | 4400 |
| feedback | 200k, 300k, 450k | 10 s | Feedback off, clock, full and fixed full | 4 | 4500 |
| deadline | 100k at 500 µs | 10 s | Off, clock and full with both limits, Redis | 7 | 4600 |
| sweep | 60k, 150k, 250k, 325k, 350k, 375k, 400k, 500k | 3 × 500 ms | Off, clock, full, Redis | 4 | 4700 |
| burst | 20k → 450k → 20k | 5 × 500 ms | Off, clock, full, feedback full, Redis | 5 | 4800 |
| audit | 200k, 450k at 2 ms and 100k, 300k at 500 µs | 4 s | Instrumented clock and full | 4 | 4900 |

The burst lasts one second at each rate, including 500 ms warmup at 20k.
Report both half-seconds after the return. Use the previous comparison's
recovery criterion over consecutive 100 ms bins. Run the clock audit
separately because it adds a policy clock read to each read group.
Count first reads whose budgets have elapsed at this **later** sample.
This bounds possible expiry during preparation. It cannot timestamp
kernel execution or bound the subsequent delay to the flush.

### Follow-up at 300k/s with 500 µs deadlines

In the audit, the adaptive client contracted to a single live request
per stream in every severe overload run. Follow-up blocks check that
result without the extra sample. Run each combination four times with
a one-second warmup and four measured seconds. The first two blocks use
the original FIFO, shared clocks, full grouping and Redis with seed
base 5000.

- `stress` begins at 300k/s. Compare adaptive limits to three existing
  fixed client settings, given as live GETs / GETs per write. They are
  8/4, 8/8 and 16/8. The fixed clients use `--full-refill` and start
  grouped. All retain 16 waiting slots and a 250 µs effective collection
  timer. Rotate client blocks by repetition and the server order within
  each block. This tests whether the server can handle grouped requests
  at this deadline even if the adaptive client stops grouping.
- `ramp` runs only the adaptive client. Offer 100k/s for the first
  second, then 300k/s. Compare with the direct start as a separate
  control. The initial load and number of keys consumed before the
  measured interval differ. The two blocks run at different times.
- `backlog` follows the low observed write sizes in `stress`. Hold
  the client write ceiling at four GETs. Compare 16 waiting slots
  against four on the full path and Redis. Test both fixed eight-live
  full refills and adaptive limits up to 16 live. Change only FIFO
  capacity within each pair. Keep the server settings fixed. Rotate
  client and server order as in `stress`. Use fresh seed base 5100.
- `tight-confirm` checks the promising four-slot FIFO with new seeds
  and ten measured seconds after one second of warmup. Keep the client
  write ceiling at four. Compare fixed eight-live full refills to
  adaptive pacing capped at eight or 16. Test `off`, `clock`, `full`,
  `full` with feedback and Redis across five repetitions. Each policy
  sees every server in each position. Rotate the three policy blocks
  across the five repetitions. Use seed base 5200.

## Scoring

Use the median of per-run on-time rates and the range across trials.
Compute differences within each pair before taking the median. Use the
worst phase p99 of on-time replies per run and show skips, timeouts
and rejections separately. For one-second phases also count seconds
at 99% of offered load and seconds meeting the previous 175k/s or
95k/s goal. CPU, policy clock reads, FIFO, submission and output counters
include warmup and drain. Server counters cover the whole burst as well.
Do not infer peak capacity from a load the server already satisfies.

## Reproduce

Run from the repository root on a Linux host that permits io_uring.
Select five independent CPUs with `--cpus` if the defaults do not fit.
Use `--redis-server` for an existing Redis executable if needed. The
[loader](redis_fixture.py) uses an isolated process with persistence off.
The build matches the earlier comparison. No LMDB process runs here.

```sh
cargo build --locked --release --features lmdb
python3 scripts/server_batch.py --suite smoke --seed 3900 --out target/batch-smoke
dest=target/server-batch-repro
run_batch_suite() {
    python3 scripts/server_batch.py --suite "$1" --seed "$2" --repeats "$3" --out "$dest/$1" &&
    python3 scripts/server_batch_report.py "$dest/$1"
}
run_batch_suite stages 4100 10
run_batch_suite sustained 4200 5
run_batch_suite confirm 4300 5
run_batch_suite width 4400 5
run_batch_suite feedback 4500 4
run_batch_suite deadline 4600 7
run_batch_suite sweep 4700 4
run_batch_suite burst 4800 5
run_batch_suite audit 4900 4
run_batch_suite stress 5000 4
run_batch_suite ramp 5000 4
run_batch_suite backlog 5100 4
run_batch_suite tight-confirm 5200 5
```

Each output directory must be new. To resume an interrupted suite, use
`--resume` with its original options and executable. The harness checks
the saved prefix. To verify the archived measurements and regenerate
the CSVs and stage chart in a temporary directory without starting
any servers, run

```sh
python3 scripts/server_batch_report.py --check results/server-batch/*/
python3 -m unittest discover -s scripts -q
```

For the independent clock check, run the existing loop **between**
benchmark blocks on the same CPUs with the database processes stopped.
Subtract the empty loop cost and take the median across threads within
a run before taking the median across runs.

```sh
rustc --edition=2024 -O scripts/clock_cost.rs -o target/batch-clock-cost
taskset -c 4,8,10,12,14 target/batch-clock-cost 200000 7 1 5 > target/batch-clock-cost.csv
PYTHONPATH=scripts python3 - <<'PY'
from pathlib import Path
from diagnosis_report import clock_cost
from summarize import read
for row in clock_cost(read(Path("target/batch-clock-cost.csv"))):
    print(row)
PY
```
