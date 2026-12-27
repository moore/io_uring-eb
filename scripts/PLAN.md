# Measurement plan

Use a release build and a private fixture. Run the server reactor and load
generator on separate physical cores with eight persistent loopback streams.
Change one parameter at a time within each comparison. Repeat each case three
times, pairing seeds 42–44 and reversing the order in the second repetition.

The primary comparison is the per-stream server limit of 16 versus 4 total
queued and active requests. Both have a 128-entry FIFO, 32 read slots,
64 pipes, 64 MiB of response reservations and the same 5 µs queue and 30 µs
service estimates. Use 4 KiB records, uniform random keys, every twentieth
lookup absent, no retries, and a 2 ms client deadline unless varied. The
client checks the key-dependent record pattern, length, status and request ID.

- For fixed rates, discard phase 0 as warmup and use phase 1 as baseline.
  Sweep from 20k to 100k scheduled starts/s. Hold 100k for two phases, then
  return to 20k. Compare per-phase medians across runs and show the range.
  Use the first 100k phase in the sweep and show both in the time series.
- For windowed load, start eight clients together and vary the window per
  connection. Include a return to one slot after a sustained 32-slot burst.
  Compare observed offered rate as well as the configured window.
- For full links versus staged output, use exactly one slot per connection.
  Compare phases 1 and 2 after warmup.
- For sensitivity runs, vary deadline, record size and popularity separately.
  For the storage comparison use the same random request schedule starting
  with 0%, 50% or 100% of a 512 MiB file resident. Measure residency with
  mincore before and after. Do not warm up the cold fixture. These are initial
  conditions, not steady-state cache hit ratios.

For the main rate sweep, measure recovery from the step down until the end
of the first two consecutive 100 ms bins that each achieve at least 95% of
baseline goodput with p99 at most twice baseline or 250 µs, whichever is
larger. Also require queued plus active jobs at the matching server samples
to be within two of the maximum baseline sample. Use the nearest sample to
each bin end. Server time starts at first accept and client time just after
connections open. Resolution is 100 ms and earliest confirmation is 200 ms.
Report failure to recover if the last phase has no qualifying pair.

Use client start cohorts, including unsent expirations, to measure goodput
and timeouts. Report lag and unsent requests to identify generator saturation.
Latency percentiles use only verified on-time hits and misses. Server counters
are cumulative on their own timeline. Device and loopback counters include
background activity. Report CPU time for each process separately.

## Follow-up on short deadlines

The initial sensitivity runs showed a sharp drop at 500 µs. As a separate
exploratory suite, cross budgets of 500 µs, 2 ms and 10 ms with per-stream
limits of 1, 2, 4, 8 and 16. Keep the same release binary and eight streams.
Use 1 s phases at 20k (warmup), 40k, 60k, 100k and 20k offered GETs/s.
Compare the median goodput at 60k and 100k across three repetitions with the
same seeds and reversed order in repetition two. Treat each best observed
value as specific to this workload and host.
