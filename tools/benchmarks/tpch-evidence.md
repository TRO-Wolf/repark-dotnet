# Validate TPC-H comparison evidence

Use the [artifact comparator](compare-tpch.md) to check report identity and compare
individual reports. The additional checks below cover repeated session actions,
optional measurements and paired execution orders.

## Session and sample counts

`--allow-control runs` permits different session counts. Use
`--allow-control warm_repeats` for a deliberate change in repeats per session.
Older reports default to one repeat. The comparator checks setup, cold actions
and worker probes against the session count, and warm actions and their phases
against sessions multiplied by repeats. A pooled median can hide a slow first
repeat. See the [session example](tpch.md#timing-and-evidence) for sample order.
SQL, inputs and result identity cannot be waived.

## Memory observations

With [memory observations](tpch.md#memory-by-phase), both reports must include
the same ordered sequence of generation, reference and native query windows.
The comparator validates the clock boundaries and cumulative driver peaks.
It compares the sequence independently of timestamps, process groups and
measured values. Run `python3 -m tools.benchmarks.tpch_memory` on each report with
its supervisor evidence to compare sampled peaks.

## Schema timings

For the optional `--schema-timings` measurement, enable `--phase-timings` as well.
Both artifacts must use the same instrumentation. Each cold and warm action
must have a finite, nonnegative schema time no later than its first pull.
The comparator computes the wait from schema to first pull per action before
pooling samples. It rejects missing samples and precomputed differences.
Reports without schema timings remain comparable to each other.

## Profile resources

Each engine's `profile_resources` describes a separate execution after the timed
actions. With `--profile-repeats N`, the first QEngine observation stays there
and `additional_profile_resources` contains the remaining N−1 in execution order.
The comparator validates every profile. Only the timed actions contribute to
latency ratios. Native working set may cover the worker's lifetime.

QEngine resources include `elapsed_milliseconds` and `cpu_milliseconds`. When
present, [worker_gc](../../src/QEngine/Execution/WorkerGcMetrics.cs) reports allocated
bytes, collection counts, pause time and the signed change in large object heap
size between collection snapshots. A null change means no usable pair of
snapshots. [worker_jit](../../src/QEngine/Execution/WorkerJitMetrics.cs) reports
compiled methods, IL bytes and compilation time. Both groups measure the whole
.NET process during profiling, including concurrent work. Compilation time can
overlap query execution. Older reports that omit either group leave it absent
in the comparison.

## Compare both execution orders

Use [the order comparison](tpch_orders.py) for repeated measurements
like the [Q9 spill study](q9-runtime.md#one-buffer-per-partition-set). Run each
report in a separate process with `--memory-phases`. Add `--phase-timings` to
measure first pull, Arrow completion and Python conversion. Keep all flags,
versions and inputs fixed. Record the two wheel hashes separately.

Run four processes per group in the order shown. Use the baseline wheel for all
eight control processes. In the two other groups A is the baseline and B the
candidate. Use distinct files for each group. From the repository root run

```bash
python3 -m tools.benchmarks.tpch_orders \
  --control-abba pre/a1.json pre/b1.json pre/b2.json pre/a2.json \
  --abba ab/a1.json ab/b1.json ab/b2.json ab/a2.json \
  --baab ba/b1.json ba/a1.json ba/a2.json ba/b2.json \
  --control-baab post/b1.json post/a1.json post/a2.json post/b2.json
```

Supply both control groups or omit both. Within a group, pass the reports
in execution order. The tool checks the recorded UTC windows for overlap,
interleaving and reuse. It returns the observed group order as `execution_order`.
Every report must match the first ABBA report under the strict comparator
rules. Invalid evidence exits with code 2 and produces no ratios.

For each query, engine and order, compare the medians of the pooled raw samples
on each side. `session_actions` sums each session's cold action and its own warm
actions before pooling. The first `pair_ratios` value compares B1 to A1 and the
second compares B2 to A2, even in BAAB. Values under one mean B was faster.
Use the unchanged groups to judge variation and examine individual regressions.
A matching report cannot prove which build ran or whether the CPU was idle.
Check the supervisor logs and host activity separately before attributing any
change to the candidate.
