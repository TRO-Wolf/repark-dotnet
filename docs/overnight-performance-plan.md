# Eight-hour analytical execution plan

Run from 01:38 to 09:38 UTC on 1 January 2027, or 20:38 on 31 December through 04:38 on 1 January in New York. This is a single overnight window. Review progress every 30 minutes. The time limits below include compilation and verification. Move on early when the evidence is decisive. If interrupted, resume the next unfinished check and preserve the final 45 minutes for verification and handoff.

Start from `cac82cf` on [draft PR 101](https://github.com/TRO-Wolf/repark-dotnet/pull/101). Compare to `aeea12e` only when reproducing the [previous regression](../tools/benchmarks/compact-page-and-width-checks.md#all-22-queries). Use the actual branch tip for each subsequent change. Record the revision and wheel digest for every comparison. Check the working tree and branch before writing, committing or pushing.

## Evidence by checkpoint

| Engine | Measurement | Finding |
| --- | --- | --- |
| `cac82cf` | [Baseline](../tools/benchmarks/overnight-reader-widths.md) | The Q3 regression was on a resident plan. Reader width alone did not explain it. |
| `137effa` | [Spill probes](../tools/benchmarks/early-spill-selection.md) | The spill filter can reject misses before copying columns. |
| `911d2ad` | [Filtered builds](../tools/benchmarks/narrowing-filtered-builds.md) | Intersecting row selections reduced orders payload copies for Q3 and Q8. |
| `8797020` | [Q8 payload decoding](../tools/benchmarks/selective-join-payloads.md) | Both physical join orders can borrow a completed filter, with scratch reserved for every reader. |
| `52ae93b` | [Q21 pair reader](../tools/benchmarks/parallel-parquet-pairs.md) | At SF 0.1, generation 2 collections dropped from ten to two per action. Startup varied. |
| `52ae93b` | [Q9 join trace](../tools/benchmarks/late-session-join-cpu.md) | Calls 13–24 used more CPU than calls 49–96. The trace separated lookup, replay and output costs. |
| `c7890c3` | [Q9 grouping](../tools/benchmarks/adaptive-text-integer-groups.md) | At SF 0.5, worker allocation fell from 70.23 to 55.71 MiB. Profile CPU rose after five warm calls. |
| `7778792` | [Membership ownership](../tools/benchmarks/membership-prefix-ownership.md) | Fallback now retains the memory charge and closes the cursor even when replay never starts. |
| `56d91a8` | [Q21 filtered counts](../tools/benchmarks/filtered-count-join.md) | The first grouped join avoided 16 runs at SF 0.1. At SF 0.25 the larger prefix still fell back. |
| `c7890c3` | [Q9 through 96 warm actions at SF 0.5](../tools/benchmarks/worker-cpu-at-scale.md) | CPU rose during parts of warm-up. Beyond call 24 both modes reduced elapsed time and CPU in both orders. |
| `56d91a8` | [Changing Q8 selectivity](../tools/benchmarks/changing-selection-density.md) | Warm time fell on sparse starts with dense tails. Allocation increased. Two cold losses exceeded controls. |
| `7778792` | [Q9 decimal output](../tools/benchmarks/decimal-join-output.md) | The trial lowered gather CPU at both scales. Late worker CPU did not consistently beat controls. Keep the existing implementation. |
| `56d91a8` | [Optional Q8 payloads](../tools/benchmarks/optional-payload-levels.md) | A bulk level check helped a regular selection. Prestarted calls 9–24 at SF 0.25 rose from 75.1 to 80.7 ms. Keep the current reader. |
| `0145df5` | [Q21 without row estimates](../tools/benchmarks/unestimated-counts.md) | At SF 0.1 the second grouped join reduced runs from 36 to 20. At SF 0.25 the join still fell back. |
| `fc233f2` | [Q3 date groups](../tools/benchmarks/date-group-runs.md) | The revised check cut worker allocation by 5.4% at SF 0.1 and 1.5% at SF 0.25. First actions varied. |
| `fc233f2` | [Q3 and Q21 together](../tools/benchmarks/date-groups-and-count-joins.md) | Fresh Q21 improved on calls 29–52. First actions on both queries remained variable. |
| `fc233f2` | [Opening and final wheels](../tools/benchmarks/overnight-shift.md) | The bounded warm sum fell 3.4%, serial rose 0.5% and both first-action sums rose. |
| `fc233f2` | [Worker sessions](../tools/benchmarks/overnight-workers.md) | Q8 cut CPU over 24 warm calls at SF 0.25. Q9 used more prestarted CPU on calls 25–48 at SF 0.1. |

The overnight comparison ended at engine `fc233f2`. Keep the [Q3, Q8, Q9 and Q21 changes](../tools/benchmarks/overnight-shift.md#resource-use-on-the-four-target-queries) for lower worker allocation and fewer Q21 spill runs. Fresh Q21 first actions averaged 57 ms longer, with the reverse order within control movement. Prioritize prestarted Q9 CPU on calls 25–48, Q21 launch through first pull and the [remaining latency checks](roadmap.md#current-priorities). Keep a single reference thread and check for failures even at that setting. Keep current execution and memory defaults.

## Work windows

| Elapsed | New York | Work | Decision at the end of the window |
| --- | --- | --- | --- |
| 0:00–0:30 | 20:38–21:08 | Check the branch and resource limits. Build installed Release wheels and run the same-wheel controls. | Confirm reproducible inputs, typed results, CPU placement and headroom before testing changes. |
| 0:30–2:00 | 21:08–22:38 | Reproduce Q3 and separate decoder, predicate, join and scheduling costs. | Retain a measured fix or identify the next distinguishing experiment. Report any remaining slowdown. |
| 2:00–4:00 | 22:38–00:38 | Measure native Q8 selective reads. Prototype integration only if actual decode and total cost justify it. | Choose an evidence-backed path or retain the ordinary scan. |
| 4:00–5:15 | 00:38–01:53 | Separate Q21 process launch, first parse, binding and first execution. | Identify any savings for fresh and prestarted workers independently. |
| 5:15–6:30 | 01:53–03:08 | Measure Q9 late-session CPU, replay, output and runtime effects. | Compare calls 25–48 and 49–96 against the early windows with stable memory and exact output. |
| 6:30–7:15 | 03:08–03:53 | Alternate the final candidate and baseline in the full serial and bounded suites. Start correctness tests earlier if needed. | Repeat individual regressions. Remove speculative changes that fail their acceptance checks. |
| 7:15–8:00 | 03:53–04:38 | Complete verification, publish evidence and hand off. | Push scoped commits to the existing branch, update the draft and roadmap, verify the remote SHA and release scratch space. |

## Experiment design

### Q3 regression

- Repeat Q3, Q7 and Q8 in both query orders, first with two installs of the same wheel and then across revisions on the same four physical cores. Start at SF 0.1 with 32 warm calls and four separate profiles. Recheck at SF 0.25. Keep Q6 as a filter control.
- Record first pull, full materialization, CPU, aggregate and join self time, selected row counts, decoder batches and time, queue wait, GC and compilation. Match plan shape and spill counters. Q3 previously ran without spilling. A change to the spill writer alone cannot explain the timing.
- Vary one factor at a time. Hold four execution lanes fixed while comparing reader widths. Check the order-date and ship-date selections, resident order membership and projected payload gathers. Rule out tiering or background contention before changing reader policy. For any candidate, compare nulls, repeated keys, sliced inputs and date boundaries against the general path.

### Q8 selective decoding

- Use the [observed position distributions](../tools/benchmarks/compact-page-and-width-checks.md#selective-decoding) at SF 0.1 and 0.25. Read the part key first. Compare ordinary Arrow decoding with actual native payload reads at gaps 32 and 256. Include the cost of opening readers, computing positions, seeking, decoding and materializing each selected batch. A smaller covered row count alone is insufficient.
- Preserve row-group order, duplicates, nullable columns, decimal scale and empty selections. Verify exact projected values and row positions, including partial batches and page boundaries. Measure CPU, skipped values, native calls and peak retained buffers.
- Any production path must use an already complete eligible resident membership index with a bounded lifetime. Keep the downstream join for duplicate expansion. Fall back before consuming the source if the key set is incomplete, swapped, spilled or unsupported. Keep deletes, position-sensitive scans, remote streams and unsupported nested columns on their established paths. Cover cancellation, early disposal and quota failure.

The first profiles show why the standalone decoder needs two integration tests. At SF 0.1 the part lookup runs first, with 147 build rows. At SF 0.25 the supplier lookup runs first, and the 360-row part lookup is downstream. Both orders have a separate order-key membership filter. The baseline lineitem scan projects 600,572 and 1,499,579 rows respectively, before the chain narrows them to 282 and 686. The new scan returns 4,485 and 10,856 rows to the chain, with the same 282 and 686 joined rows. Check both physical orders and the ordinary path with runtime filters disabled.

- Trace [join ordering](../src/RePark/Execution/JoinSequence.cs) through [filter activation](../src/RePark/Execution/JoinChainFilter.cs). Distinguish an eligible first probe from a later filter. Avoid changing join order to force eligibility. Keep all other active selections. The standalone benchmark's private key set is only a control.
- Start with a flat local [Parquet scan](../src/RePark/Storage/Parquet/ParquetScan.cs). Check the physical schema and budget before reading. Use the same pinned file for all columns. In the [parallel reader](../src/RePark/Storage/Parquet/ParquetParallelScan.cs) keep each column reader local to its row group, reserve scratch for every live reader and publish results in order. Drain or cancel pending jobs before releasing borrowed membership.
- Check raw decoder calls and skipped positions independently. Include nonselective, empty, all-null and heavily duplicated keys, row groups with no matches, limited read-ahead and cancellation during a skip. Reject a change that needs unbounded key copies or leaves a cached selection narrowed for a later consumer.

### Q21 startup

- Alternate fresh, prestarted and separately instrumented workers. Use the [worker action driver](../tools/benchmarks/tpch_cold_actions.py). Record startup plus parse, repeat parse, time to schema, first pull and first full action. Treat overlapping intervals as cumulative. Capture JIT, GC, CPU and RSS separately.
- Time both distinct-count stages, width selection, append and replay. Compare 8, 28 and 52 warm calls. The prior width improvement saved less than one millisecond. Prioritize larger costs. Require the same results on clustered, late-disordered, nullable and wide inputs. Avoid shifting startup cost to session construction or a hidden warm-up.

### Q9 late-session CPU

- Keep one worker for each session. Compare calls 1–12, 13–24, 25–48 and 49–96. Separate timed actions from profiles. Use process CPU counters for the full action and scoped CPU measurements for build, probe, replay and output. Check runtime compilation and pause deltas in separate sessions.
- Repeat at SF 0.5 for first-action cost and allocation. Check partition fan-out, spill bytes, row limits, duplicate matches, null and oversized UTF-8 payloads, offsets and cancellation. Distinguish idle retained buffers from live tracked state. Preserve late text fallback and replay ownership.

## Operating limits and handoff

Use the [RAM-backed workflow](../tools/benchmarks/ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [measurement criteria](roadmap.md#performance-decisions). Put snapshots, builds, test environments, generated inputs, logs and spill in a private executable tmpfs. Use cached dependencies, the pinned SDK, locked restore, loopback-only tests and the resource supervisor at 250 ms intervals. Reserve 60 GiB of available RAM and 32 GiB free on both tmpfs and the checkout volume. If a floor is crossed, stop the affected work, inspect the cause and reduce concurrency. Never redirect scratch to the SSD. Use no production tables or service credentials.

Use 8,192-row batches, four lanes and readers, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill for bounded checks. Serial controls use one lane and reader with spill disabled. Alternate A B B A and B A A B, verify generated file hashes, schema and full reference output, and inspect every profile for resource release. Report session medians and dispersion. Require both orders to beat the corresponding same-wheel movement for a speed claim. Document individual losses and memory costs even when a total improves.

At each checkpoint record completed work, active jobs, artifact identities, resource minima and the next decision in the private run log. Keep raw reports off GitHub. Keep verified changes in small commits with focused tests. Check all 22 queries in both modes for execution changes and run Release .NET and installed-wheel Python tests. Use Ruff and mypy for any Python edits. Keep the draft on its current base, avoid hosted benchmark dispatches and leave review and merge to the existing process. If the deadline arrives before qualification, identify exactly what remains unverified.
