# Q9 over a reused .NET worker

**The late slowdown is concentrated in the join chain.** Two default runs started near 180 ms of join self time per profile and ended above 530 ms. With dynamic profile-guided optimization (PGO) disabled, the last window measured 159 ms. Turning off tiering entirely measured 183 ms. These are diagnostic re-executions. Use the separate session timings below for end-to-end comparisons.

Keep the current runtime defaults. The PGO comparison is promising for Q9 and Q13, but one baseline-to-itself control shifted by 14.6% over the whole session, and we lack a quiet comparison in both orders for Q5. The controls do not establish which generated method accounts for the difference.

## Reproduce

Use [the installed Release setup and resource supervisor](indexed-left-replay.md#reproduce) on Linux x86-64 with .NET SDK 11.0.100, CPython 3.12, PyArrow 26.0.1, DuckDB 2.0.0 and its matching TPC-H extension. These December 14, 2026 runs used generated SF 0.1 Parquet, one logical CPU, one managed processor, one execution worker, one Parquet reader and one reference thread. All data tests ran with loopback only. Other jobs shared the machine. The supervisor reserved 16 GiB available RAM and 20 GiB free disk.

Set `DOTNET_ROOT` to the directory containing the pinned runtime, `py` to the installed environment's Python, `cpu` to the chosen logical CPU and `out` to a fresh local directory. Run the following from the checkout for one invocation. Give each invocation its own label and report paths.

```bash
label=q9-default-a1
runtime=()
DOTNET_PROCESSOR_COUNT=1 python3 scripts/ci/watch_resources.py \
  --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
  --min-free-disk-bytes 21474836480 --report "$out/$label-resources.json" -- \
  scripts/iceberg/offline.sh env DOTNET_ROOT="$DOTNET_ROOT" "${runtime[@]}" OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 \
  taskset -c "$cpu" "$py" -I tools/benchmarks/tpch.py --queries 9 --scale-factor 0.1 \
  --runs 1 --warm-repeats 30 --phase-timings --execution-parallelism 1 \
  --parquet-parallelism 1 --duckdb-threads 1 --max-memory-bytes 67108864 \
  --max-state-rows 32768 --output "$out/$label.json"
```

Use `runtime=(DOTNET_TieredPGO=0)` or `runtime=(DOTNET_TieredCompilation=0)` for B in separate experiments. Preserve this setting with each invocation's command. The original reports lack tiering settings. The current driver records them and requires `--allow-control dotnet_tiering` for a deliberate change. Run A1–B1–B2–A2 and B1–A1–A2–B2. Compare both A/B pairs plus A1/A2 and B1/B2 with [the comparator](compare-tpch.md). Q13 uses the same tight limits. For Q5 omit both limit arguments to use 256 MiB and 1,000,000 state rows. All allow 1 GiB spill.

Use the [profile command](tpch.md#profile-a-reused-worker) separately for the operator windows. Build identities follow. The two wheels allow inspection of the same query implementation before and after adding the counters.

| Purpose | Sources | Wheel SHA-256 |
| --- | --- | --- |
| Runtime timings and event trace | `5cc2674` | `2fee8bc7d8c555d383a4aaa5284d94bcb0e6d726e20ef2a9de9d30948d719c92` |
| Repeated profiles and isolated method baseline | `75238e6` | `24b513d9a763c75b8741d01dd6dd84b1cd218c12d81e68130c8aabf4f9a8468a` |

## Operator windows

One cold and one warm query preceded 48 profile calls per session. The four sessions ran on the same CPU in the order shown. Each column shows median exclusive `joinChain` time in milliseconds. The last two columns report the sum of scan self times per action and total worker CPU, each as a median over actions 37–48.

| Runtime | 1–12 | 13–24 | 25–36 | 37–48 | Late scans | Late CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 179.54 | 179.48 | 483.10 | 531.74 | 71.46 | 646.38 |
| PGO off | 183.13 | 158.44 | 162.13 | 159.30 | 65.68 | 241.02 |
| Tiering off | 182.99 | 180.52 | 180.62 | 183.00 | 63.87 | 268.92 |
| Default repeat | 180.78 | 198.41 | 510.23 | 544.49 | 69.45 | 666.59 |

The last windows all wrote 10.12 MiB of spill per action, allocated 40.11–40.37 MB per worker action and recorded median GC pauses of 25.03–26.24 ms. Many slow profiles recorded zero compilation time. The PGO-off window counted 943 compiled methods while completing faster than the defaults, which counted 456 and 373. A method count alone cannot explain a latency change.

For a separate diagnostic run, an unshipped .NET startup hook recorded runtime method and tiering events, and the driver sampled each worker thread's Linux scheduling counters at action boundaries. On actions 11–20 the median duration was 580 ms. Mean worker CPU was 534 ms per action, including 12 ms on the tiered compilation thread. Most CPU was on two thread pool threads. During that window the trace included `JoinProbeOutput.AppendCore`, `RetainedSize.Value`, reservation and probe methods. Events can arrive in batches and tracing adds overhead. This localizes the investigation without isolating a specific instruction or code generation decision.

## Uninstrumented session comparisons

Each cell gives ABBA then BAAB. Whole-session time is the median of the two sums per side, each containing one cold and 30 warm actions. Cold execution includes startup. A positive percentage means slower. The screen required less than 10% activity on the sibling hardware thread throughout each invocation, averaged over that invocation.

| Query and setting | Cold ms, A → B | Session seconds, A → B | Session change |
| --- | --- | --- | --- |
| Q9 unchanged | 441 → 566 / 435 → 437 | 11.86 → 13.59 / 11.41 → 11.59 | +14.6% / +1.6% |
| Q9 tiering off | 523 → 500 / 439 → 535 | 13.08 → 8.55 / 10.46 → 8.09 | −34.6% / −22.6% |
| Q9 PGO off, repeat | 594 → 486 / 465 → 445 | 11.92 → 8.01 / 10.63 → 8.09 | −32.8% / −23.9% |
| Q13 tiering off | 444 → 487 / 462 → 409 | 8.26 → 7.22 / 9.37 → 7.19 | −12.6% / −23.2% |
| Q13 PGO off | 502 → 397 / 358 → 373 | 7.87 → 6.53 / 9.05 → 6.54 | −17.1% / −27.7% |
| Q5 tiering off | 363 → 419 / 412 → 310 | 3.31 → 3.43 / 3.32 → 3.13 | +3.7% / −6.0% |
| Q5 PGO off | excluded / 270 → 305 | excluded / 3.03 → 3.07 | excluded / +1.5% |

One Q5 tiering-off pair regressed 11.2%. Three of the four Q5 PGO comparisons exceeded the sibling limit (11.5–20.4% activity). The first Q9 PGO order overlapped another diagnostic on the same CPU. The table uses both orders of the repeat on a separate CPU. The initial pair of orders measured −22.0% and −30.1%. In the repeat, all four individual paired session totals improved, ranging from 18.9% to 35.4%. The control ran separately on another CPU.

For the Q9 PGO repeat, warm first-pull medians went from 317.56 to 248.59 ms and 274.36 to 249.98 ms. Conversion after Arrow stayed within 0.39–0.42 ms. Worker profiles allocated 40.25–40.37 MB with 14.80–17.07 ms GC pause. Sampled process-tree peak RSS was 556–561 MiB, tracked peak memory was 3.55–3.56 MiB and spill written was 10.12 MiB. All reports matched typed answers, input hashes and limits. Tracked memory and spill returned to zero.

## Local method experiments

We built three isolated versions of `75238e6` using the same locked Release build. Each applied `[MethodImpl(MethodImplOptions.AggressiveOptimization)]` to one or both of [RetainedSize.Value](../../src/QEngine/Arrow/RetainedSize.cs) and [JoinProbeOutput.AppendCore](../../src/QEngine/Operators/Joins/JoinProbe.cs). These methods appeared during the slowdown and run for individual matches or columns. No calculation, quota or join decision changed. Both profile runs for each build used the default runtime and 48 profiles. Here are the final 12 actions' median join self times.

| Method | First run ms | Second run ms | Experimental wheel SHA-256 |
| --- | ---: | ---: | --- |
| Value | 164.82 | 316.46 | `81f8c70027014874046a4b67f4e30b764109c92aad2f725574a136fdfc859fbe` |
| AppendCore | 170.18 | 534.43 | `ca5aa52e64db487edfe1bb4d24bb70c02889c4b4efa78ffa25208e0ddebb9987` |
| Both | 217.01 | 403.91 | `615b3ccac0ce68767682ed167b5c125ddb4a925c2546439905087e093abc19c0` |

Each variant still exhibited substantial late CPU growth in at least one run. A separate timing pass used the timing command above with 30 warm actions, a different pinned CPU per comparison, and the unmodified `75238e6` wheel on side A. The unchanged control used this wheel on both sides.

The warm change compares the median of 60 warm actions per side. Each session change includes the cold action. All eight comparisons passed the sibling activity check.

| B | Warm change ABBA / BAAB | Session change ABBA / BAAB | Largest individual session regression |
| --- | ---: | ---: | ---: |
| Unchanged | −3.9% / +35.6% | +1.7% / +6.8% | +15.4% |
| Value | −14.3% / −1.9% | −2.9% / −3.8% | +6.1% |
| AppendCore | +3.0% / −5.4% | +10.1% / +7.8% | +12.9% |
| Both | −3.1% / −25.6% | −3.2% / −21.3% | +16.6% |

Keep both methods unchanged. Even with the same wheel on both sides, the warm median moved by 35.6% in one order. The combined change saved 21.3% across sessions in that order, yet one session in the other order took 16.6% longer. Across these comparisons the worker allocated 40.19–40.38 MB per profile and sampled process-tree peak RSS was 554–560 MiB. Next, interleave unchanged runs on the same CPU and compare generated code for the join methods that change as the worker slows down.

## Generated code and same-CPU controls

A second investigation used the installed `75238e6` wheel above throughout. The objective was to identify changes in the code that executes per row and to compare dynamic PGO against a control on the same logical CPU. Keep the current defaults. No CPU yielded both orders of a Q9 runtime comparison and both unchanged controls below the sibling activity threshold.

### Inspect the compiled methods

Use the [48-profile invocation](tpch.md#profile-a-reused-worker) with the environment below passed **inside** the loopback launcher. Give the assembly file a unique path per invocation. Run default, PGO off, default, PGO off on the same CPU. Compare each result to a verified profile report. Read the method, tier, helper calls and total code size from the JIT listing. The assembly includes machine-specific addresses and stays local.

```bash
runtime=(
  DOTNET_JitDisasm='*JoinProbeOutput:* *RetainedSize:* *JoinIndex:* *:ProbeSpilledJoin *:ProbeResidentJoin *:Reserve'
  DOTNET_JitDisasmAssemblies=QEngine
  DOTNET_JitStdOutFile="$out/$label.asm"
)
# For the PGO-off runs also set the following.
runtime+=(DOTNET_TieredPGO=0)
```

The table counts static call sites to the runtime's `COUNTPROFILE32`, `CLASSPROFILE32` and `DELEGATEPROFILE32` helpers in the instrumented Tier 1 listings. The two default runs had the same site counts. The plain Tier 1 versions shown contained zero such sites. Code sizes are bytes on Linux x86-64. A missing listing means that method and tier was absent from the capture.

| Method | Count / class / delegate sites | Instrumented bytes, two defaults | Later Tier 1 bytes, two defaults | Tier 1 bytes, PGO off |
| --- | ---: | ---: | ---: | ---: |
| `RetainedSize.Value` | 18 / 13 / 0 | 1,263 / 1,263 | 1,104 / 1,149 | 762 |
| `RetainedSize.Row(RecordBatch, int)` | 4 / 0 / 0 | 200 / 200 | 129 / 129 | 129 |
| `JoinProbeOutput.AppendCore` | 43 / 0 / 0 | 1,991 / 2,021 | 1,187 / missing | 1,184 |
| `ResourceAccount.Reserve` | 24 / 0 / 1 | 1,057 / 1,057 | missing / missing | 597 |

The default runs showed a temporary spike in the middle of the session. Earlier captures without assembly output had [slowed through the last window](#operator-windows). The following medians are exclusive join time in milliseconds. Sibling activity was 6.8%, 0.9% and 1.3% respectively. The second PGO-off capture had 99.1% sibling activity and is excluded from timing.

| Run | 1–12 | 13–24 | 25–36 | 37–48 |
| --- | ---: | ---: | ---: | ---: |
| Default | 172.87 | 401.12 | 201.89 | 214.16 |
| PGO off | 173.40 | 169.63 | 151.25 | 151.20 |
| Default repeat | 168.70 | 335.61 | 156.27 | 159.27 |

Static call sites do not tell us how many probes executed or which version ran during a particular action. In the second default run the join recovered without a later `AppendCore` listing. Attribute samples to native code ranges during the spike before changing any method.

### Repeat with the same logical CPU

Use the [31-action command](#reproduce) without disassembly, one CPU for each complete sequence. Run unchanged ABBA, PGO-off ABBA, PGO-off BAAB, unchanged BAAB. Repeat for Q9, Q5 and Q13. A second CPU repeated Q9 and Q5. Both CPUs were shared. All 20 groups matched answers, inputs, limits and cleanup across four invocations each. Sixteen groups reached 10.1–60.2% sibling activity in at least one invocation. The four remaining groups follow.

| CPU and query | Comparison | Session seconds A → B | Change | Individual session changes |
| --- | --- | ---: | ---: | ---: |
| First, Q9 | PGO off BAAB | 11.25 → 7.83 | −30.4% | −34.4%, −25.9% |
| Second, Q9 | Unchanged BAAB | 9.41 → 10.82 | +15.0% | +7.7%, +22.2% |
| Second, Q5 | Unchanged ABBA | 2.94 → 3.01 | +2.4% | +0.1%, +4.8% |
| Second, Q5 | Unchanged BAAB | 2.99 → 2.98 | −0.2% | −1.7%, +1.3% |

For the surviving Q9 PGO comparison, the cold median changed from 437 to 407 ms. Warm elapsed fell 7.6% and first pull fell 7.7%. Allocation was 40.30 and 40.23 MB per profile, with sampled process-tree peaks of 560 and 559 MiB. The unchanged Q9 run was on a different CPU. The two Q5 PGO groups on that second CPU narrowly exceeded the limit at 10.2% and 10.1%. A complete comparison still needs a quiet host.

## Sample the executing code

On December 14, 2026 we sampled Q9 in a separate local experiment. Each installed `1918095` worker ran one cold and 48 warm actions with the [same tight limits](#reproduce). The wheel SHA-256 was `65ee23db19898054668ea281030e0a304c872cc9168bf225c5be61973d762132`. These sessions use normal execution with a sampling hook. They are separate from both operator profiles and uninstrumented timings.

A local Linux x86-64 startup hook sampled the current instruction pointer every 2 ms of process CPU time. We recorded monotonic timestamps around each Python action and matched samples to the same worker's JIT method ranges from `DOTNET_PerfMapEnabled=3`. We excluded ambiguous ranges, including reused addresses, from method attribution. The unmapped column includes samples outside recognized JIT methods. The hook, process maps and raw addresses stayed local. Sampling a multithreaded process this way can bias which thread receives a tick.

The sequence was default, PGO off twice, default twice, PGO off. Two of six runs passed the sibling activity check. The last five columns count samples during warm actions 37–48. The method columns identify where a sample landed. They cannot identify every caller of a shared runtime helper.

| Runtime | Warm 1–12 median ms | Warm 37–48 median ms | Total | Unmapped | Instrumented tier | `IsInstanceOfClass` | `RetainedSize.Value` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 259.4 | 464.5 | 2,865 | 2,179 | 334 | 286 | 57 |
| PGO off | 261.8 | 224.4 | 1,398 | 855 | 0 | 131 | 50 |

The runtime's `CastHelpers.IsInstanceOfClass` accounted for about 10% of late samples in both runs. The 334 samples in instrumented methods overlap some method counts. More than half of each run's samples lack a method attribution. The observations support investigating repeated type checks, but do not establish a single cause of the slowdown.

### Exact array types

An isolated build tested the [per-value size calculation](../../src/QEngine/Arrow/RetainedSize.cs). Immediately after the existing null check, it compared the concrete array type to `Int64Array`, `Int32Array`, `DoubleArray` and `Date32Array` for the existing 24-byte charge, and `Decimal128Array` for the existing 32-byte charge. All other values used the original logic. The experimental wheel SHA-256 was `a69f3c4662cf5d059a90c4a7c9a95a54eec34093dc693caf222cba348997594c`.

A second sampled sequence used baseline, candidate, candidate, baseline. The two candidate runs recorded 49 and 22 late samples in the class check helper versus 101 and 231 in the baseline runs. All four exceeded the sibling activity limit at 21.7–48.4%. They cannot establish a performance gain.

For uninstrumented comparisons we used the [interleaved sequence](#repeat-with-the-same-logical-cpu) for Q9, Q13 and Q5 on separate logical CPUs, substituting the experimental wheel for the PGO-off setting. The following observations are **excluded from speed decisions**. All 12 groups exceeded the 10% sibling activity cutoff, including the unchanged controls (12.1–99.8%). Each cell gives ABBA then BAAB. A positive change means slower.

| Query | Sibling activity | Warm median change | Whole-session change | Largest individual session regression |
| --- | --- | --- | --- | ---: |
| Q9 | 67.7% / 87.6% | −13.5% / −7.7% | −4.5% / −7.8% | +25.3% |
| Q13 | 29.0% / 61.0% | +33.8% / −2.5% | +6.2% / +9.6% | +36.0% |
| Q5 | 63.9% / 94.8% | +31.5% / +25.7% | +5.8% / −1.4% | +35.5% |

The comparator verified answers, inputs, limits and released resources. For Q9, allocations were 40.20–40.37 MB per profile, tracked peaks were 3.54–3.59 MiB and writes were about 10.12 MiB. Neither execution order showed consistent individual session gains. Keep the original size calculation. Improve coverage of precompiled methods and native runtime helpers, measure caller context and repeat on a quieter core before reconsidering this approach.

### Where the unmapped Q9 samples landed

A follow-up used the Linux wheel built from `6578381`, SHA-256 `37049eb7c5d5d550cac25fade33c507735163210bcbaccd3f559b0ba95c83036`. We repeated the [48-action sampling procedure](#sample-the-executing-code) on a single logical CPU in default, PGO off, PGO off, default order. Each invocation ran Q9 over freshly generated SF 0.1 input with one worker, one reader, 64 MiB and a 32,768-row state limit. The only runtime treatment was `DOTNET_TieredPGO=0` in the two middle sessions. All four sessions passed the strict comparison against the earlier default results.

The local hook recorded the worker's executable file mappings at startup and exit. We first assigned unique JIT method ranges and reported stub ranges, then matched remaining samples to the same file and offset in both maps. For the single-file CLI we counted only offsets inside its executable ELF load segment as native host code. We kept other bundled code separate. Two adjacent 4 KiB pages in that segment stood out in the first default session. We held that pair fixed for the remaining sessions. All address data stayed local.

| Session | Sibling busy | Warm 1–12 median ms | Warm 37–48 median ms | Late samples | Late native host | Late on those two pages |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default 1 | 0.53% | 252.3 | 360.5 | 2,261 | 1,107 | 915 (40.5%) |
| PGO off 1 | 0.22% | 243.9 | 211.0 | 1,434 | 311 | 0 (0.0%) |
| PGO off 2 | 0.50% | 243.5 | 209.6 | 1,427 | 289 | 0 (0.0%) |
| Default 2 | 0.47% | 257.5 | 303.0 | 1,953 | 862 | 569 (29.1%) |

The pair received no samples in actions 1–12 in any session. In actions 13–24 it accounted for 40.9% and 48.4% of default samples. Across all 96 warm actions with PGO disabled it received zero. In the first default run the two pages alone accounted for 915 of 2,261 samples in the final window. This narrows the search for the slowdown to native host work associated with tiered profiling. The stripped executable and instruction samples do not identify a particular runtime function or its managed callers.

Keep the runtime defaults. The next experiment should distinguish instrumented call sites with caller attribution, then test a targeted reduction in repeated work against matched controls without sampling. The numbers above include the sampling overhead and cannot establish a release speedup.

### Separate count and class instrumentation

We kept tiered PGO enabled and changed one process-local JIT setting at a time on the same installed `6578381` wheel. We combined the [filtered JIT listing](#inspect-the-compiled-methods) with the [native host sampling procedure](#where-the-unmapped-q9-samples-landed). Each row represents a new worker with one cold and 48 warm Q9 actions. We passed each override as `DOTNET_Jit<setting>=0` inside the isolated worker environment. For example, the `ProfileCasts` session used `DOTNET_JitProfileCasts=0`. The default rows used no override. These experiments describe this runtime build only. The settings are outside the engine configuration.

The rows give execution order within each sequence. We pinned each sequence to a different logical CPU. The method columns count static calls to the runtime's count and class profiling helpers in the instrumented Tier 1 listing. The last column counts samples on the two previously identified host pages across **all 48 warm actions**. These samples include work outside the two methods.

| Sequence | Setting | Sibling busy | `RetainedSize.Value` count / class | `AppendCore` count | Two pages / total |
| --- | --- | ---: | ---: | ---: | ---: |
| A | Default | 11.4% | 18 / 13 | 43 | 2,304 / 8,524 (27.0%) |
| A | ProfileCasts | 41.1% | 18 / 8 | 43 | 2,446 / 9,522 (25.7%) |
| A | EdgeProfiling | 20.1% | 38 / 13 | 80 | 8,696 / 16,150 (53.8%) |
| A | ClassProfiling | 36.7% | 21 / 0 | 43 | 1,561 / 7,820 (20.0%) |
| A | Default | 29.6% | 18 / 13 | 43 | 3,624 / 11,246 (32.2%) |
| B | ScalableProfiling | 11.8% | 0 / 13 | 0 | 528 / 6,975 (7.6%) |
| B | Default | 55.2% | 18 / 13 | 43 | 4,380 / 12,215 (35.9%) |
| B | ClassProfiling | 84.0% | 21 / 0 | 43 | 1,257 / 9,158 (13.7%) |
| B | EdgeProfiling | 40.5% | 38 / 13 | 80 | 6,722 / 14,779 (45.5%) |
| B | ProfileCasts | 1.6% | 18 / 8 | 43 | 2,043 / 8,055 (25.4%) |
| B | Default | 1.9% | 18 / 13 | 43 | 2,239 / 8,282 (27.0%) |
| B | ScalableProfiling | 50.8% | 0 / 13 | 0 | 884 / 8,839 (10.0%) |

All twelve sessions passed the strict result comparison. The `ProfileCasts` setting reduced the number of class sites in `Value` from 13 to eight. Removing class instrumentation entirely also changed the count sites in that method. `EdgeProfiling` increased count sites in both methods, and `ScalableProfiling` removed the calls to count helpers in both listings while leaving 13 class sites in `Value`.

The two pages still received samples with each individual override. This experiment cannot identify a unique caller or assign a cost to one helper. The sibling activity screen excluded 10 of 12 sessions, leaving no complete sequence for comparing timings. The observations do not justify a runtime change. Investigate ways to compute fewer per-row charges, then compare without instrumentation on quiet cores. The earlier [fixed-row experiments](join-memory-limits.md) show why timing controls matter even when repeated work decreases.

### Which methods called the profiling helpers

Two short ranges account for most of the samples in those pages. We used the executable segment in `readelf -lW` to translate file offsets to linked addresses. In the same installed CLI, `readelf -wF` showed two nonoverlapping frame description entries covering the most sampled instruction in each page. We kept the 118-byte and 130-byte ranges fixed across sessions. The table reclassifies all 48 warm actions per worker from the two studies above. The three middle columns sum to the previously observed page counts.

| Setting | Workers | 118 bytes | 130 bytes | Rest of both pages | All warm samples |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial default | 2 | 1,996 | 4,688 | 6 | 18,908 |
| PGO off | 2 | 0 | 0 | 0 | 11,468 |
| Default with JIT listing | 4 | 3,863 | 8,589 | 95 | 40,267 |
| ProfileCasts off | 2 | 562 | 3,892 | 35 | 17,577 |
| EdgeProfiling off | 2 | 2,316 | 12,983 | 119 | 30,929 |
| ClassProfiling off | 2 | 0 | 2,781 | 37 | 16,978 |
| ScalableProfiling off | 2 | 1,411 | 0 | 1 | 15,814 |

To check the callers we repeated the same SF 0.1 workload on one logical CPU with the same wheel. We kept the 2 ms process CPU timer and added `DOTNET_JitDisasmWithCodeBytes=1` to the filtered JIT listing. When the interrupt landed in either range, the local sampling hook used that instruction's unwind rule to recover one return address from the interrupted thread. We matched the instruction before the return to a unique JIT method range, excluding stubs. We checked that every sample in the two ranges during a warm action had a corresponding caller record.

For `RetainedSize.Value`, both overloads of `RetainedSize.Row` and `JoinProbeOutput.AppendCore`, we additionally matched method size and tier, reconstructed the end of each call from the emitted bytes and verified the offsets against the JIT's basic block boundaries. For samples in the 118-byte range, every return to these methods followed a call labeled `CORINFO_HELP_CLASSPROFILE32`. For the 130-byte range the label was always `CORINFO_HELP_COUNTPROFILE32`. The columns under each range show subsets of that range's samples. The runtime class check is identified by the method map alone.

| Setting | Sibling busy | All warm samples | 118 bytes | From `Value` | 130 bytes | From `Value` or `Row` | From `AppendCore` | From `IsInstanceOfClass` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default 1 | 3.91% | 11,370 | 1,544 | 1,302 | 3,322 | 439 | 110 | 1,450 |
| ClassProfiling off | 2.91% | 8,090 | 0 | 0 | 1,998 | 302 | 85 | 111 |
| ScalableProfiling off | 2.40% | 7,264 | 936 | 742 | 0 | 0 | 0 | 0 |
| Default 2 | 1.38% | 9,998 | 1,168 | 893 | 2,533 | 380 | 87 | 670 |

All four workers passed the strict result comparison. All 11,501 samples in these ranges had an unambiguous caller mapping. Of those, 4,340 returned to the three engine methods checked against the listing. Every sampled return to `Row` was in the record batch overload.

In the two default workers, [retained size accounting](../../src/QEngine/Arrow/RetainedSize.cs) accounted for 2,195 of 2,712 class profiling samples in the short range (80.9%). It accounted for another 819 samples in the count range. Combined, these calls represent 14.1% of all 21,368 warm samples. The runtime's `IsInstanceOfClass` contributed 2,120 of 5,855 count samples (36.2%). We cannot attribute those to a specific engine operation from the immediate caller alone.

These observations identify work to reduce. Sampling and the JIT listing change the workload. No elapsed-time gain follows from the sample percentages.

### Profiling the mixed-row prototype

We applied the same caller checks to the [baseline and candidate wheels](join-memory-limits.md#mixed-probe-rows-on-december-14-2026) in that study. We checked the installed hosts against their wheels and verified identical native executable segments and unwind tables across both builds and the earlier profiling build. We kept the runtime defaults, added `*ProbeRowSize:*` to the JIT filter and used the same generated SF 0.1 Q9, memory and spill limits and 48 warm actions per worker. Each order ran on a different logical CPU. A is the baseline and B is the prototype.

The sizing columns count samples in the two profiling ranges by immediate caller. They cover all sampled calls from these methods, including other operators that share the sizing code. The prototype's setup and loop include the size plan constructor, the check for fixed-size columns and the calculation over varying columns. The last column shows how the sum of those three columns changed over four consecutive groups of twelve actions. The count helper called by `IsInstanceOfClass` is shown separately.

| Order | Build | Sibling busy | All samples | `Value` | `Row` | Setup and loop | Class check | Sizing by group |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| ABBA | A1 | 35.09% | 10,903 | 347 | 234 | 0 | 290 | 0 / 414 / 72 / 95 |
| ABBA | B1 | 35.71% | 8,969 | 221 | 87 | 31 | 147 | 217 / 64 / 32 / 26 |
| ABBA | B2 | 31.15% | 9,155 | 471 | 41 | 18 | 405 | 0 / 19 / 276 / 235 |
| ABBA | A2 | 35.29% | 8,306 | 257 | 104 | 0 | 155 | 179 / 182 / 0 / 0 |
| BAAB | B1 | 14.56% | 7,804 | 438 | 45 | 18 | 475 | 0 / 0 / 234 / 267 |
| BAAB | A1 | 3.86% | 11,241 | 1,271 | 197 | 0 | 1,235 | 0 / 198 / 621 / 649 |
| BAAB | A2 | 6.69% | 9,816 | 922 | 219 | 0 | 541 | 0 / 572 / 531 / 38 |
| BAAB | B2 | 4.66% | 7,062 | 259 | 58 | 15 | 302 | 0 / 152 / 148 / 32 |

All eight comparisons passed, including typed results, inputs and resource checks. All 22,744 samples in the selected ranges mapped to a unique caller. The listings verified 6,116 return positions counting repeat samples, including 863 from `AppendCore`.

Sizing contributed 3,551 of 40,266 baseline samples (8.82%) and 1,702 of 32,990 candidate samples (5.16%). The first order was nearly even at 942 versus 869, with B2 above A2. The second order accounted for most of the difference at 2,609 versus 833. The class check also moved in opposite directions across orders. The first order recorded 445 versus 552 samples and the second 1,776 versus 777.

The earlier 91.90% reduction counted direct calls from the probe buffer. It does not predict how long other callers spend in instrumented code. Five workers exceeded the sibling activity limit and neither order qualified for timing. Keep the simpler implementation. The [next experiment](#sizing-rows-during-partition-spill-and-probe-output) separates partition staging from output selection.

### Sizing rows during partition spill and probe output

**Q9 also sizes wide rows while writing spill partitions.** A diagnostic build recorded the calling member and line number of each [Arrow row estimate](../../src/QEngine/Arrow/RetainedSize.cs). We counted columns that pass the existing fixed-size test, including the check for zero nulls. The counts cover one cold run, one warm run and a separate profile of each generated SF 0.1 input. We used [one worker and one reader](#reproduce), 64 MiB and 32,768 state rows for Q9 and Q13 and default limits for Q5 and Q1.

- Q9 selected 482,400 rows in `JoinProbeOutput.AppendCore`. Of 3,666,240 column charges, 3,376,800 were constant. [Partition staging](../../src/QEngine/Operators/Joins/JoinPartitions.cs) accounted for another 192,960 rows in `StageArrow`. Each contained one variable text column. The other 1,447,200 charges were constant. Outside these two sites, the sort made 525 row estimates and the fixed-size check made 87.
- Q13 used fixed-width columns throughout the observed join calls. It made 444,954 estimates in `Capture` and 98,307 in `Stage`. Q5 made only 3,018 estimates in `Stage`. We left both methods unchanged. Q1 made 12 estimates in the sort and used neither modified site.

We extended the [mixed probe experiment](join-memory-limits.md#mixed-probe-rows-on-december-14-2026) to `StageArrow`. The original shortcut for an entirely fixed batch still runs first. When that fails, the first accepted row initializes a mask for that batch. Each accepted row still pays its full charge before selection growth. Batches wider than 64 columns retain the general calculation when the fixed shortcut fails. The mask holds no references to input arrays.

The installed baseline used runtime revision `a10f31c`. The experimental builds used `7d46d53`, which added documentation. All four Linux wheels used the same .NET 11.0.100 SDK and CPython 3.12 environment.

| Wheel | SHA-256 |
| --- | --- |
| Baseline | `346858f7d517f407d1f449c049fbd4587a345c711da9b4c2b941b42d3ad08de4` |
| Caller counts | `e78f46f1fd3bf2cddd6358c1c29393dc416037cb5c43d5f6a7a1b9e2bd9e23e9` |
| Combined prototype | `f9cbe1a47e4309ef871a84a3d99700f6fdce326c7d0c246b354609ced39241c4` |
| Combined charge checks | `2a3ded05749d5e2f658a867c2c8084af26494f3a7a0d121acf192e0b47c2ca0d` |

The diagnostic prototype recomputed the general charge at every affected position and stopped on a mismatch. Counts below include the one-time fixed contributions and each invocation of `RetainedSize.Value` directly from the two calculations. They exclude recursive calls, diagnostic work and staging that already used the fixed shortcut. A zero in the staging column means no rows reached the new staging calculation.

| Query | SF | Probe rows | Staged rows | Original calls | Prototype probe calls | Prototype staging calls | Calls saved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 0.1 | 482,400 | 192,960 | 5,306,400 | 297,120 | 193,365 | 90.76% |
| Q9 | 0.25 | 1,194,480 | 477,792 | 13,139,280 | 739,320 | 478,737 | 90.73% |
| Q13 | 0.1 | 459,954 | 0 | 459,954 | 48 | 0 | 99.99% |
| Q5 | 0.1 | 229,971 | 0 | 1,328,172 | 65,877 | 0 | 95.04% |

All 3,037,557 row charges matched. At SF 0.1, staging alone avoided 1,446,795 direct calls on Q9. The setup count varied slightly across processes because selection boundaries can move. All five workloads matched their typed results, query controls and spill run counts across the baseline, prototype and charge checks. The isolated Release build passed 533 tests covering joins, skew, spill, limits, cancellation, wide and sliced arrays, nested fields, decimals and nulls.

Across the three builds, Q9 at SF 0.1 used 3.55–3.60 MiB of tracked state at peak and 6.92–7.33 MiB of live spill. It wrote 10.12 MiB in 32 runs. At SF 0.25 it used 5.14–5.19 MiB at peak and 18.05–18.08 MiB of live spill. It wrote 25.29 MiB in 48 runs. These ranges include the diagnostic build.

In the first four five-second samples, no physical core had both hardware threads below 5% busy throughout. The lowest peak was 13.9%. We deferred timings until the load fell.

### Repeating the combined prototype on two cores

We reran the [session command](#reproduce) with the baseline (A) and combined prototype (B) identified above, leaving runtime settings at their defaults. Each physical core first passed four five-second samples with both hardware threads below 5% busy. The sibling column is the highest invocation average in each group. We excluded groups at or above 10%. The two comparisons on a core ran between unchanged A/A controls, in the order below.

Each invocation used generated SF 0.1 inputs and a new worker. The warm column compares medians over 60 actions per side. The session column compares the median of two sums per side, each including startup, one cold and 30 warm actions. Pair changes compare the individual invocation medians. Negative means faster.

| CPU | Builds and order | Sibling busy | Warm ms | Change | Session seconds | Change | Warm pair changes |
| ---: | --- | ---: | --- | ---: | --- | ---: | --- |
| 14 | A/A ABBA | 2.3% | 267.68 → 256.28 | -4.3% | 10.60 → 10.46 | -1.4% | -4.1% / +13.9% |
| 14 | A/B ABBA | 2.7% | 265.41 → 208.36 | -21.5% | 10.36 → 7.07 | -31.8% | -26.9% / -22.8% |
| 14 | A/B BAAB | 2.4% | 266.81 → 214.41 | -19.6% | 11.07 → 7.65 | -30.9% | -6.5% / -44.8% |
| 14 | A/A BAAB | 2.8% | 249.80 → 249.11 | -0.3% | 11.32 → 10.42 | -8.0% | -0.6% / -9.3% |
| 19 | A/A ABBA | 3.1% | 276.22 → 260.58 | -5.7% | 10.37 → 10.44 | +0.7% | +14.8% / -22.8% |
| 19 | A/B ABBA (excluded) | 50.5% | 411.87 → 203.66 | -50.6% | 14.44 → 7.33 | -49.3% | -52.7% / -32.1% |
| 19 | A/B BAAB | 1.8% | 263.31 → 194.57 | -26.1% | 10.76 → 7.02 | -34.8% | -24.9% / -27.1% |
| 19 | A/A BAAB | 1.0% | 297.99 → 283.38 | -4.9% | 11.65 → 10.68 | -8.3% | +11.0% / -6.4% |

**On CPU 14, both orders beat the corresponding control variation.** First pull fell from 265–266 ms to 208–214 ms and Python conversion stayed at 0.36–0.37 ms. Cold time fell from 417 to 384 ms in ABBA and from 420 to 359 ms in BAAB. Each of the four sessions saved 26.8–35.2% against its paired baseline. Late slowdown persisted. The candidate’s last five warm actions had medians of 300 and 318 ms across the two orders, up from 197 and 196 ms for the first five.

CPU 19 reproduced the gain in BAAB. The sibling was 50.5% busy during the first baseline invocation in ABBA, invalidating that order. Keep the prototype separate until both orders repeat on another core. Then check SF 0.25, short sessions, Q5 and Q13 and the full suite before changing the engine.

All 32 invocations returned the same 175 typed rows with matching column names and input checks. Each separate profile ended with zero tracked memory and spill and wrote 10.12 MiB in 32 runs. The following ranges include unchanged controls and the excluded timing group. Sizes are MiB. Allocation covers the managed worker during the profile. Worker peak covers its lifetime. Sampled tree RSS includes the reference engine and input preparation.

| Build | Workers | Peak state | Peak live spill | Worker peak | Tree RSS | Allocated | GC pause ms | Gen 2 collections |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| A | 24 | 3.54–3.65 | 6.92–7.33 | 134.16–150.91 | 559.57–562.42 | 38.27–38.56 | 12.96–18.10 | 15–16 |
| B | 8 | 3.54–3.58 | 6.92–7.33 | 134.00–150.08 | 550.35–562.16 | 38.30–38.47 | 12.94–16.29 | 15–16 |

A further repeat on CPU 20 met the initial load screen, then exceeded the sibling limit in all four groups. Sibling activity reached 26.8% in the first control, 14.1% and 21.5% in the prototype comparisons and 59.0% in the final control. We excluded all four timings. These 16 additional workers matched the same typed results, 32 spill runs and zero remaining state. They allocated 38.26–38.54 MiB per profile and reached 127.3–149.4 MiB of worker memory. Keep the existing join implementation while checking larger inputs and the memory cost on other queries.

### Short Q9 sessions at SF 0.1

**The combined sizing prototype cut warm time by 18.2–20.5% and four-action time by 13.1–16.0%.** Both orders beat their unchanged controls. The first pull accounted for almost all the change. This supports the short-session case at SF 0.1. It leaves the [larger input](#combined-sizing-at-sf-025) and the [second long-session comparison](#repeating-the-combined-prototype-on-two-cores) open.

For this December 15 run use the [same baseline and combined wheels](#sizing-rows-during-partition-spill-and-probe-output), driver `60e6582` and the [session command](#reproduce) with `--warm-repeats 3 --memory-phases`. Keep one worker, one reader, 64 MiB, 32,768 state rows and one DuckDB thread. CPU 1 and its sibling peaked at 1.8% busy over the four initial five-second samples. We sampled the process tree every 0.1 seconds. Each of the 16 fresh processes ran one cold and three warm actions followed by a separate profile. Times are medians in milliseconds over six warm actions or two cold actions per side. Session medians use the two process totals for the four timed actions. Changes in the last column compare individual process warm medians.

| Builds and order | Peak sibling activity | Cold A → B | Warm A → B | Warm first pull A → B | Session A → B | Warm pair changes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A ABBA | 2.90% | 437.57 → 436.84 | 252.97 → 256.25 | 252.32 → 255.62 | 1,195 → 1,205 | +0.83%, +1.77% |
| A/B ABBA | 9.02% | 410.94 → 396.92 | 243.78 → 199.46 | 243.20 → 198.77 | 1,143 → 994 | −19.44%, −18.42% |
| A/B BAAB | 2.88% | 419.90 → 384.94 | 246.58 → 196.08 | 245.94 → 195.48 | 1,161 → 974 | −20.18%, −21.25% |
| A/A BAAB | 2.87% | 419.68 → 418.73 | 250.25 → 250.31 | 249.60 → 249.63 | 1,174 → 1,171 | +1.42%, +0.37% |

All four paired sessions improved by 12.33–17.91%. Same-build warm medians differed by at most 2.37%. Median warm Python conversion rose from 0.32 to 0.34 ms in both comparisons. All 175 typed rows matched and each profile wrote 10.12 MiB in 32 runs, with zero tracked state and spill remaining.

Across 12 baseline and four prototype workers, managed allocation ranged from 38.25–38.55 and 38.36–38.50 MiB. Total GC pauses ranged from 12.59–18.16 and 12.53–13.32 ms per profile. Tracked peak state stayed below 3.63 MiB and live spill below 7.33 MiB. Median worker peaks were 134.77 and 135.77 MiB. Generation set every tree peak. Median tree peaks during QEngine calls were 364.85 and 365.91 MiB.

### Combined sizing at SF 0.25

**Keep the general implementation.** All four timing groups exceeded the 10% sibling activity limit. Even on identical wheels the warm median moved by 18.0% in the first control. The second ABBA prototype pair took 12.2% longer warm and 6.4% longer across the session.

Repeat the [two-core experiment](#repeating-the-combined-prototype-on-two-cores) on CPU 28 at `--scale-factor 0.25` with the [same A and B wheels](#sizing-rows-during-partition-spill-and-probe-output) and benchmark driver at `20c516d`. Peak activity across both threads in the four five-second samples before the run was 4.6%. Each session sums one cold and 30 warm actions. The excluded timings show why we need isolated capacity.

| CPU | Builds and order | Sibling busy | Warm ms | Change | Session seconds | Change | Warm pair changes |
| ---: | --- | ---: | --- | ---: | --- | ---: | --- |
| 28 | A/A ABBA | 29.6% | 986.20 → 1,163.91 | +18.0% | 32.62 → 34.86 | +6.9% | +26.4% / +8.8% |
| 28 | A/B ABBA | 52.2% | 815.17 → 733.29 | -10.0% | 27.12 → 26.39 | -2.7% | -6.8% / +12.2% |
| 28 | A/B BAAB | 43.3% | 1,080.39 → 976.91 | -9.6% | 33.11 → 28.87 | -12.8% | -16.4% / -0.3% |
| 28 | A/A BAAB | 22.7% | 923.89 → 965.16 | +4.5% | 30.40 → 31.18 | +2.6% | -1.8% / +22.2% |

The first pull accounted for almost all warm latency. In ABBA the medians moved from 814.52 to 732.57 ms, and in BAAB from 1,079.68 to 976.06 ms. Python conversion stayed between 0.36 and 0.39 ms. Cold medians moved from 974.38 to 684.46 ms and from 783.23 to 739.70 ms. On the prototype the first five warm actions had medians of 557 and 627 ms, rising to 1,181 and 1,082 ms for the last five. These runs cannot separate late slowdown from competing work.

All 16 processes agreed on inputs and 175 typed rows. Each profile staged 734,264 rows, recorded 48 spill runs and released all tracked memory and spill. The table shows the range across processes, in MiB except for pauses and counts.

| Build | Workers | Peak state | Peak live spill | Spill written | Worker peak | Tree RSS | Allocated | GC pause ms | Gen 2 collections |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| A | 12 | 5.13–5.22 | 18.04–18.09 | 25.29 | 137.49–180.55 | 628.20–643.59 | 96.38–96.91 | 35.76–66.85 | 38–39 |
| B | 4 | 5.13–5.17 | 18.04–18.08 | 25.29 | 146.64–153.12 | 631.79–730.96 | 96.54–96.72 | 34.74–58.35 | 38 |

The highest sampled tree RSS was 87.37 MiB above the highest baseline sample. The medians differed by 1.03 MiB. The worker peak stayed inside the baseline range. Measure tree memory separately from worker memory during the next isolated comparison.

#### Q9 memory by phase

**Generation set the sampled process-tree peak in all eight sessions.** The 87.37 MiB difference did not repeat. QEngine's median tree peak during its own calls was 409.06 MiB on the baseline and 403.93 MiB on the prototype. The ranges overlap. These data do not establish lower query memory or a change in speed.

Use the [baseline and combined prototype wheels](#sizing-rows-during-partition-spill-and-probe-output) in ABBA and BAAB order. The driver at `7d446ed` ran on CPU 28 with `DOTNET_PROCESSOR_COUNT=1`, one execution worker, one reader and one DuckDB thread. Each invocation used `--queries 9 --scale-factor 0.25 --runs 1 --warm-repeats 30 --phase-timings --max-memory-bytes 67108864 --max-state-rows 32768`. The [same measurements as Q13](isolated-left-replay.md#q13-memory-by-phase) wrapped the entire generation, DuckDB and QEngine calls. The supervisor requested a sample every 0.1 seconds. To reproduce these boundaries with the current [memory reporting option](tpch.md#memory-by-phase), add `--memory-phases`.

Values are minimum, median and maximum in MiB across four processes per wheel. The Linux driver high-water mark never increased after generation. The native worker peaks cover the lifetime of the profiled worker.

| Measurement | Baseline | Combined prototype |
| --- | ---: | ---: |
| Sampled tree during generation | 732.95 / 734.97 / 735.97 | 730.79 / 731.80 / 734.42 |
| Sampled tree during DuckDB | 365.80 / 371.02 / 373.45 | 361.05 / 367.42 / 375.06 |
| Sampled tree during QEngine | 397.13 / 409.06 / 415.81 | 394.31 / 403.93 / 414.73 |
| Driver high-water mark | 732.48 / 732.88 / 733.11 | 732.50 / 732.98 / 734.04 |
| Native worker peak | 151.84 / 161.60 / 170.31 | 147.25 / 158.07 / 163.38 |
| Worker allocation per profile | 96.50 / 96.71 / 96.87 | 96.50 / 96.60 / 96.72 |
| Peak tracked state | 5.12 / 5.14 / 5.19 | 5.13 / 5.14 / 5.18 |
| Peak live spill | 18.05 / 18.06 / 18.09 | 18.01 / 18.06 / 18.09 |

Every process matched the same inputs and 175 typed rows. Each profile recorded 38 generation 2 collections, 48 spill runs and 25.29 MiB written. Tracked memory and spill returned to zero.

**Sampling alone can move the reported peak.** For each generation trace, take samples one second apart with ten different starting offsets from 0.0 to 0.9 seconds after the first sample. Stop at the last observation. Choose the nearest recorded point to each target and exclude any trace with a miss over 0.1 seconds. All eight Q9 traces qualified. Within the very same process, the difference between the largest and smallest peak across offsets ranged from 100.30 to 127.66 MiB with a median of 120.96 MiB. Five of eight Q13 traces qualified, with a range of 101.49 to 130.24 MiB. The older one-second samples cannot identify which phase produced the earlier differences.

### Checking the combined calculation across all 22 queries

We used the [same command](#reproduce) with default memory and state limits, one warm action and all 22 queries. Omit `--queries`, `--max-memory-bytes` and `--max-state-rows`, then set `--warm-repeats 1`. Each of the three installed wheels ran once on the same logical CPU. This checks correctness and resource use. The single order does not measure a speed difference.

The baseline, combined prototype and diagnostic build returned identical typed results across 5,684 output rows at SF 0.1. All separate profiles returned tracked state to zero, used no spill and reached the same maximum tracked state of 68.86 MiB. The diagnostic build matched the general charge on 1,904,982 probe output rows. Including setup, it needed 757,599 of the original 8,524,008 direct value calculations. These resident queries did not exercise the staging shortcut.

Worker allocations summed across the 22 separate profiles were 416.9 MiB for the baseline, 416.9 MiB for the prototype and 417.0 MiB for the diagnostic build. The maximum worker working set rose from 168.8 MiB to 189.7 MiB and 200.7 MiB respectively. Q9 accounted for the baseline maximum. Both prototypes peaked on Q21. Its worker peaks were 147.2, 189.7 and 200.7 MiB despite nearly identical profile allocations (83.20–83.23 MiB) and tracked state (29.27 MiB). Gen 2 collections during its profile numbered five, two and one respectively. These counts cover only the profile, while the peak spans the worker lifetime. Repeat Q21 across fresh workers with unchanged controls before adopting the prototype.

#### Q21 across fresh workers

The single-run increase did not repeat in both orders. We used the [session command](#reproduce) on CPU 26 with `--queries 21 --warm-repeats 1` at SF 0.1, omitting both limit arguments. Each invocation opened a fresh worker for one cold and one warm action, then collected a separate profile. A and B are the same baseline and combined prototype. The unchanged controls use A on both sides.

| Comparison | A1 / A2 peak MiB | B1 / B2 peak MiB | Median change | Gen 2 count A1 / A2 | Gen 2 count B1 / B2 |
| --- | --- | --- | ---: | --- | --- |
| A/A ABBA | 196.5 / 148.5 | 193.5 / 154.2 | +0.8% | 2 / 4 | 2 / 4 |
| A/B ABBA | 190.5 / 144.0 | 170.7 / 154.0 | −2.9% | 2 / 5 | 2 / 4 |
| A/B BAAB | 150.6 / 194.7 | 187.7 / 191.9 | +9.9% | 2 / 2 | 2 / 2 |
| A/A BAAB | 145.9 / 155.6 | 154.2 / 192.3 | +14.9% | 4 / 3 | 5 / 2 |

All 16 invocations returned the same 47 typed rows. Peak tracked state was 29.27 MiB, profile allocation was 83.20–83.27 MiB and none spilled. Sampled tree RSS ranged from 416 to 562 MiB. The four prototype workers stayed inside the 144.0–196.5 MiB range of the 12 baseline workers. Their median lifetime peak was 179.2 MiB versus 154.9 MiB for the baseline. This leaves a memory risk to recheck on a quiet host. The sibling exceeded 97% busy during at least one invocation in every group, so we excluded all timing results.

### Selection arrays during partition staging

[Arrow spill staging](../../src/QEngine/Operators/Joins/JoinPartitions.cs) gathers one selection per partition. Each list starts at four entries and can grow several times during a single batch. At SF 0.25, Q9 sent 734,264 rows through this path in each action. The join chain allocated 86.22 MiB of the worker’s 96.76 MiB during a baseline profile.

We measured the managed allocation delta on the driving thread immediately around each list capacity change. A local diagnostic build accumulated growth counts and bytes in memory and wrote only totals at worker exit. The eligibility check counted new capacities from 16 through 16,384 integers that were powers of two. Each eligible array contains at most 64 KiB of indices. There was no change to partition assignment, page boundaries, row estimates or quotas.

Use the [session setup](#reproduce) on CPU 11, with one DuckDB thread, one execution worker and one Parquet reader. Run the driver at `bbea331` in a fresh process per query with `--runs 1 --warm-repeats 1 --phase-timings` for one cold action, one warm action and a separate profile. Use 64 MiB and 32,768 rows for Q9, Q13 and Q21, and defaults for Q5. The baseline and diagnostic Linux 0.88.0 wheels used revision `aad60f9`. Their respective SHA-256 digests were `93d28c93df399b908a4c1658e1e3634fe958f9a58b8503f9150517c29f9c1302` and `ff80fa21b065fa34923aeacaef7c4dcfdcb16e88c15d3cfde20c9b18520c4053`.

Growth counts are totals across the three actions. Bytes are averages per action. The last column divides eligible growth by the allocation recorded separately for one full baseline worker profile.

| Query | SF | Growths | Eligible | All growth MiB | Eligible MiB | Worker share |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 0.1 | 9,777 | 7,521 | 2.730 | 2.696 | 7.03% |
| Q9 | 0.25 | 35,571 | 26,931 | 8.119 | 7.987 | 8.25% |
| Q13 | 0.25 | 10,479 | 8,223 | 3.863 | 3.829 | 1.27% |
| Q21 | 0.1 | 10,134 | 7,692 | 2.548 | 2.511 | 3.71% |
| Q5 | 0.1 | 0 | 0 | 0 | 0 | 0% |

Each pair matched on inputs, typed output, partition row counts and spill runs. All tracked memory and spill returned to zero. This experiment bounds the opportunity to reuse selection storage. Pool misses, retained memory and CPU cost need a separate comparison.

### Reusing partition selections

A local prototype reduced Q9 worker allocation by 7–8%. Keep the existing selection lists while we check latency and retained memory on a quiet host.

Use the five pairs above, replacing the diagnostic wheel with the prototype built from the same revision (SHA-256 `42b56b1dd8881e415cb1bab49fe29c0fd9134c41cad3a498f29322c182dda1c3`). In `StageArrow`, reserve capacity using the existing growth rule. Rent only the eligible integer arrays from `ArrayPool<int>.Shared`. Return an oversized rental immediately and allocate the exact capacity. Copy only live offsets, return the previous rental on growth and return the final rental in the batch cleanup after synchronous gather. The benchmark driver at `f3e9983` was unchanged.

| Query | SF | Baseline allocation (bytes) | Prototype allocation (bytes) | Reduction |
| --- | ---: | ---: | ---: | ---: |
| Q9 | 0.1 | 40,203,240 | 37,368,288 | 7.05% |
| Q9 | 0.25 | 101,458,688 | 92,969,848 | 8.37% |
| Q13 | 0.25 | 317,147,264 | 313,125,168 | 1.27% |
| Q21 | 0.1 | 70,923,256 | 68,365,296 | 3.61% |
| Q5 | 0.1 | 7,466,744 | 7,466,744 | 0% |

In these single pairs, SF 0.25 Q9 worker peak rose 24.1 MiB and SF 0.1 Q9 sampled tree RSS rose 60.5 MiB. To check variability, repeat SF 0.25 on CPU 3 with three warm actions per invocation. Run A/A ABBA, A/B ABBA, A/B BAAB and A/A BAAB in order, with a fresh process each time. Both slots use baseline in A/A. The table shows minimum, median and maximum across the resulting 12 baseline and four prototype processes.

| Metric | Baseline | Prototype |
| --- | ---: | ---: |
| Worker allocation, MiB | 96.43 / 96.59 / 96.96 | 88.45 / 88.59 / 88.75 |
| Join chain self allocation, MiB | 85.89 / 86.04 / 86.42 | 77.91 / 78.05 / 78.21 |
| Worker lifetime peak, MiB | 117.23 / 142.29 / 155.29 | 119.80 / 138.29 / 143.23 |
| Sampled tree peak RSS, MiB | 639.95 / 640.80 / 642.32 | 640.12 / 640.40 / 641.59 |
| Tracked peak, MiB | 5.13 / 5.16 / 5.18 | 5.16 / 5.17 / 5.20 |
| Peak live spill, MiB | 18.03 / 18.07 / 18.09 | 18.03 / 18.05 / 18.05 |
| GC pause, ms | 36.20 / 37.87 / 44.48 | 37.83 / 41.41 / 43.07 |

All 16 profiles returned the same 175 rows, staged 734,264 rows, recorded 48 spill runs and 39 generation 2 collections, and released all tracked state. Bytes written ranged from 26,514,008 to 26,514,144 across both builds. The larger worker peak did not repeat at SF 0.25. The CPU failed the idle check before measurement, so we excluded latency comparisons and treated GC pauses as diagnostic only. Check SF 0.1 RSS again and measure long sessions before adopting reuse.

The prototype passed 2,158 engine tests and 186 installed join tests. At default limits all 22 SF 0.1 queries matched the baseline on 5,684 output rows. Both builds peaked at 72,205,917 tracked bytes without spill.

#### Repeated profiles at SF 0.1

Repeat the four groups above at SF 0.1 on CPU 11 with `--runs 1 --warm-repeats 1 --profile-repeats 3` and the same two wheels. Use the [comparator](compare-tpch.md) at `eb05c6e` to check the three profiles after the timed actions. All 48 summaries preserved the native GC, JIT, CPU and elapsed counters. All matched on 175 output rows, recorded 32 spill runs and released tracked memory and spill.

For each worker, take the median allocation, generation 2 collection count and pause time over three profiles. Use the largest reported memory and spill peaks. Each entry below shows minimum, median and maximum across workers.

| Metric | Baseline, 12 workers | Prototype, 4 workers |
| --- | ---: | ---: |
| Worker allocation, MiB | 38.29 / 38.39 / 38.56 | 35.61 / 35.70 / 35.77 |
| Worker lifetime peak, MiB | 113.33 / 127.12 / 142.72 | 114.72 / 122.05 / 137.94 |
| Sampled tree peak RSS, MiB | 443.11 / 562.76 / 564.52 | 562.48 / 563.66 / 564.41 |
| Tracked peak, MiB | 3.55 / 3.56 / 3.61 | 3.53 / 3.55 / 3.59 |
| Peak live spill, MiB | 6.92 / 7.04 / 7.30 | 6.92 / 6.92 / 7.29 |
| GC pause, ms | 17.53 / 18.27 / 19.10 | 18.07 / 18.41 / 18.74 |

Allocation fell 6.70–7.52% in all four pairs. Every worker had a median of 15 generation 2 collections. Tree RSS rose 0.13–5.84 MiB per pair, within the baseline range. An unchanged pair differed by 119.64 MiB. Sampling is too variable to rule out a small retention cost.

Warm time increased 2.9%, 1.4%, 1.1% and 0.2% in the four pairs. The unchanged comparisons ranged from −3.1% to +1.2%. Sibling load reached 44.7%, so these observations cannot establish a latency effect. Keep the current implementation and check longer sessions on an isolated host.

### Combining Arrow IPC writes during join spill

**An 8 KiB buffer cut Linux join spill write calls by 50.7% at SF 0.1 and 66.9% at SF 0.25.** Tracing changes execution time. These counts establish how much work the prototype removed at the file boundary. The [untraced follow-up](#untraced-join-spill-comparisons) checks the cost of copying data and retaining buffers.

The [spill writer](../../src/QEngine/Execution/SpillWorkspace.cs) uses an unbuffered file. On the first Q9 trace, 2,190 of its 9,150 writes were at most eight bytes each. We targeted at least 40% fewer join writes on both Q9 inputs, at most 256 KiB additional peak tracked state, the same run counts and no increase in bytes written.

Both installed Linux x86-64 wheels used `aad60f9` with .NET 11.0.100. A used the [unmodified engine](isolated-left-replay.md#typed-sorting-for-uncombined-counts) with SHA-256 `93d28c93df399b908a4c1658e1e3634fe958f9a58b8503f9150517c29f9c1302`. B was a local experiment with SHA-256 `a7cd60d1b16a7d0353bb9338e292637dcad6983384a7563284c768657052d0d2`.

To reconstruct B, give each open join run an optional 8,192-byte array when at least 8 MiB of query memory remains. Reserve 8,224 bytes before allocation and release the reservation when the writer closes. Inside [QuotaWriteStream](../../src/QEngine/Execution/QuotaWriteStream.cs), charge each incoming write against the spill quota before accepting it. If the next write would exceed the buffer, drain the existing bytes first. Send requests of at least 8,192 bytes directly to the file. Include pending bytes in the reported position and length. Flush through the quota stream before recording a completed run. Discard pending bytes when abandoning the run. Leave sort and shuffle writes unbuffered.

Use the [supervised command](#reproduce) with CPU 1, one cold action, `--warm-repeats 1 --memory-phases` and one profile. Set the supervisor interval to 0.1 seconds. Use the driver from `60e6582` for the first baseline and `a5739e1` for the remaining five invocations. Create a fresh local trace directory for each process. Place the following prefix directly before the installed Python command inside the offline namespace, after CPU affinity is set.

```bash
strace -ff -qq -s 0 -yy -e trace=write,writev,pwrite64,pwritev,pwritev2 -o "$trace/child"
```

With strace 6.8 every spill write was a successful `pwrite64`. Group by the directory and run number in `qengine-{join,sort}-*/run-*.arrows`. We verified returned lengths and contiguous offsets starting at zero in every file. Total bytes across all files equaled three times the profile's spill bytes in each process. The table sums calls across the three actions. Memory and spill sizes are MiB per profile.

| Query and order | Join calls A → B | Calls ≤8 bytes | Median write bytes | Peak tracked state | Peak live spill | MiB written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1, AB | 9,150 → 4,509 | 2,190 → 24 | 2,096 → 7,744 | 3.559 → 3.545 | 7.068 → 7.277 | 10.118 → 10.118 |
| Q9 SF 0.25, BA | 33,993 → 11,268 | 8,697 → 0 | 1,816 → 7,184 | 5.192 → 5.263 | 18.060 → 18.031 | 25.286 → 25.286 |
| Q21 SF 0.1, AB | 5,295 → 1,356 | 1,980 → 0 | 136 → 7,152 | 2.538 → 2.577 | 3.589 → 3.589 | 10.082 → 10.082 |

Q9 returned all 175 rows at each scale with 32 and 48 runs respectively. Q21 returned all 47 rows with 52 runs. Its join writes fell 74.4%. The 1,626 sort writes retained the same distribution of lengths. The two Q9 profiles wrote 80 and 40 fewer bytes respectively on B. Q21 wrote exactly the same bytes. All profiles released their tracked memory and spill. The prototype passed 96 focused native tests, including quota refusal and cleanup.

| Query | Worker allocation MiB | GC pause ms | Gen 2 collections | Worker peak MiB | Tree peak during QEngine calls MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 38.46 → 38.63 | 19.52 → 21.97 | 15 → 15 | 132.18 → 139.84 | 368.58 → 376.97 |
| Q9 SF 0.25 | 96.71 → 96.96 | 52.70 → 53.87 | 38 → 38 | 134.11 → 131.53 | 386.79 → 383.83 |
| Q21 SF 0.1 | 67.64 → 68.02 | 18.04 → 19.17 | 13 → 13 | 117.98 → 124.97 | 350.45 → 357.86 |

The write-count and tracked-state targets held. Managed allocation and GC pause time increased in every pair. The smaller Q9 run used 0.21 MiB more live spill at peak. Each row represents one invocation per build. We repeated the comparison without tracing to check allocation and working sets.

#### Untraced join spill comparisons

**Keep the existing join writer.** We checked whether the extra worker allocation in the traces exceeded variation between runs of the unchanged writer. We also checked that the prototype added at most 256 KiB of tracked state per pair while preserving spill run counts and typed results.

Use the [supervised command](#reproduce) and the two wheels above. On December 15 we ran the driver at `d9e3b6b` on logical CPU 14 with default runtime settings. Use a 0.1 second supervision interval, 18 GiB RAM and 20 GiB disk reserves, one cold action, `--warm-repeats 3 --memory-phases` and one separate profile per query. First use `--scale-factor 0.1 --queries 9,21`, then `--scale-factor 0.25 --queries 9`. At each scale run unchanged ABBA, candidate ABBA, candidate BAAB and unchanged BAAB. In the unchanged groups both labels select A. Compare A1 with B1 and A2 with B2 in each group, plus the two same-build comparisons.

All 32 invocations matched the reference. All 48 profiles ended with zero tracked state and spill. Q9 returned 175 rows with 32 runs at SF 0.1 and 48 runs at SF 0.25. Q21 returned 47 rows with 52 runs. The tracked peaks and GC metrics come from the separate profiles. The tables show medians over 12 baseline and four candidate invocations per workload, including unchanged controls in the baseline. The difference columns give the full range of four paired differences, calculated as B minus A.

| Workload | Worker allocation MiB | Unchanged Δ KiB | Candidate Δ KiB | Gen 2 collections | GC pauses ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 38.421 → 38.594 | -77.7 to +100.9 | +58.0 to +351.6 | 15.0 → 15.0 | 13.20 → 13.50 |
| Q9 SF 0.25 | 96.579 → 96.947 | -161.9 to +437.2 | +118.8 to +561.7 | 39.0 → 39.0 | 42.06 → 39.94 |
| Q21 SF 0.1 | 67.638 → 68.018 | +0.0 to +0.0 | +389.0 to +389.0 | 13.0 → 13.0 | 12.81 → 11.81 |

| Workload | Tracked MiB | Candidate Δ KiB | Peak live spill MiB | Written MiB | Candidate Δ bytes written |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 3.564 → 3.583 | -17.4 to +66.5 | 7.176 → 6.916 | 10.118 → 10.116 | -4,528 to +48 |
| Q9 SF 0.25 | 5.162 → 5.260 | +76.6 to +106.3 | 18.072 → 18.053 | 25.286 → 25.286 | -168 to +64 |
| Q21 SF 0.1 | 2.538 → 2.577 | +40.2 to +40.2 | 3.589 → 3.589 | 10.082 → 10.082 | +0 to +0 |

All 12 candidate pairs allocated more. Q21 added 389 KiB per profile, with identical allocation in its unchanged pairs. At SF 0.1 the two smaller Q9 increases fell within control variation. All tracked peak increases stayed under 256 KiB. The largest candidate increase in bytes written was 64 bytes. At SF 0.25 one of four Q9 allocation increases exceeded the largest unchanged increase. Q21 wrote exactly the same number of bytes throughout. The changes in GC pause time from the three traced comparisons did not repeat consistently.

Worker peaks span the process lifetime. The query column samples the whole process tree during QEngine calls for that query. The complete tree includes generation and the reference engine. Both SF 0.1 queries share the complete tree measurement.

| Workload | Worker MiB | Query MiB | Complete tree MiB | Highest worker MiB | Highest query MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 135.28 → 135.85 | 366.36 → 365.82 | 585.41 → 572.56 | 144.24 → 140.27 | 375.20 → 371.31 |
| Q9 SF 0.25 | 141.39 → 142.29 | 390.34 → 392.73 | 736.35 → 737.52 | 154.17 → 142.92 | 403.97 → 394.01 |
| Q21 SF 0.1 | 127.98 → 127.54 | 357.71 → 357.20 | 585.41 → 572.56 | 133.96 → 127.57 | 362.61 → 359.64 |

The timing columns give medians in milliseconds. Warm changes compare six actions per side. Pair changes compare the three warm actions in each process. First pull and Python conversion are separate warm measurements.

| Workload | Order | Cold | Warm | Change | Pair changes | First pull | Python |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | ABBA | 425.02 → 471.56 | 259.90 → 249.37 | -4.1% | -4.3% / -4.7% | 259.22 → 248.66 | 0.33 → 0.35 |
| Q9 SF 0.1 | BAAB | 425.86 → 578.60 | 254.15 → 267.37 | +5.2% | -1.0% / +13.5% | 253.42 → 266.74 | 0.36 → 0.33 |
| Q9 SF 0.25 | ABBA | 807.67 → 798.77 | 649.81 → 638.44 | -1.7% | +0.7% / -4.1% | 649.21 → 637.82 | 0.33 → 0.36 |
| Q9 SF 0.25 | BAAB | 786.76 → 804.58 | 644.73 → 679.77 | +5.4% | +6.9% / +3.9% | 644.07 → 679.14 | 0.34 → 0.33 |
| Q21 SF 0.1 | ABBA | 375.94 → 364.49 | 197.56 → 197.97 | +0.2% | -0.6% / -1.1% | 197.19 → 197.59 | 0.07 → 0.08 |
| Q21 SF 0.1 | BAAB | 391.91 → 388.92 | 193.87 → 212.10 | +9.4% | +8.7% / +23.4% | 193.51 → 211.68 | 0.08 → 0.08 |

The two hardware threads peaked at 2.8% activity over the four five-second checks before the run. The next table lists the busiest sibling observation in each group in execution order. The control columns show the two unchanged warm changes and the range across individual unchanged pairs.

| Workload | Sibling activity | Unchanged warm | Unchanged pair range, % |
| --- | --- | --- | --- |
| Q9 SF 0.1 | 10.6% / 7.2% / 5.1% / 14.4% | -1.2% / -6.0% | -7.3 to -1.2 |
| Q9 SF 0.25 | 10.1% / 13.2% / 6.4% / 4.2% | +18.4% / +6.7% | +3.4 to +20.7 |
| Q21 SF 0.1 | 10.6% / 7.2% / 5.1% / 14.4% | +10.4% / -1.2% | -2.3 to +47.1 |

At both scales Q9 was faster in ABBA and slower in BAAB. Q21 had higher warm medians in both orders. The unchanged comparisons varied more than the candidate changes, including an 18.4% slowdown on an unchanged larger Q9. At least one group at each scale exceeded the 10% sibling limit. These runs do not establish a latency effect. We next tested [one buffer per partition set](#one-buffer-per-partition-set) under the query memory limit.

#### One buffer per partition set

We tried to keep the lower write count while cutting at least half of the previous prototype’s 389 KiB allocation increase on Q21. We also wanted lower median worker allocation on both Q9 inputs. Against the original writer the targets were at least 60% fewer join writes, at most 256 KiB of additional tracked peak memory, the same runs and no material increase in bytes written.

This experiment used a local prototype based on `aad60f9` with wheel SHA-256 `b311d510815c3fbbe90e949e699dfc800742e1fed0bb8ff6e11a82bb5ceca9d4`. The [partition writer](../../src/QEngine/Operators/Joins/JoinPartitions.cs) requested one 16,416-byte reservation when opening its first run, provided at least 8 MiB remained. Every synchronous Arrow batch write could borrow the same 16 KiB array. The [stream](../../src/QEngine/Execution/QuotaWriteStream.cs) charged each request before accepting it, drained the array before returning from a successful batch write and detached it on success or failure. Schema and end markers went directly to the file. The partition set released its reservation before completing its runs or on disposal. There was no cross-query pool.

Use the [trace command](#combining-arrow-ipc-writes-during-join-spill) with driver `1930a44` for the new wheel. Compare with the original traces above. The 98 focused native tests included alternating writes to two streams, cancellation before draining, quota refusal and invalid file writes.

| Query | Original calls | Per run | Per partition set | Reduction from original | Tracked MiB | Written MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 9,150 | 4,509 | 2,955 | 67.7% | 3.622 | 10.118 |
| Q9 SF 0.25 | 33,993 | 11,268 | 7,866 | 76.9% | 5.148 | 25.286 |
| Q21 SF 0.1 | 5,295 | 1,356 | 1,875 | 64.6% | 2.553 | 10.082 |

The new traces matched the original typed results and run counts. Tracked peak memory increased by at most 65,488 bytes. Bytes written fell by 16 on the larger Q9 input and stayed constant elsewhere. Against the per-run prototype Q9 saved another 1,554 and 3,402 calls. Q21 needed 519 more join writes because each batch now drains independently. Its 1,626 sort writes were unchanged.

For the untraced check use the [same sequence](#untraced-join-spill-comparisons) with CPU 23 and driver `1930a44`. Here A is the previous 8 KiB per-run prototype and B the new shared 16 KiB array. Controls run A on both sides. Each resource row gives medians over 12 A and four B profiles. The difference columns give the range across four matched pairs.

| Workload | Worker allocation MiB | Unchanged Δ KiB | Candidate Δ KiB | Gen 2 collections | GC pauses ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 38.627 → 38.449 | -65.2 to +208.8 | -407.2 to -39.9 | 15.0 → 15.0 | 16.47 → 16.61 |
| Q9 SF 0.25 | 97.046 → 96.635 | -116.5 to +233.1 | -557.2 to -207.3 | 39.0 → 39.0 | 59.05 → 48.44 |
| Q21 SF 0.1 | 68.018 → 67.733 | +0.0 to +0.0 | -291.2 to -291.2 | 13.0 → 13.0 | 13.91 → 15.73 |

| Workload | Tracked MiB | Candidate Δ KiB | Peak live spill MiB | Written MiB | Candidate Δ bytes written |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 3.567 → 3.572 | -29.8 to +64.5 | 6.916 → 7.099 | 10.118 → 10.118 | -80 to +32 |
| Q9 SF 0.25 | 5.298 → 5.159 | -154.7 to -35.0 | 18.068 → 18.066 | 25.286 → 25.286 | -104 to +40 |
| Q21 SF 0.1 | 2.577 → 2.553 | -24.1 to -24.1 | 3.589 → 3.589 | 10.082 → 10.082 | +0 to +0 |

| Workload | Worker MiB | Query MiB | Complete tree MiB | Highest worker MiB | Highest query MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | 124.94 → 137.33 | 356.07 → 367.19 | 586.20 → 580.02 | 140.16 → 145.21 | 370.34 → 374.61 |
| Q9 SF 0.25 | 135.29 → 121.11 | 383.77 → 369.39 | 735.76 → 735.98 | 152.07 → 135.89 | 399.99 → 384.40 |
| Q21 SF 0.1 | 128.00 → 128.95 | 358.23 → 358.45 | 586.20 → 580.02 | 129.99 → 135.09 | 361.85 → 365.78 |

All 32 processes matched the reference. All 48 profiles finished with zero tracked memory and spill. The shared array saved 291 KiB of worker allocation in every Q21 pair, about three quarters of the earlier increase. Allocation also fell in every Q9 pair. At SF 0.1 the median worker peak rose by 12.39 MiB and the tree peak during Q9 rose by 11.12 MiB. The larger input showed the opposite pattern. Whole-process peaks include work outside the buffer and the sampled tree can miss short peaks. At least 89.61 GiB RAM and 245.32 GiB disk remained available throughout sampling.

| Workload | Order | Cold ms | Warm ms | Change | Pair changes | First pull | Python |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 SF 0.1 | ABBA | 434.85 → 445.70 | 259.40 → 260.64 | +0.5% | +1.4% / +0.0% | 258.69 → 259.96 | 0.33 → 0.33 |
| Q9 SF 0.1 | BAAB | 434.70 → 437.28 | 259.87 → 258.28 | -0.6% | +2.2% / -1.7% | 259.21 → 257.60 | 0.32 → 0.35 |
| Q9 SF 0.25 | ABBA | 817.13 → 810.16 | 729.09 → 674.41 | -7.5% | -10.6% / -4.2% | 728.47 → 673.84 | 0.33 → 0.33 |
| Q9 SF 0.25 | BAAB | 1011.57 → 824.80 | 882.01 → 770.06 | -12.7% | -30.9% / +13.8% | 881.19 → 769.46 | 0.40 → 0.33 |
| Q21 SF 0.1 | ABBA | 376.61 → 376.85 | 202.53 → 201.60 | -0.5% | -0.4% / -0.5% | 202.14 → 201.25 | 0.08 → 0.07 |
| Q21 SF 0.1 | BAAB | 380.60 → 417.77 | 200.35 → 232.64 | +16.1% | +0.7% / +36.6% | 200.00 → 232.23 | 0.07 → 0.08 |

| Workload | Sibling activity | Unchanged warm | Unchanged pair range, % |
| --- | --- | --- | --- |
| Q9 SF 0.1 | 20.5% / 1.5% / 22.8% / 61.0% | +0.0% / +19.6% | -1.2 to +38.8 |
| Q9 SF 0.25 | 100.0% / 16.0% / 78.7% / 100.0% | +3.7% / -21.9% | -34.1 to +14.1 |
| Q21 SF 0.1 | 20.5% / 1.5% / 22.8% / 61.0% | -0.6% / +15.3% | -3.7 to +35.7 |

CPUs 23 and 55 peaked at 4.8% activity during screening. During measurement the sibling exceeded 10% in seven of the eight groups. The larger Q9 ran faster in both orders, but the unchanged BAAB group improved by 21.9%. Q21 slowed by 16.1% in BAAB. We cannot attribute these timing differences to the writer. Keep the original implementation. A direct comparison with the original writer on an isolated core should check the Q21 write count, small Q9 worker peak and both latency orders before adoption.
