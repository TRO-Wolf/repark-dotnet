# Checking Parquet definition levels in Q8

Keep the existing definition-level loop. The trial improved a regular one-in-32 selection, but on Q8 at SF 0.25 prestarted calls 9–24 rose from 75.1 to 80.7 ms. The loss exceeded same-wheel movement in both orders. A future trial should separate short reads from longer runs before changing the general reader.

## Hypothesis

The [selective payload reader](selective-join-payloads.md) coalesces reads when nearby keys match. A physical read can contain many values that will never reach the join. The [direct readers](../../src/RePark/Storage/Parquet/ParquetSelectedColumn.cs) walk the definition levels of optional columns to translate logical positions into physical indices. If all values are present, the physical and logical indices coincide.

In both direct primitive and decimal readers, try the required-column indexing loop for an optional read if three conditions hold. There must be no output validity bitmap yet, the physical value count must equal the read length, and the levels in that range must all equal the column's maximum definition level. Use the span operation `ContainsAnyExcept` to check the last condition. Preserve scalar handling for mixed levels and after the first selected null. Keep all existing checks for count mismatches, cancellation and malformed input. Require a repeatable gain in whole actions or worker CPU with the same physical reads.

The trial passed 154 focused checks. Five new cases exercised optional values across reads, including nulls at different offsets with two and three readers. The single-reader scan did not offer selective payload reads. All 20 [variable match rate configurations](changing-selection-density.md#verification-and-physical-reads) matched independently computed rows and aggregates. Timed Q8 results matched the full reference and output schema at both scales. All profiles released tracked and queued bytes and spill.

## Q8 actions

Use the [overnight host](overnight-reader-widths.md#inputs-and-method), four lanes and readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. A and AA install the same Release wheel. B includes only the experimental level check. Use one reference thread and the two orders A B B A and B A A B, with AA in place of B for controls. Collect 32 warm actions and five separate profiles per session at SF 0.1 and 16 and four at SF 0.25. Warm times average four session medians per side. MAD averages median absolute deviations within sessions. Forward and reverse compare the two orders separately. Cold averages four first actions. Pull includes schema. Python covers conversion. CPU covers the worker. Decode sums over readers. Report milliseconds.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h13smallctrl | 8 | 39.6 / 38.6 | 3.6 / 2.9 | -2.5% | -2.6% | 330.4 / 308.5 | 39.3 / 38.3 | 0.1 / 0.1 | 72.5 / 77.7 | 23.4 / 26.0 | 12.9 / 13.7 |
| h13smallpair | 8 | 38.4 / 39.2 | 2.6 / 3.7 | +5.6% | -1.0% | 316.2 / 345.9 | 38.1 / 39.0 | 0.1 / 0.1 | 71.4 / 74.3 | 23.4 / 24.8 | 12.7 / 14.2 |
| h13midctrl | 8 | 76.9 / 76.2 | 5.2 / 5.3 | -3.0% | +1.2% | 353.9 / 367.9 | 76.6 / 75.9 | 0.1 / 0.1 | 149.2 / 156.7 | 57.8 / 54.3 | 31.3 / 33.4 |
| h13midpair | 8 | 76.8 / 73.8 | 5.3 / 4.1 | -1.3% | -6.5% | 358.9 / 393.4 | 76.5 / 73.5 | 0.1 / 0.1 | 152.6 / 160.0 | 56.5 / 59.8 | 34.3 / 34.2 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h13smallctrl | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.2 / 4.5 | 2.0 / 2.0 | 184.1 / 179.8 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h13smallpair | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.4 / 4.6 | 2.0 / 2.0 | 172.6 / 184.4 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |
| h13midctrl | 8 | 9.9 / 9.9 | 8.7 / 8.7 | 9.5 / 9.2 | 5.0 / 5.0 | 198.0 / 203.2 | 6.5 / 6.5 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 766 |
| h13midpair | 8 | 9.9 / 9.9 | 8.7 / 8.7 | 10.5 / 10.0 | 5.0 / 5.0 | 197.3 / 198.6 | 6.5 / 6.5 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 773 |

Reads and skips count native payload calls. Decoded, skipped and emitted count individual payload values across four columns. Scan and join self times cover the driver. CPU F and R compare order-specific median worker CPU.

| Study | Key rows | Reads | Skips | Decoded | Skipped | Emitted | Tracked B | Scan self | Join self | Worker MiB | CPU F / R |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h13smallctrl | 600,572 | 3,192 | 2,772 | 1,360,288 | 1,042,000 | 17,940 | 3,723,154 | 13.183 / 14.192 | 8.916 / 9.478 | 4.383 / 4.387 | +16.7% / -0.7% |
| h13smallpair | 600,572 | 3,192 | 2,772 | 1,360,288 | 1,042,000 | 17,940 | 3,723,154 | 13.024 / 14.196 | 8.928 / 8.958 | 4.385 / 4.386 | +7.3% / +1.0% |
| h13midctrl | 1,499,579 | 8,040 | 6,864 | 3,359,352 | 2,638,964 | 43,424 | 6,854,528 | 30.558 / 31.045 | 18.577 / 19.377 | 9.886 / 9.896 | +4.6% / +4.2% |
| h13midpair | 1,499,579 | 8,040 | 6,864 | 3,359,352 | 2,638,964 | 43,424 | 6,854,528 | 31.025 / 29.349 | 22.350 / 22.104 | 9.879 / 9.888 | +3.5% / +5.5% |

At SF 0.1 warm time rose 5.6% forward and fell 1.0% in reverse. At SF 0.25 it fell in both orders, but the 1.3% forward gain was smaller than 3.0% control movement. Worker CPU rose in both orders at both scales. First actions rose by 29.7 and 34.5 ms. Tracked memory and the number of physical reads and skipped values were unchanged.

## Required and optional columns

Use the [parts, zones and SQL from the density study](changing-selection-density.md#input-and-method) with parts first. Use 1,048,615 facts in eight groups of 131,075 and a final group of 15. For zero-based ID i, start with part key 128 × (i modulo 128) and add one unless i modulo 32 equals seven. Every part key is present. Zone is i modulo two. Use a Decimal128(18, 3) amount of (i − 11,000) / 1,000. Write three files with PyArrow defaults, one with every field required, another with every field optional but all values present and a third with optional fields and a null amount whenever i is divisible by seven.

Check every projected row with selective reading disabled and enabled on A and B before timing. Compare exact counts and sums on each action. Keep selective reading on for all timed legs. Run missing, optional and required in the forward order, then reverse the file order for the second comparison. Each file gets a new session per leg with one first action, 24 warm actions and four separate profiles. Time SQL through Arrow conversion. First denotes the position of the parts join. Tracked is peak tracked memory in bytes. The worker CPU columns are profile medians. Decode and wait cover the same scope as in Q8.

| Data | First | Joined | Predicates | Decoded | Values | Skipped | Read | Skip | Tracked |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| missing | True | 32769 | 1048615 | 3133827 | 98307 | 12018 | 3219 | 387 | 423402 |
| optional | True | 32769 | 1048615 | 3133827 | 98307 | 12018 | 3219 | 387 | 426858 |
| required | True | 32769 | 1048615 | 3133827 | 98307 | 12018 | 3219 | 387 | 426858 |

Control peak process tree reached 284.4 MiB.

| Data | First | Cold | Warm | MAD | F | R | CPU | Worker MiB | Pause | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| missing | True | 263.42 / 222.16 | 31.25 / 31.86 | 1.62 / 1.71 | +0.1% | +3.8% | 86.51 / 83.27 | 2.57 / 2.57 | 3.06 / 3.06 | 8.12 / 7.71 | 9.38 / 9.03 |
| optional | True | 248.20 / 269.48 | 30.79 / 32.85 | 1.68 / 2.34 | +12.5% | +0.9% | 77.90 / 80.18 | 2.58 / 2.58 | 2.82 / 2.87 | 7.49 / 7.39 | 17.94 / 16.25 |
| required | True | 224.72 / 214.65 | 23.90 / 24.25 | 1.43 / 1.69 | +5.3% | -2.4% | 66.09 / 65.95 | 2.56 / 2.55 | 2.82 / 2.86 | 5.63 / 5.62 | 11.49 / 10.53 |

Trial peak process tree reached 293.1 MiB.

| Data | First | Cold | Warm | MAD | F | R | CPU | Worker MiB | Pause | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| missing | True | 259.14 / 200.76 | 32.65 / 29.24 | 2.71 / 1.86 | -13.3% | -7.5% | 81.82 / 78.21 | 2.58 / 2.58 | 2.90 / 3.26 | 7.29 / 7.85 | 9.88 / 10.15 |
| optional | True | 263.82 / 230.40 | 31.13 / 26.66 | 2.15 / 1.61 | -12.9% | -15.8% | 81.21 / 74.44 | 2.58 / 2.57 | 2.93 / 2.82 | 8.43 / 7.27 | 17.00 / 12.04 |
| required | True | 229.93 / 219.92 | 24.62 / 24.96 | 1.83 / 1.50 | -1.4% | +4.1% | 65.84 / 67.24 | 2.54 / 2.54 | 2.94 / 2.93 | 5.66 / 5.70 | 9.34 / 9.57 |

On the optional file with all values present, warm time fell from 31.13 to 26.66 ms. Gains of 12.9% and 15.8% exceeded same-wheel movement of 12.5% and 0.9%. With a missing decimal every seven rows, warm time fell from 32.65 to 29.24 ms. The two complete primitive columns still qualified. Required columns showed mixed results. All three files used 3,219 read calls to decode 3,133,827 values. Q8 at SF 0.1 used almost as many calls to decode fewer than half that many values.

## Worker check on a second core set

Use the [action driver](tpch-cold-actions.md) with `--query 8 --runs 1 --warm-repeats 24` on cores 24–27 at both scales, in both orders with the same controls. Use four independent sessions per side for each of the three worker modes. Fresh includes process launch. Prestarted runs two parses before timing. Separate prestarted sessions measure runtime deltas. Compare first actions across workers and warm medians within workers. Report mean values and mean within-session MAD for warm calls. The driver verifies worker identity, result rows, schema and cleanup.

### SF 0.1

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.6 / 39.9 | 1.2 / 1.2 | 4 | 618 |
| Change | 40.8 / 40.6 | 1.2 / 1.2 | 4 | 615 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 334.4 / 354.1 | 8.4 / 34.5 | -7.8% | +19.9% | 331.4 / 351.2 | 485.0 / 412.5 | -31.4% | +3.3% | 107.5 / 108.1 |
| Same | fresh | 1–8 | 44.2 / 44.2 | 3.3 / 3.3 | -3.8% | +4.6% | 40.9 / 41.4 | 73.8 / 80.0 | +13.3% | +3.4% | 125.1 / 124.3 |
| Same | fresh | 9–24 | 42.1 / 42.7 | 2.6 / 2.4 | -0.4% | +3.7% | 39.5 / 39.5 | 76.2 / 73.8 | -9.4% | +3.4% | 143.3 / 141.2 |
| Same | prestarted | First | 319.1 / 300.5 | 17.9 / 26.5 | -7.5% | -3.9% | 315.6 / 297.7 | 420.0 / 372.5 | -19.6% | +1.5% | 109.3 / 107.8 |
| Same | prestarted | 1–8 | 42.4 / 42.1 | 2.9 / 4.0 | +2.2% | -3.3% | 39.0 / 39.2 | 75.0 / 75.0 | +0.0% | +0.0% | 124.8 / 123.2 |
| Same | prestarted | 9–24 | 40.1 / 40.4 | 2.2 / 2.4 | +4.0% | -1.9% | 37.0 / 37.3 | 72.5 / 73.8 | -3.3% | +7.1% | 142.1 / 145.3 |
| Change | fresh | First | 369.2 / 375.3 | 53.6 / 67.4 | -3.5% | +6.7% | 366.4 / 372.5 | 457.5 / 495.0 | -5.6% | +21.5% | 108.4 / 107.9 |
| Change | fresh | 1–8 | 43.0 / 44.6 | 2.6 / 3.7 | -3.9% | +11.8% | 40.3 / 41.8 | 77.5 / 77.5 | -6.5% | +6.5% | 126.6 / 125.3 |
| Change | fresh | 9–24 | 42.0 / 41.6 | 3.5 / 2.4 | -5.5% | +3.8% | 39.3 / 38.4 | 73.8 / 73.8 | +0.0% | +0.0% | 142.2 / 141.7 |
| Change | prestarted | First | 276.5 / 237.8 | 8.1 / 8.7 | -25.6% | +1.5% | 273.8 / 234.4 | 330.0 / 345.0 | -9.7% | +21.7% | 107.9 / 108.7 |
| Change | prestarted | 1–8 | 42.1 / 40.8 | 2.0 / 2.3 | +1.6% | -7.6% | 39.1 / 38.2 | 75.0 / 71.2 | -3.4% | -6.5% | 127.9 / 125.6 |
| Change | prestarted | 9–24 | 41.1 / 40.4 | 2.1 / 1.8 | -2.1% | -1.5% | 38.6 / 37.5 | 73.8 / 70.0 | +0.0% | -9.7% | 143.8 / 144.8 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 258.2 / 271.8 | 382.5 / 400.0 | 6.1 / 6.1 | 1.5 / 2.0 | 7.4 / 7.2 | 57.4 / 52.8 |
| Same | 1–8 | 40.8 / 41.0 | 71.2 / 73.8 | 4.8 / 4.8 | 2.0 / 2.0 | 3.7 / 3.8 | 5.3 / 5.0 |
| Same | 9–24 | 39.9 / 40.9 | 72.5 / 73.8 | 4.8 / 4.8 | 2.0 / 2.0 | 3.2 / 3.2 | 5.2 / 5.2 |
| Change | First | 294.4 / 235.1 | 415.0 / 322.5 | 6.1 / 6.1 | 2.0 / 1.5 | 8.5 / 6.4 | 59.9 / 53.3 |
| Change | 1–8 | 41.2 / 41.1 | 72.5 / 72.5 | 4.8 / 4.8 | 2.0 / 2.0 | 3.7 / 3.9 | 4.9 / 5.2 |
| Change | 9–24 | 40.8 / 39.1 | 72.5 / 70.0 | 4.8 / 4.8 | 2.0 / 2.0 | 3.4 / 3.2 | 5.3 / 7.2 |

### SF 0.25

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.2 / 40.2 | 1.2 / 1.2 | 4 | 747 |
| Change | 40.3 / 40.2 | 1.2 / 1.2 | 4 | 744 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 399.5 / 434.9 | 33.0 / 26.9 | +21.1% | -1.4% | 396.7 / 432.1 | 627.5 / 557.5 | +2.6% | -23.1% | 113.1 / 113.9 |
| Same | fresh | 1–8 | 77.9 / 87.6 | 3.1 / 8.8 | +20.2% | +5.0% | 75.2 / 84.2 | 156.2 / 171.2 | +16.4% | +3.1% | 140.9 / 144.1 |
| Same | fresh | 9–24 | 74.4 / 78.4 | 4.9 / 2.5 | +0.4% | +10.9% | 71.5 / 75.5 | 152.5 / 152.5 | +0.0% | +0.0% | 168.3 / 177.3 |
| Same | prestarted | First | 352.6 / 307.9 | 23.8 / 7.1 | -16.8% | -7.7% | 350.1 / 304.6 | 502.5 / 472.5 | -9.4% | -2.1% | 115.0 / 113.3 |
| Same | prestarted | 1–8 | 83.2 / 82.6 | 3.1 / 5.2 | -1.5% | -0.1% | 80.5 / 80.0 | 158.8 / 163.8 | -1.5% | +8.1% | 141.2 / 141.6 |
| Same | prestarted | 9–24 | 78.1 / 77.1 | 3.5 / 3.9 | -5.1% | +2.7% | 75.5 / 74.4 | 160.0 / 156.2 | -1.6% | -3.1% | 172.3 / 173.5 |
| Change | fresh | First | 424.5 / 435.9 | 52.8 / 29.7 | +28.9% | -17.0% | 421.6 / 433.2 | 597.5 / 667.5 | +22.2% | +1.6% | 113.7 / 113.3 |
| Change | fresh | 1–8 | 80.0 / 81.4 | 4.0 / 3.7 | -0.3% | +3.5% | 77.3 / 78.3 | 153.8 / 153.8 | -1.7% | +1.6% | 142.6 / 132.4 |
| Change | fresh | 9–24 | 79.1 / 82.5 | 2.6 / 4.6 | -0.2% | +8.8% | 76.0 / 79.7 | 155.0 / 162.5 | +0.0% | +9.7% | 171.9 / 169.6 |
| Change | prestarted | First | 311.4 / 341.1 | 35.3 / 7.3 | +32.5% | -7.4% | 308.3 / 337.2 | 447.5 / 552.5 | +42.0% | +8.2% | 113.8 / 115.0 |
| Change | prestarted | 1–8 | 77.6 / 81.6 | 5.8 / 3.2 | +8.2% | +2.5% | 74.9 / 79.1 | 151.2 / 160.0 | +6.8% | +4.8% | 139.0 / 139.6 |
| Change | prestarted | 9–24 | 75.1 / 80.7 | 4.3 / 4.7 | +7.0% | +7.9% | 72.2 / 77.8 | 153.8 / 156.2 | +1.6% | +1.6% | 167.0 / 176.3 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 340.5 / 319.8 | 475.0 / 465.0 | 12.0 / 12.0 | 4.8 / 4.8 | 11.4 / 10.9 | 60.7 / 58.8 |
| Same | 1–8 | 86.4 / 81.8 | 167.5 / 158.8 | 10.4 / 10.5 | 5.0 / 5.0 | 8.6 / 8.3 | 8.6 / 5.3 |
| Same | 9–24 | 75.2 / 80.2 | 152.5 / 161.2 | 10.3 / 10.3 | 5.0 / 5.0 | 8.0 / 7.8 | 12.4 / 12.7 |
| Change | First | 362.3 / 314.5 | 532.5 / 462.5 | 12.1 / 12.0 | 4.8 / 4.2 | 11.1 / 12.0 | 54.0 / 57.8 |
| Change | 1–8 | 79.1 / 81.9 | 157.5 / 155.0 | 10.3 / 10.4 | 5.0 / 5.0 | 8.3 / 8.7 | 7.2 / 4.9 |
| Change | 9–24 | 78.9 / 77.4 | 160.0 / 156.2 | 10.3 / 10.3 | 5.0 / 5.0 | 7.9 / 8.1 | 16.7 / 11.3 |

At SF 0.1, fresh calls 9–24 averaged 42.0 / 41.6 ms and prestarted calls 41.1 / 40.4 ms. Only prestarted CPU on calls 1–8 improved beyond controls in both orders. First actions were mixed by order in both modes.

At SF 0.25 fresh calls 9–24 rose 3.4 ms, with opposite signs across orders. Prestarted time increased from 77.6 to 81.6 ms for calls 1–8 and from 75.1 to 80.7 ms for calls 9–24. Those four changes exceeded same-wheel movement. Prestarted first-action CPU rose from 447.5 to 552.5 ms. Instrumented sessions did not show the same CPU loss. Treat those sessions as diagnostics because the extra runtime requests change scheduling.

## Reproduction

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| B | `Trial` | `3fd42a8f31f9fb15aa1deededc4bec7781d9c0e180b5805d52402628e1724354` |
| SF 0.1 customer | 15,000 rows | `df709df64b5db563e49408b581dd4235f53fca5be0599b0fd4e4cc459e7d40c1` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 region | 5 rows | `c0a50f0cce76e1ab00c7535adff70ce3909344b0c25a9c8fda06245eed0cb1df` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.25 customer | 37,500 rows | `bc1fafdcefa9ca59d1dac8a08b5f8c8dc017d994287db9279421012b2c4687b1` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 part | 50,000 rows | `0ac20d6b8df11a0da25aef01cf1544f9bc5f3080477397dd8eda89046bd1c9d7` |
| SF 0.25 region | 5 rows | `c0a50f0cce76e1ab00c7535adff70ce3909344b0c25a9c8fda06245eed0cb1df` |
| SF 0.25 supplier | 2,500 rows | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

| File | Rows | SHA-256 |
| --- | --- | --- |
| missing.parquet | 1,048,615 | `24bfd80ccb2605208970b791f9491e7b66102fc8512d922205b1ce85cab47e85` |
| optional.parquet | 1,048,615 | `7fc3ec2192369d3d68c4b0bcce63b466cd000843271cd8383979156228843352` |
| parts.parquet | 16,384 | `1f8d7fb6c41a3146cc6c6320b11a7a39879dc260c32febb223a5783c77d10803` |
| required.parquet | 1,048,615 | `f93c038ee7374a270123ab72716f6063502400b1be2e3b68a33be326d4320252` |
| zones.parquet | 2 | `d933c7ea0e72b98b2fa6835e61caab3c166101741b83cf4bc91bec9e37e06585` |

Use the [study function and RAM-backed setup](overnight-reader-widths.md#reproduce) with the harness at `9c3b7ad` or later. Keep all scratch on private executable tmpfs. Use loopback isolation and supervise with at least 60 GiB of available RAM and 32 GiB free on each volume.

```bash
cpus=(16 17 18 19)
study h13smallctrl "$A" "$AA" .1 32 5 8 8 --duckdb-threads 1
study h13smallpair "$A" "$B" .1 32 5 8 8 --duckdb-threads 1
study h13midctrl "$A" "$AA" .25 16 4 8 8 --duckdb-threads 1
study h13midpair "$A" "$B" .25 16 4 8 8 --duckdb-threads 1
```
