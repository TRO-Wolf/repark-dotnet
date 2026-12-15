# Regression checks for the left join experiment

The [main study](indexed-left-replay.md) describes the rejected builds and the reproduction procedure. These comparisons use A for the baseline and B for the first experimental wheel. Negative percentages mean less time. Peak memory and disk are in MiB. The same-wheel comparisons measure variation on this machine, without assigning statistical significance.

**The tight suite hid several losses.** Q13 saved about 98 ms in the first order. Across the 22 queries the warm total fell by only 79 ms in that order and by 68 ms in the reverse order. Q2, Q5, Q8 and Q9 each slowed in all four isolated pairs under tight limits, beyond the corresponding controls. Q4 also slowed consistently in the separate grouped and individual checks.

## Checks outside Q13

We used the same generated scale factor (SF) 0.1 tables on one pinned core for Q4, Q12, Q14, Q15 and Q19. Each invocation ran those five queries with four sessions apiece. In each entry the first percentage is ABBA and the second is BAAB. A negative change means lower warm time. We measured three comparisons separately.

- A/A used the unchanged baseline for all four invocations.
- Earlier change compared the engine at `8abf545` to A. It includes the [resident dimension optimization](resident-dimension-joins.md).
- A/B isolates the change for spilled left joins.

We selected a query for an individual run if both pooled medians were slower, or if both pairs within either order were slower. Those runs used a different core, six sessions per invocation and a new control for each query and limit. A dash means the grouped result did not trigger that check.

| Query | Limit | Grouped A/A | Earlier change | Grouped A/B | Individual A/A | Earlier change alone | Individual A/B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q4 | Default | +2.18% / +2.17% | -1.91% / +2.14% | +0.10% / +7.47% | -0.60% / -4.81% | +0.67% / -4.18% | +0.72% / +0.01% |
| Q4 | Tight | +0.41% / -2.07% | +0.48% / -0.55% | +3.24% / +2.39% | +1.75% / +0.63% | — | +2.76% / +4.32% |
| Q4 | Spill off | +0.59% / -6.84% | -0.26% / +1.39% | -1.45% / -0.84% | -2.42% / +4.39% | +0.01% / -1.81% | — |
| Q12 | Default | -2.71% / +0.63% | -0.30% / +2.55% | +0.45% / +0.07% | -3.69% / -4.23% | +1.55% / +0.13% | -0.09% / -4.53% |
| Q12 | Tight | +1.20% / -1.19% | -1.16% / +0.73% | +0.26% / -0.39% | — | — | — |
| Q12 | Spill off | +1.24% / -11.31% | -2.99% / -2.36% | +1.56% / +3.25% | -0.77% / -3.09% | — | +1.09% / +0.93% |
| Q14 | Default | +5.16% / +0.38% | -30.86% / -37.58% | +1.48% / +1.79% | +0.55% / -2.12% | — | -1.27% / -3.34% |
| Q14 | Tight | -0.36% / -0.27% | -38.45% / -38.12% | +1.85% / +0.26% | -1.64% / -3.22% | — | -0.57% / -0.30% |
| Q14 | Spill off | +1.32% / -19.53% | -0.38% / -1.39% | -2.18% / -0.75% | — | — | — |
| Q15 | Default | -0.94% / -2.04% | -4.09% / -5.00% | -0.32% / -1.15% | — | — | — |
| Q15 | Tight | -3.29% / -3.31% | -6.44% / -4.10% | -2.49% / -0.71% | — | — | — |
| Q15 | Spill off | +3.45% / -6.39% | +1.08% / +2.61% | -2.01% / +1.57% | +1.22% / -7.28% | +4.31% / -5.54% | -5.32% / -4.76% |
| Q19 | Default | -0.42% / -0.51% | +1.64% / +1.52% | -2.88% / -0.82% | -3.03% / +3.78% | -0.20% / +5.73% | — |
| Q19 | Tight | -3.57% / -1.74% | +0.16% / +3.35% | -0.77% / -0.30% | +0.20% / +0.45% | +3.87% / +1.30% | — |
| Q19 | Spill off | -1.56% / -6.17% | -0.67% / +0.11% | -0.76% / -0.56% | +1.15% / +1.76% | -0.15% / +3.11% | — |

### Time to first output and worker peaks

Each cell reports ABBA / BAAB order. Earlier rows show `8abf545` → A. A/B rows show A → B. The [driver](tpch.py) profiles the last session for each query after collecting its timed results. The reported worker peak includes earlier actions in that session.

| Query | Limit | Comparison | First pull ms | Worker peak MiB |
| --- | --- | --- | --- | --- |
| Q12 | Default | Earlier group | 63.10 → 62.86 / 61.53 → 63.12 | 110.74 → 97.93 / 111.19 → 110.32 |
| Q12 | Default | Earlier alone | 60.17 → 60.98 / 63.43 → 63.51 | 112.18 → 111.14 / 104.34 → 99.97 |
| Q12 | Default | A/B group | 62.14 → 62.40 / 61.15 → 61.20 | 111.61 → 104.12 / 98.74 → 106.45 |
| Q12 | Default | A/B alone | 61.10 → 60.99 / 64.92 → 61.95 | 113.15 → 105.06 / 110.27 → 110.30 |
| Q12 | Tight | Earlier group | 61.40 → 60.69 / 61.39 → 61.85 | 111.96 → 106.90 / 106.34 → 110.80 |
| Q12 | Tight | A/B group | 59.95 → 60.09 / 62.28 → 61.98 | 98.69 → 104.99 / 104.53 → 104.44 |
| Q12 | Spill off | Earlier group | 69.15 → 68.05 / 67.04 → 65.46 | 118.14 → 121.42 / 120.15 → 117.19 |
| Q12 | Spill off | A/B group | 67.36 → 68.32 / 65.23 → 67.36 | 120.51 → 118.21 / 118.41 → 122.81 |
| Q12 | Spill off | A/B alone | 68.08 → 68.89 / 68.38 → 69.08 | 121.84 → 118.09 / 118.40 → 121.81 |
| Q19 | Default | Earlier group | 79.04 → 80.32 / 78.70 → 79.84 | 117.91 → 123.09 / 111.59 → 123.13 |
| Q19 | Default | Earlier alone | 78.93 → 78.76 / 79.30 → 83.86 | 113.79 → 123.08 / 111.56 → 108.88 |
| Q19 | Default | A/B group | 82.74 → 80.34 / 79.33 → 78.67 | 114.07 → 114.12 / 109.20 → 123.08 |
| Q19 | Tight | Earlier group | 78.67 → 78.80 / 78.22 → 80.81 | 117.98 → 114.13 / 111.47 → 123.23 |
| Q19 | Tight | Earlier alone | 78.36 → 81.31 / 81.55 → 82.56 | 122.78 → 116.20 / 111.62 → 111.93 |
| Q19 | Tight | A/B group | 78.91 → 78.29 / 78.93 → 78.69 | 122.99 → 118.05 / 111.75 → 123.97 |
| Q19 | Spill off | Earlier group | 78.29 → 77.73 / 77.64 → 77.73 | 122.58 → 102.48 / 113.59 → 106.82 |
| Q19 | Spill off | Earlier alone | 78.14 → 78.00 / 78.23 → 80.70 | 113.66 → 102.68 / 111.50 → 111.67 |
| Q19 | Spill off | A/B group | 78.76 → 78.14 / 77.98 → 77.54 | 117.85 → 111.66 / 113.86 → 113.79 |

The earlier dimension change reduced Q14 warm time by 30.9–37.6% at defaults and 38.1–38.5% under tight limits. Its isolated Q19 tight first pull took longer in both orders, with mixed working-set changes. On Q12 at defaults the earlier change raised isolated warm medians within same-wheel variation. With B the Q12 spill-off first pull increased in both orders, while the worker peak moved in opposite directions. Q15 showed no consistent increase with B.

## All 22 queries

We ran all 22 queries at SF 0.1 on another pinned core, with one worker, one reader and two sessions per invocation. Each limit used its own unchanged-wheel control followed by the A/B comparison, first BAAB and then ABBA. Each side contributes four observations per query in each order. Both engines collected the complete result. The comparisons require matching inputs, columns and normalized rows, and zero tracked memory and spill bytes after profiling.

Times below are sums of per-query medians. They exclude setup and the separate profiling action. First pull and conversion are parts of warm collection. A/A reports the percentage change in total warm time with the same wheel on both sides.

| Limit | Order | A/A | Warm ms A → B | Change | Cold ms | First pull ms | Python ms | Max sibling load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Spill off | BAAB | -1.26% | 1447.49 → 1471.26 | +1.64% | 4993.44 → 5085.15 | 1436.07 → 1460.46 | 6.04 → 6.04 | 3.4% |
| Spill off | ABBA | -0.86% | 1470.40 → 1462.72 | -0.52% | 5040.67 → 5016.81 | 1459.75 → 1452.12 | 6.05 → 6.00 | 1.1% |
| Default | BAAB | -0.64% | 1852.46 → 1858.29 | +0.31% | 5454.84 → 5441.32 | 1838.66 → 1844.14 | 6.03 → 5.95 | 1.8% |
| Default | ABBA | -1.09% | 1857.40 → 1864.80 | +0.40% | 5472.34 → 5474.20 | 1841.45 → 1850.64 | 5.98 → 6.07 | 1.6% |
| Tight | BAAB | +0.06% | 2228.80 → 2149.72 | -3.55% | 5892.49 → 5886.64 | 2214.66 → 2135.37 | 6.03 → 6.00 | 4.1% |
| Tight | ABBA | -0.42% | 2208.05 → 2140.37 | -3.06% | 5849.80 → 5776.16 | 2193.98 → 2126.44 | 6.10 → 5.99 | 3.2% |

CPU, GC pauses, managed allocation and spill writes are sums of per-query profile medians. Tracked memory, worker and disk peaks are the largest per-query medians. Tree RSS covers an entire invocation and includes both engines. These peaks can occur at different times.

| Limit | Order | CPU ms | GC pause ms | Allocated MB | Tracked MiB | Worker MiB | Tree MiB | Peak disk MiB | Written MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Spill off | BAAB | 1486.41 → 1488.40 | 161.38 → 150.83 | 342.15 → 342.06 | 84.39 → 84.39 | 162.32 → 158.00 | 562.55 → 559.25 | 0.00 → 0.00 | 0.00 → 0.00 |
| Spill off | ABBA | 1478.14 → 1475.77 | 148.74 → 157.35 | 342.06 → 342.11 | 84.39 → 84.39 | 161.86 → 157.51 | 562.21 → 561.85 | 0.00 → 0.00 | 0.00 → 0.00 |
| Default | BAAB | 1855.63 → 1885.02 | 159.46 → 169.29 | 437.21 → 437.17 | 68.86 → 68.86 | 169.55 → 164.86 | 562.20 → 562.50 | 0.00 → 0.00 | 0.00 → 0.00 |
| Default | ABBA | 1869.30 → 1900.94 | 166.38 → 169.33 | 437.14 → 437.21 | 68.86 → 68.86 | 159.43 → 199.57 | 562.04 → 562.25 | 0.00 → 0.00 | 0.00 → 0.00 |
| Tight | BAAB | 2232.55 → 2167.80 | 186.15 → 171.99 | 453.86 → 420.76 | 13.34 → 13.34 | 165.72 → 167.48 | 562.02 → 560.03 | 6.97 → 7.18 | 32.13 → 32.13 |
| Tight | ABBA | 2232.03 → 2157.80 | 179.77 → 166.19 | 453.87 → 420.71 | 13.34 → 13.34 | 159.84 → 164.45 | 560.71 → 562.02 | 6.92 → 6.92 | 32.13 → 32.13 |

The next table gives warm changes in BAAB / ABBA order. Both signs are retained even when a difference is inside the same-wheel variation. A positive change means slower execution.

| Query | Spill off A/A | Spill off A/B | Default A/A | Default A/B | Tight A/A | Tight A/B |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | +1.43% / +0.02% | -0.11% / -0.06% | -0.95% / -5.94% | -1.07% / -1.89% | +0.72% / -3.85% | -3.93% / -1.35% |
| Q2 | +0.77% / -0.83% | +3.42% / +6.26% | +0.44% / -0.43% | +2.14% / +2.17% | -0.27% / -0.91% | +3.87% / +1.79% |
| Q3 | +0.34% / -0.19% | +0.30% / +1.52% | -1.94% / -1.52% | -1.78% / -1.70% | +1.21% / -0.97% | +2.65% / -2.67% |
| Q4 | +0.53% / -0.55% | +0.63% / -0.51% | -0.10% / +0.07% | -0.89% / +2.15% | +0.71% / +1.65% | +4.36% / +2.72% |
| Q5 | +0.00% / -1.68% | +1.39% / -1.69% | -0.63% / +0.68% | +0.73% / +0.87% | -0.50% / +1.55% | +1.09% / +0.58% |
| Q6 | -1.31% / -1.74% | +2.09% / -0.88% | -0.38% / +0.94% | +5.28% / +0.67% | -0.17% / -0.99% | +0.04% / +0.41% |
| Q7 | +0.41% / +0.85% | +12.40% / -1.25% | +0.21% / +0.61% | +1.90% / +0.94% | -0.04% / +0.71% | +1.00% / +3.78% |
| Q8 | -0.67% / -1.47% | +1.36% / +0.71% | -0.76% / +0.48% | +0.48% / +1.66% | +0.19% / -0.04% | +0.85% / +0.28% |
| Q9 | -2.86% / -3.87% | -1.18% / -0.45% | -5.16% / -0.43% | +3.23% / -1.37% | -2.69% / +0.22% | +3.90% / +4.98% |
| Q10 | -1.92% / -1.77% | -2.27% / -1.44% | +0.64% / -3.56% | +1.00% / -1.55% | +0.01% / -1.56% | -1.31% / +4.02% |
| Q11 | +0.21% / -0.68% | +1.97% / +0.01% | -0.92% / -0.15% | +0.50% / +1.42% | -1.83% / -2.05% | +0.81% / +2.34% |
| Q12 | +3.26% / +0.70% | -1.67% / -4.58% | +0.48% / -1.42% | -1.86% / +1.12% | -4.45% / -1.22% | -2.65% / -1.64% |
| Q13 | +1.62% / -2.76% | +2.84% / +1.72% | +0.16% / -1.31% | +0.97% / +1.13% | +1.41% / -0.42% | -47.05% / -45.94% |
| Q14 | -2.37% / +0.09% | +0.97% / +1.17% | +0.67% / +0.92% | +0.89% / +0.46% | +0.38% / -0.07% | +1.53% / +0.63% |
| Q15 | -4.36% / +0.21% | -0.75% / +0.96% | +1.30% / +0.14% | -0.10% / -2.19% | +0.77% / -2.60% | -3.11% / +0.60% |
| Q16 | -0.76% / +0.01% | +2.13% / +3.23% | +0.04% / +0.53% | +1.23% / +0.08% | -0.73% / +3.36% | +1.73% / -0.91% |
| Q17 | -3.01% / +0.19% | +10.51% / -2.57% | -1.40% / -0.53% | -0.74% / -0.26% | +1.33% / -1.00% | -0.59% / +2.40% |
| Q18 | -7.22% / -2.82% | +8.81% / -1.00% | +1.18% / -0.53% | -1.43% / +0.93% | +0.36% / -0.87% | +2.56% / +0.82% |
| Q19 | -0.65% / -0.11% | -0.66% / +0.96% | -0.38% / +0.19% | -0.42% / -0.29% | +0.33% / -0.18% | -1.48% / -0.03% |
| Q20 | -5.45% / +1.14% | -1.72% / -0.14% | +0.37% / -2.17% | +0.36% / +1.06% | +0.79% / +0.17% | -0.74% / -2.03% |
| Q21 | -0.54% / +0.49% | +0.01% / -3.21% | +0.36% / -0.98% | -3.87% / +6.10% | +1.56% / -0.04% | +0.74% / +0.64% |
| Q22 | -3.08% / -1.34% | -0.79% / +2.45% | +0.55% / -3.26% | +4.59% / -1.10% | +0.85% / -0.53% | +7.83% / -0.38% |

At defaults Q9 still had the largest warm gap to DuckDB on B, 165 and 160 ms. The cold gaps were 316 and 312 ms. Only Q13 gained indexed build rows under tight limits, from zero to 148,318. The small changes in Q9 spill bytes and Q20 staged rows also occurred on unchanged wheels. The largest median worker peak in the tight suite rose by 1.76 and 4.61 MiB even though total managed allocation fell by about 33 MB.

### Follow-up on the suite losses

For each query and limit, we checked whether both warm median increases exceeded the absolute movement on the same wheel or all four invocation pairs were slower. For combinations meeting either condition, we ran the query alone on a different core with six sessions per invocation. We used the earlier individual checks for combinations already measured separately.

These additional checks show ABBA / BAAB results. The final column counts slower invocation pairs out of four. A decrease in the suite total can coexist with a repeatable loss on an individual query.

| Limit | Query | A/A | A/B | Warm ms A → B | First pull ms A → B | Slower pairs |
| --- | --- | --- | --- | --- | --- | --- |
| Spill off | Q2 | -4.85% / +2.34% | +1.61% / +0.95% | 25.97 → 26.39 / 26.24 → 26.49 | 25.47 → 25.95 / 25.82 → 26.04 | 2 |
| Spill off | Q14 | -0.52% / -1.10% | +0.35% / -0.97% | 46.93 → 47.09 / 47.28 → 46.83 | 46.68 → 46.83 / 47.03 → 46.59 | 3 |
| Spill off | Q16 | -0.22% / -0.17% | +0.03% / -0.81% | 33.54 → 33.55 / 33.38 → 33.11 | 32.20 → 32.12 / 32.02 → 31.73 | 2 |
| Default | Q2 | +0.24% / +1.76% | +3.56% / +2.02% | 66.68 → 69.05 / 66.48 → 67.83 | 66.09 → 68.50 / 65.93 → 67.25 | 4 |
| Default | Q5 | -0.35% / +0.24% | +0.93% / +0.88% | 89.53 → 90.37 / 89.81 → 90.60 | 89.16 → 89.94 / 89.44 → 90.19 | 4 |
| Default | Q7 | -0.46% / +2.48% | +0.88% / +1.10% | 71.01 → 71.64 / 70.86 → 71.64 | 70.60 → 71.20 / 70.43 → 71.23 | 4 |
| Default | Q8 | +0.02% / +1.14% | +1.14% / +1.04% | 78.39 → 79.28 / 80.55 → 81.39 | 77.94 → 78.88 / 80.13 → 80.91 | 4 |
| Default | Q20 | -0.30% / -1.49% | +0.14% / -0.05% | 102.86 → 103.00 / 104.04 → 103.99 | 102.46 → 102.57 / 103.64 → 103.56 | 2 |
| Tight | Q2 | +0.80% / +0.22% | +1.74% / +3.00% | 63.26 → 64.36 / 62.82 → 64.71 | 62.70 → 63.81 / 62.28 → 64.15 | 4 |
| Tight | Q5 | +0.00% / -0.45% | +0.90% / +1.51% | 89.60 → 90.40 / 89.53 → 90.87 | 89.17 → 90.00 / 89.12 → 90.41 | 4 |
| Tight | Q7 | -0.04% / +0.73% | +2.15% / +0.64% | 71.53 → 73.07 / 70.82 → 71.27 | 71.11 → 72.58 / 70.41 → 70.84 | 3 |
| Tight | Q8 | -0.19% / +0.06% | +2.78% / +0.75% | 78.74 → 80.92 / 78.49 → 79.08 | 78.32 → 80.48 / 78.06 → 78.66 | 4 |
| Tight | Q9 | -0.23% / -0.14% | +4.22% / +4.39% | 249.36 → 259.88 / 249.43 → 260.39 | 248.68 → 259.23 / 248.78 → 259.73 | 4 |

### Why Q4 matters

Q4 uses a semi join. All 322,082 qualifying line items were scanned during block replay. Of 5,552 orders entering the runtime filter, 376 were dropped. Each run staged 327,258 rows in total, recorded zero indexed rows, wrote 2,787,784 bytes in 16 runs and peaked at 1,105,488 tracked bytes. The table compares grouped, isolated and full-suite runs. The join column is the operator's exclusive time in a separate profile.

| Context | Order | A/A | Warm ms A → B | Change | Pair 1 | Pair 2 | Join ms | Worker CPU ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Group | ABBA | +0.41% | 99.60 → 102.83 | +3.24% | +2.85% | +3.24% | 74.30 → 75.90 | 99.88 → 101.93 |
| Group | BAAB | -2.07% | 99.47 → 101.85 | +2.39% | +1.49% | +3.30% | 73.54 → 74.90 | 99.46 → 100.79 |
| Alone | ABBA | +1.75% | 98.66 → 101.39 | +2.76% | +2.76% | +2.84% | 73.70 → 74.86 | 100.79 → 100.37 |
| Alone | BAAB | +0.63% | 100.44 → 104.79 | +4.32% | +3.57% | +4.87% | 75.77 → 77.80 | 103.58 → 105.42 |
| Suite | BAAB | +0.71% | 98.55 → 102.85 | +4.36% | +4.33% | +2.85% | 72.57 → 75.99 | 98.35 → 102.75 |
| Suite | ABBA | +1.65% | 98.85 → 101.53 | +2.72% | +3.44% | -2.51% | 73.04 → 76.62 | 99.74 → 102.82 |

All six warm losses exceeded the corresponding A/A change. Eleven of twelve invocation pairs were slower. The same Q4 input and output on a different core let us check how the result changes with session length. Each invocation below used two sessions of 31 actions apiece. A total is the median of the four session totals per wheel, including the cold action. The last column uses the median within each session for repeats 21–30 and then the median across those sessions. We measured controls before changing wheels.

| Compilation | Order | A/A total | A/B total s | Change | Cold ms | First repeat ms | Repeats 21–30 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Default | ABBA | +3.27% | 3.34 → 3.33 | -0.35% | 257.86 → 259.97 | 98.65 → 101.64 | 98.96 → 99.82 |
| Default | BAAB | +2.71% | 3.24 → 3.49 | +7.89% | 268.14 → 269.70 | 99.53 → 103.89 | 97.77 → 102.78 |
| Tiering off | ABBA | +0.56% | 3.23 → 3.25 | +0.42% | 267.21 → 258.34 | 98.99 → 100.84 | 96.81 → 98.99 |
| Tiering off | BAAB | -1.46% | 3.24 → 3.33 | +2.90% | 264.73 → 263.95 | 99.18 → 102.33 | 98.98 → 102.35 |

Total time moved in both directions under the default runtime settings. Neither a longer session nor disabling tiered compilation consistently removed the increase on the first repeat.

The installed wheels contain ReadyToRun code. A separate diagnostic disabled ReadyToRun and tiered compilation and recorded diffable JIT listings. Of 490 QEngine method bodies recorded on each side, 489 had identical listing text. The outer partition iterator differed, with 6,572 bytes of generated code on A and 6,595 on B. Its block matching loop had identical listing text and 1,796 bytes on each side. This checks the forced compilation path only. It cannot identify which native instructions ran in the default wheel.

### Checking precompiled code

We held tiered compilation off on another core. We compared both installed wheels as published, then excluded just the QEngine assembly from ReadyToRun. The runtime libraries kept their normal precompiled code in both cases. A separate trace of `MatchArrowBlock` confirmed that the runtime compiled that loop on demand only with the exclusion. The table uses fresh runs without tracing, the same 31 actions per session and the same aggregation as above.

| Compilation | Order | A/A total | A/B total s | Change | Cold ms | First repeat ms | Repeats 21–30 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ReadyToRun | ABBA | +0.05% | 3.19 → 3.26 | +2.24% | 263.00 → 259.27 | 98.94 → 101.32 | 97.10 → 99.46 |
| ReadyToRun | BAAB | +0.42% | 3.17 → 3.25 | +2.43% | 258.27 → 258.10 | 98.60 → 101.33 | 96.67 → 99.16 |
| Engine JIT | ABBA | -0.45% | 3.16 → 3.20 | +1.50% | 669.37 → 683.85 | 84.51 → 86.84 | 82.27 → 82.58 |
| Engine JIT | BAAB | +0.25% | 3.15 → 3.12 | -1.13% | 663.39 → 660.71 | 85.15 → 83.87 | 82.15 → 81.10 |

The Q4 loss persisted in both orders with the precompiled engine. With QEngine compiled on demand, the direction varied by order. Cold time also rose from about 260 to 670 ms. This control shows that code generation matters to this comparison. It does not isolate an individual instruction or explain the other affected queries. We kept all deployment and runtime settings unchanged.
