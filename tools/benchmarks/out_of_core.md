# Wide out-of-core sort

The QEngine 0.3 Release host sorted a 551,870,776-byte uncompressed Arrow IPC input on December 5, 2026. The input was **5.007 times the highest measured worker RSS** across a profile action and a separate execute action. Both actions used the same C# physical plan and a 24 MiB retained-state allowance.

The input contained 262,144 unique events, each appearing twice. Each record carried an account ID, event ID, signed integer amount and a 1,024-byte UTF-8 memo. A deterministic permutation scattered the copies throughout the file. The C# engine sorted all four retained columns by ascending account and descending event ID. The independent Python verifier calculated the expected ID, account, amount and memo at every output position. It checked all 524,288 rows, including duplicate multiplicity. Input generation and output verification operated in batches.

| Measurement | Observed |
| --- | ---: |
| Input size | 551,870,776 bytes |
| Profile host peak working set | 110,223,360 bytes |
| Maximum child RSS across both actions (Linux) | 110,223,360 bytes |
| Peak accounted operator state | 9,431,384 bytes |
| Peak simultaneous spill | 1,006,187,904 bytes |
| Logical spill bytes written over all runs | 4,266,905,776 bytes |
| Run files created over the profile action | 280 |
| Profile execution time | 16.409 s |
| Profile CPU time | 17.583 s |
| Execute and verify wall time | 17.407 s |
| Generate input wall time | 1.739 s |
| Operator reservations after the profile | 0 bytes |
| Spill entries remaining after verification | 0 |

The input exceeded RAM used by the native worker. The machine had sufficient RAM to cache the files, so these timings include operating-system caching and do not measure cold-storage latency. The repeated merges wrote 7.73 times the input size to logical spill files and required temporary space reaching 1.82 times the input size. Physical device traffic depends on the filesystem and cache. The profile excludes client serialization and verification. The second time includes fresh host startup, Arrow IPC transport and full verification by a Python caller.

The measurement used Linux x86-64 on an AMD Ryzen Threadripper 3970X with local NVMe storage, .NET 11.0.0, CPython 3.10.20 and PyArrow 25.0.1. The script requires at least a two-to-one input-to-worker RSS ratio by default and exits with failure if the run fails that check. Timings represent one run per action.

```bash
python tools/benchmarks/out_of_core.py
```

The default run uses temporary input and spill directories on one filesystem. Pass `--work-dir /path` to select that filesystem. Provision space for the input and simultaneous spill. `--events`, `--payload-bytes`, `--memory-mib` and `--spill-mib` control the workload and budget. A smaller smoke run can use `--events 2049 --memory-mib 1 --min-input-ratio 0`.
