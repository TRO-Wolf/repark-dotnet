# Two-host shuffle and recovery drill

The drill runs the Linux wheel on a coordinator and two Ubuntu 24.04 KVM guests on one physical machine. Each guest has its own kernel, boot identity, disk, service process and private scratch space. Data reaches the reducers over mutually authenticated TLS. The coordinator verifies the installed package bytes against the supplied wheel on all three systems.

## Offline process recovery

For a synthetic drill on a single Linux host, install the wheel and PyArrow and run the following from the repository root. The [offline runner](../scripts/iceberg/offline.sh) needs user and network namespaces. Linux process descriptors limit fault injection to the native children started for this drill.

```bash
scripts/iceberg/offline.sh "$PY" scripts/distributed/qualify_merge_loss.py \
    --sequential-worker-loss --rows-per-partition 8192
```

The drill observes two concurrent workers, kills three sort attempts in sequence, exhausts one shard's retries and resumes with committed results intact. It checks the exact ordered result and a second replay. This exercises local process loss. Separate hosts are still needed to qualify machine loss.

## Reproduce on Linux x86-64

The host needs access to `/dev/kvm`, QEMU x86 and its image utility, 4 MiB OVMF firmware, genisoimage, OpenSSH, OpenSSL, uv, CPython 3.12 and JDK 21. Allow at least 3 GiB of physical memory for the two guests in addition to the coordinator and Spark. The instructions assume the release wheel has passed `scripts/verify_release.sh`.

Use an Ubuntu Minimal amd64 cloud image and its published checksum, the Noble amd64 libicu74 package from a signed Ubuntu package index, and the PyArrow wheel pinned in `scripts/runtime-linux-py312.lock`. The reference image was build `20261203` with SHA-256 `104057a8e744fa36b713544e6b8e73dc7af2ecbfd4fc24914b518b708906041d`. [Ubuntu image archive](https://cloud-images.ubuntu.com/minimal/releases/noble/release-20261203/)

Run from the repository root. Set `IMAGE` and `ICU_DEB` to the downloaded files. Use a new state directory for each pair of guests. Ports bind only to loopback. Private test credentials and guest overlays stay in that directory.

```bash
STATE=.tools/drill-guests
WHEEL=dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
mkdir -p .tools/drill-packages
python3 -m pip download --only-binary=:all: --platform manylinux_2_28_x86_64 \
    --python-version 312 --implementation cp --abi cp312 --no-deps --require-hashes \
    -r scripts/runtime-linux-py312.lock -d .tools/drill-packages
uv venv --python 3.12 .tools/drill-coordinator
PY=.tools/drill-coordinator/bin/python
uv pip install --python "$PY" .tools/drill-packages/pyarrow-*.whl "$WHEEL" pyspark==4.3.0
python3 scripts/cluster/guests.py up --state "$STATE" --image "$IMAGE"
python3 scripts/cluster/guests.py deploy --state "$STATE" --wheel "$WHEEL" \
    --arrow .tools/drill-packages/pyarrow-*.whl --icu-deb "$ICU_DEB"
env -u PYTHONPATH -u REPARK_CLI -u QENGINE_CLI SPARK_LOCAL_IP=127.0.0.1 \
    "$PY" scripts/cluster/recovery_drill.py --state "$STATE" --wheel "$WHEEL" \
    --work .tools/drill-checkpoint --report artifacts/verification/cluster-recovery.json
python3 scripts/cluster/guests.py down --state "$STATE"
```

The work directory must be new. The supervisor leaves the inputs, exchanges and receipts available for inspection and returns a nonzero exit on failure. Run the teardown command even after a failed drill. It stops only the guests associated with that state directory.

## Acceptance checks

1. Generate four Parquet partitions with 262,144 rows, including exact duplicates, null keys, null measures, signed decimal charges and a large hot key. Compare six group aggregates and their Arrow schema against pinned Spark and one native process. Run the same plan with two distinct local reducer processes.
2. Start a new coordinator process with two remote reducers. A relay pauses a live TLS upload to the second guest. Verify that the first reducer committed and the interrupted guest contains a positive, partial input file. Kill the second worker and the coordinator with SIGKILL.
3. Restart the service and coordinator against the same checkpoint. Verify that all four map receipts, both exchange receipts and the first reducer receipt are unchanged. Check the recovered results, total row counts, global commit and cleanup on both guests.
4. Run inner and left composite-key equijoins with duplicates on both sides, nulls and skew. Compare the complete sorted result and Arrow schema against Spark and single-process RePark .NET, including unmatched left rows and join multiplicities. Confirm both hosts participated, each side's input row counts sum correctly, and replay keeps the same winners.

The generated JSON contains wheel hashes, host and process identities, bytes staged at interruption, committed attempt IDs, and per-bucket row and byte counts for aggregation and each join. The coordinator checkpoint stays on the original disk. Physical-machine failure and loss of the checkpoint volume require separate drills. [Remote worker operations](remote-reducers.md)

## Resource supervision on dedicated hosts

Wrap the supervisor with [the resource watcher](../scripts/ci/watch_resources.py). The watchdog writes a JSONL timeline and a JSON summary. It samples the coordinator and both workers, checks RAM and disk reserves before starting, and terminates the task if a host falls below its reserve or measurements fail. On Linux the RAM check includes cgroup v2 memory ceilings. The local process-tree RSS estimate sums resident pages across the sampled task and descendants, which can count shared pages more than once.

The default test inventory uses two disposable KVM guests. For two separately provisioned physical Linux test workers, install the same wheel on the coordinator and workers, configure the dedicated service and create a private state directory on storage shared by the test tasks. Use a single such directory for all jobs targeting that worker pair. The recovery drill holds an exclusive lock during fault injection.

- Put `ca.pem`, `coordinator.pem`, `coordinator.key`, an SSH identity named `login`, and the pinned SSH `known_hosts` file in the state directory.
- Set up each test login's `~/stage/env/bin/python`, `~/stage/scratch`, and `~/stage/<wheel filename>`. Start a system service named `repark-pilot-reducer.service` (legacy `qengine-pilot-reducer.service` may still be used in older deployments) under that login. Configure the service for manual restart during the drill, and grant the test login permission to start and reset that dedicated unit with `sudo -n systemctl`. The TLS `ready()` PID must match the unit's main PID.
- Write two entries to `guests.json` with the test machine's hostname, address, SSH port and user, reducer port, TLS server name, and explicit test role. For example, an entry has the shape `{"name":"rp-test-a","host":"rp-test-a.internal","ssh":22,"sshUser":"rptest","port":7443,"tlsName":"rp-test-a.internal","dedicatedRecoveryWorker":true}`.
- Set `REPARK_PILOT_RECOVERY_TOPOLOGY=two-physical-hosts` (legacy `QENGINE_PILOT_RECOVERY_TOPOLOGY` fallback) for the physical run. The drill checks the hosts' reported virtualization type, distinct kernel boot IDs, authenticated native build and wheel bytes before interrupting the worker. The simulated failure kills the reducer service and coordinator processes. Power loss, a network partition and loss of the checkpoint disk are separate failure modes.
