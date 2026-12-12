from __future__ import annotations

import json
from pathlib import Path

import pytest
from inventory import worker_lease, workers


def test_private_guests_and_explicit_physical_worker_inventory(tmp_path: Path) -> None:
    state = tmp_path / "guests.json"
    pair = [{"name": name, "ssh": 22, "port": 7443} for name in ("a", "b")]
    state.write_text(json.dumps(pair))
    assert workers(tmp_path) == pair
    for g in pair:
        g.update(host=g["name"], sshUser="qetest", tlsName=g["name"])
    state.write_text(json.dumps(pair))
    with pytest.raises(ValueError, match="explicit test role"):
        workers(tmp_path)
    for g in pair:
        g["dedicatedRecoveryWorker"] = True
    state.write_text(json.dumps(pair))
    assert workers(tmp_path) == pair


def test_fault_injection_excludes_shared_and_concurrent_uses(tmp_path: Path) -> None:
    with worker_lease(tmp_path, fault_injection=False), worker_lease(tmp_path, fault_injection=False):
        with pytest.raises(RuntimeError), worker_lease(tmp_path, fault_injection=True):
            pass
    with worker_lease(tmp_path, fault_injection=True):
        with pytest.raises(RuntimeError), worker_lease(tmp_path, fault_injection=False):
            pass
