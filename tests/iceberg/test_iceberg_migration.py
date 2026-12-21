"""Track the original contracts until their native replacements are independently verified."""

from __future__ import annotations

import ast
import json
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_ICE = _ROOT / "scripts/iceberg"


def test_native_migration_matrix_preserves_baseline_contracts() -> None:
    matrix = json.loads((_ICE / "native-matrix.json").read_text())
    ownership = matrix["baselineTestOwnership"]
    assert sum(len(tests) for tests in ownership.values()) == 70
    for filename, ids in ownership.items():
        remaining = _ICE / filename
        if remaining.exists():
            tree = ast.parse(remaining.read_bytes())
            current = {fn.name for fn in tree.body if isinstance(fn, ast.FunctionDef)}
        else:
            current = set()
        for name, wave in ids.items():
            assert wave in {f"N{i}" for i in range(13)}
            if name not in current:
                replacement = matrix.get("replacements", {}).get(f"{filename}::{name}")
                assert replacement and any(
                    case.get("evidence") == replacement and case["status"] == "supported" for case in matrix["cases"]
                ), f"Missing native migration evidence for {name}"
    python = "\n".join(path.read_text() for path in (_ROOT / "tests").rglob("test_native_iceberg*.py"))
    python += "\n" + "\n".join((_ICE / name).read_text() for name in ownership)
    for case in matrix["cases"]:
        assert case["profile"] in matrix["profiles"]
        assert case["status"] in {"supported", "partial", "rejected", "unqualified"}
        if case["status"] == "unqualified":
            assert case["wave"]
            continue
        evidence = case["evidence"]
        if "::" in evidence:
            filename, function = evidence.split("::")
            directory = _ROOT if filename.startswith("tests/") else _ICE
            assert f"def {function}(" in (directory / filename).read_text()
        elif "." in evidence:
            cls, method = evidence.split(".")
            # A native test class may be split across Class.cs and Class.Topic.cs.
            files = (p for p in (_ROOT / "tests").glob(f"QEngine*Tests/**/{cls}*.cs") if p.stem.split(".")[0] == cls)
            assert sum(f" {method}(" in path.read_text() for path in files) == 1, evidence
        elif case["profile"] == "iceberg-spark":
            assert f"def {evidence}(" in (_ICE / "spark_roundtrip.py").read_text()
        else:
            assert f"def {evidence}(" in python


def test_external_iceberg_backend_cannot_return_through_tools_or_packaging() -> None:
    """Cover source and development paths that are never imported by the installed-wheel suite."""
    import re

    dependency = re.compile(r"pyiceberg(?:[-_.]core)?", re.IGNORECASE)
    for directory in ("python", "scripts", "tests", "tools", "examples", ".github"):
        for path in (_ROOT / directory).rglob("*"):
            if not path.is_file() or set(path.parts) & {"__pycache__", ".venv", "bin", "obj", "build"}:
                continue
            if path.suffix in {".lock", ".toml", ".yml", ".yaml", ".sh", ".in"}:
                assert not dependency.search(path.read_text()), path
            if path.suffix != ".py":
                continue
            for node in ast.walk(ast.parse(path.read_bytes())):
                if isinstance(node, ast.Import):
                    assert not any(dependency.match(alias.name) for alias in node.names), path
                elif isinstance(node, ast.ImportFrom):
                    assert not dependency.match(node.module or ""), path
                elif isinstance(node, ast.Call):
                    name = ast.unparse(node.func)
                    if name.endswith(("import_module", "__import__", "load_catalog")):
                        assert not any(dependency.search(ast.unparse(arg)) for arg in node.args), path
                    if name in {"pl.scan_iceberg", "polars.scan_iceberg"}:
                        raise AssertionError(f"Use native manifest planning instead of Polars/PyIceberg for {path}")
                elif isinstance(node, ast.Constant) and isinstance(node.value, str) and dependency.search(node.value):
                    # Only explicit absence checks may name the forbidden distributions.
                    assert path.name in {
                        "check_install.py",
                        "test_iceberg_migration.py",
                        "test_native_iceberg.py",
                        "test_native_iceberg_writes.py",
                        "test_native_iceberg_binary.py",
                        "test_partition_evolution.py",
                    }, path
    assert not dependency.search((_ROOT / "mypy.ini").read_text())
