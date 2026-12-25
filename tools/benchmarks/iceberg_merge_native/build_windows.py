"""Build identical experimental wheel snapshots differing only in a private insert-window constant."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--dotnet", required=True, type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[3]
    output = args.output_dir.resolve()
    if any(output.is_relative_to(root / directory) for directory in ("src", "python")):
        parser.error("Place experiment output outside src/ and python/")
    output.mkdir(parents=True, exist_ok=False)
    source = output / "w1"
    source.mkdir()
    for directory in ("python", "src"):
        shutil.copytree(
            root / directory,
            source / directory,
            ignore=shutil.ignore_patterns("bin", "obj", "_bin", "__pycache__", "build", "*.egg-info"),
        )
    for relative in ("Directory.Build.props", "global.json", "LICENSE", "scripts/build_wheel.py"):
        (source / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / relative, source / relative)
    file = Path("src/RePark/Storage/Iceberg/IcebergRowMutation.MergeSpill.cs")
    before = (source / file).read_text()
    pattern = r"private const int InsertReconciliationRows = (?:1|256);"
    if len(re.findall(pattern, before)) != 1:
        raise ValueError("Expected one private W=1/W=256 constant; inspect the source before building controls")
    (source / file).write_text(re.sub(pattern, "private const int InsertReconciliationRows = 1;", before))
    candidate = output / "w256"
    shutil.copytree(source, candidate)
    (candidate / file).write_text(re.sub(pattern, "private const int InsertReconciliationRows = 256;", before))
    hashes = {}
    for label, tree in (("w1", source), ("w256", candidate)):
        hashes[label] = {
            str(path.relative_to(tree)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(tree.rglob("*"))
            if path.is_file()
        }
    differences = [name for name in hashes["w1"] if hashes["w1"][name] != hashes["w256"][name]]
    if differences != [str(file)]:
        raise ValueError(f"Unexpected snapshot differences: {differences}")
    (output / "source-manifest.json").write_text(
        json.dumps({"only_changed_file": str(file), "hashes": hashes}, indent=2) + "\n"
    )
    environment = os.environ.copy()
    environment["PATH"] = str(args.dotnet.resolve().parent) + os.pathsep + environment["PATH"]
    environment["DOTNET_ROOT"] = str(args.dotnet.resolve().parent)
    for label, tree in (("w1", source), ("w256", candidate)):
        with (output / f"{label}-build.log").open("w") as log:
            subprocess.run(
                [sys.executable, str(tree / "scripts/build_wheel.py"), "--out", str(output / f"{label}-wheel")],
                cwd=tree,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
            )
        print(f"Built {label}", flush=True)


if __name__ == "__main__":
    main()
