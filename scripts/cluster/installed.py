"""Identify the wheel and check the installed Python and native runtime files against it."""

from __future__ import annotations

import hashlib
from importlib.metadata import version
from pathlib import Path
from typing import Any, cast
from zipfile import ZipExtFile, ZipFile


def installed_artifact(wheel: Path | str) -> dict[str, Any]:
    import repark_dotnet

    package_root = Path(repark_dotnet.__file__).resolve().parent
    prefix = f"repark_dotnet-{version('repark-dotnet')}.data/purelib/repark_dotnet/"
    with ZipFile(wheel) as archive:
        files = [p for p in archive.namelist() if p.startswith(prefix) and not p.endswith("/")]
        if prefix + "_bin/RePark.Cli" not in files:
            raise ValueError("Expected a self-contained Linux wheel")
        for member in files:
            installed = package_root / member.removeprefix(prefix)
            with installed.open("rb") as local, archive.open(member) as bundled:
                if (
                    hashlib.file_digest(local, "sha256").digest()
                    != hashlib.file_digest(cast(ZipExtFile, bundled), "sha256").digest()
                ):
                    raise ValueError(f"Installed file differs from wheel: {member}")
    with open(wheel, "rb") as artifact:
        return {
            "wheel": Path(wheel).name,
            "sha256": hashlib.file_digest(artifact, "sha256").hexdigest(),
            "verifiedPackageFiles": len(files),
        }


if __name__ == "__main__":
    import json
    import sys

    print(json.dumps(installed_artifact(sys.argv[1])))
