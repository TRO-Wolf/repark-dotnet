"""Check the actual installed distributions, including transitive dependencies and extras."""

from __future__ import annotations

import re
import sys
from importlib import metadata, util
from pathlib import Path


def check_install() -> None:
    forbidden = {"pyiceberg", "pyiceberg-core"}

    def normalize(name: str) -> str:
        return re.sub(r"[-_.]+", "-", name).lower()

    distributions = list(metadata.distributions())
    installed = {normalize(dist.metadata["Name"]) for dist in distributions}
    if installed & forbidden or any(util.find_spec(name.replace("-", "_")) is not None for name in forbidden):
        raise RuntimeError("The installed environment contains an external Python Iceberg implementation")
    engines = [dist for dist in distributions if normalize(dist.metadata["Name"]) == "repark-dotnet"]
    if len(engines) != 1:
        raise RuntimeError("Expected exactly one installed repark-dotnet distribution")
    dist = engines[0]
    spec = util.find_spec("repark_dotnet")
    if (
        spec is None
        or spec.origin is None
        or Path(spec.origin).resolve() != Path(str(dist.locate_file("repark_dotnet/__init__.py"))).resolve()
    ):
        raise RuntimeError("RePark .NET imports must come from the installed wheel")
    for requirement in dist.requires or []:
        package = re.split(r"[^.a-zA-Z0-9_-]", requirement.strip(), maxsplit=1)[0]
        if normalize(package) in forbidden:
            raise RuntimeError("The wheel declares an external Python Iceberg dependency")
    from repark_dotnet.iceberg import Catalog, NativeCatalog

    if Catalog is not NativeCatalog or any(
        name.split(".")[0] in {"pyiceberg", "pyiceberg_core"} for name in sys.modules
    ):
        raise RuntimeError("The public catalog must resolve directly to the native implementation")
    print(f"repark-dotnet {dist.version} uses the native Iceberg catalog")


if __name__ == "__main__":
    check_install()
