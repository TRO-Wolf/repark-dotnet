"""Build a platform wheel containing the C# host and its .NET runtime."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import sysconfig
import tempfile
from email.parser import BytesParser
from pathlib import Path
from typing import Any
from xml.etree import ElementTree
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
SETUP = """from setuptools import setup
from setuptools.command.bdist_wheel import bdist_wheel

class PlatformWheel(bdist_wheel):
    def finalize_options(self):
        super().finalize_options()
        self.root_is_pure = False

    def get_tag(self):
        return "py3", "none", PLATFORM_TAG

setup(cmdclass={"bdist_wheel": PlatformWheel})
"""


def digest(path: Path, algorithm: str = "sha256") -> str:
    hasher = hashlib.new(algorithm)
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            hasher.update(block)
    return hasher.hexdigest()


def bundled_packages(project: Path, publish: Path, rid: str) -> list[dict[str, Any]]:
    assets = json.loads((project / "obj/project.assets.json").read_text())
    deps_file = next((project / "bin/Release").glob(f"*/{rid}/RePark.Cli.deps.json"))
    libraries = json.loads(deps_file.read_text())["libraries"]
    locked = json.loads((ROOT / "src/RePark.Cli/packages.lock.json").read_text())["dependencies"]["net11.0"]
    components = []
    for library, details in libraries.items():
        if details["type"] not in ("package", "runtimepack"):
            continue
        name, version = library.removeprefix("runtimepack.").split("/")
        subpath = Path(name.lower()) / version
        folder = next(Path(cache) / subpath for cache in assets["packageFolders"] if (Path(cache) / subpath).is_dir())
        if details["type"] == "package":
            restored = assets["libraries"][library]
            if locked[name]["resolved"] != version or locked[name]["contentHash"] != restored["sha512"]:
                raise ValueError(f"Restored {library} differs from the source lock")
        purl = f"pkg:nuget/{name}@{version}"
        component = {
            "bom-ref": purl,
            "type": "library",
            "name": name,
            "version": version,
            "purl": purl,
            "hashes": [{"alg": "SHA-512", "content": digest(next(folder.glob("*.nupkg")), "sha512")}],
        }
        license = ElementTree.parse(next(folder.glob("*.nuspec"))).find(".//{*}license")
        if license is not None and license.get("type") == "expression":
            component["licenses"] = [{"expression": license.text}]
        components.append(component)
        for file in folder.iterdir():
            if file.name.lower().startswith(("license", "notice", "third-party-notice")):
                shutil.copy2(file, publish / f"{name}-{file.name}")
    return sorted(components, key=lambda c: c["purl"])


def write_inventory(wheel: Path, components: list[dict[str, Any]], rid: str, requirement: str) -> None:
    version = wheel.name.split("-")[1]
    package = f"pkg:pypi/repark-dotnet@{version}"
    external = {
        "type": "library",
        "bom-ref": "pkg:pypi/pyarrow",
        "purl": "pkg:pypi/pyarrow",
        "name": "pyarrow",
        "properties": [{"name": "repark-dotnet:install-requirement", "value": requirement}],
    }
    inventory = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "bom-ref": package,
                "purl": package,
                "name": "repark-dotnet",
                "version": version,
                "hashes": [{"alg": "SHA-256", "content": digest(wheel)}],
                "properties": [{"name": "repark-dotnet:runtime-identifier", "value": rid}],
            }
        },
        "components": [*components, external],
        "dependencies": [{"ref": package, "dependsOn": [c["bom-ref"] for c in [*components, external]]}],
    }
    sbom = wheel.with_suffix(".cdx.json")
    sbom.write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")
    wheel.with_suffix(".sha256").write_text(
        "".join(f"{digest(path)}  {path.name}\n" for path in (wheel, sbom)), encoding="utf-8"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "dist")
    parser.add_argument(
        "--no-isolation",
        action="store_true",
        help="Build the wheel in the active Python environment without creating an isolated build venv.",
    )
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    dotnet = shutil.which("dotnet") or str(ROOT / ".tools" / "dotnet" / ("dotnet.exe" if os.name == "nt" else "dotnet"))
    system = {"Darwin": "osx", "Windows": "win", "Linux": "linux"}[platform.system()]
    arch = {"amd64": "x64", "x86_64": "x64", "aarch64": "arm64", "arm64": "arm64"}[platform.machine().lower()]
    tag = sysconfig.get_platform().replace("-", "_").replace(".", "_")
    if system == "osx":
        # Use a single-architecture host binary, including with a universal2 Python.
        tag = f"macosx_{platform.mac_ver()[0].split('.')[0]}_0_{platform.machine()}"
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        shutil.copytree(
            ROOT / "python",
            stage / "python",
            ignore=shutil.ignore_patterns("__pycache__", "build", "*.egg-info", "_bin"),
        )
        shutil.copy2(ROOT / "LICENSE", stage / "python" / "LICENSE")
        shutil.copytree(ROOT / "src", stage / "src", ignore=shutil.ignore_patterns("bin", "obj"))
        for name in ("Directory.Build.props", "global.json"):
            shutil.copy2(ROOT / name, stage / name)
        publish = stage / "python" / "repark_dotnet" / "_bin"
        rid = f"{system}-{arch}"
        subprocess.run(
            [
                dotnet,
                "publish",
                "src/RePark.Cli",
                "-c",
                "Release",
                "-r",
                rid,
                "--self-contained",
                "true",
                "-p:PublishSingleFile=true",
                "-p:PublishReadyToRun=true",
                "-p:DebugType=None",
                "-p:ContinuousIntegrationBuild=true",
                f"-p:PathMap={stage}=/_/repark-dotnet",
                "-p:IncludeNativeLibrariesForSelfExtract=true",
                "-o",
                str(publish),
            ],
            cwd=stage,
            check=True,
        )
        components = bundled_packages(stage / "src/RePark.Cli", publish, rid)
        (stage / "python" / "setup.py").write_text(SETUP.replace("PLATFORM_TAG", repr(tag)), encoding="utf-8")
        built = stage / "dist"
        env = os.environ.copy()
        env.setdefault("SOURCE_DATE_EPOCH", "315532800")
        build_cmd = [sys.executable, "-m", "build", "--wheel", "--outdir", str(built)]
        if args.no_isolation:
            build_cmd.append("--no-isolation")
        build_cmd.append(str(stage / "python"))
        subprocess.run(
            build_cmd,
            check=True,
            env=env,
        )
        (wheel,) = built.glob("*.whl")
        with ZipFile(wheel) as archive:
            (license_file,) = (n for n in archive.namelist() if n.endswith(".dist-info/licenses/LICENSE"))
            if archive.read(license_file) != (ROOT / "LICENSE").read_bytes():
                raise ValueError("Wheel license does not match the repository")
            (metadata,) = (n for n in archive.namelist() if n.endswith(".dist-info/METADATA"))
            requirements = BytesParser().parsebytes(archive.read(metadata)).get_all("Requires-Dist")
            (requirement,) = [item for item in (requirements or []) if ";" not in item]
        write_inventory(wheel, components, rid, requirement)
        for file in built.iterdir():
            shutil.copy2(file, out / file.name)


if __name__ == "__main__":
    main()
