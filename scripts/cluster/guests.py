"""Provision or stop two disposable Ubuntu KVM guests for the shuffle recovery drill."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal, overload


def command(*args: str | Path | int, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(list(map(str, args)), check=True, **kwargs)


def ssh_args(root: Path, guest: dict[str, Any]) -> list[str]:
    return [
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "ConnectTimeout=3",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={root / 'known_hosts'}",
        "-i",
        str(root / "login"),
        "-p",
        str(guest["ssh"]),
    ]


@overload
def ssh(
    root: Path, guest: dict[str, Any], script: str, *, text: Literal[True], **kwargs: Any
) -> subprocess.CompletedProcess[str]: ...


@overload
def ssh(
    root: Path, guest: dict[str, Any], script: str, *, text: Literal[False] = False, **kwargs: Any
) -> subprocess.CompletedProcess[bytes]: ...


def ssh(root: Path, guest: dict[str, Any], script: str, **kwargs: Any) -> subprocess.CompletedProcess[Any]:
    target = f"{guest.get('sshUser', 'ubuntu')}@{guest.get('host', '127.0.0.1')}"
    return command("ssh", *ssh_args(root, guest), target, script, **kwargs)


def upload(root: Path, guest: dict[str, Any], *files: Path) -> None:
    args = ssh_args(root, guest)
    args[-2] = "-P"
    command("scp", "-q", *args, *files, "ubuntu@127.0.0.1:stage/")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def generate_pki(root: Path, names: list[str]) -> None:
    command(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-sha256",
        "-days",
        "3",
        "-subj",
        "/CN=repark-drill-ca",
        "-keyout",
        root / "ca.key",
        "-out",
        root / "ca.pem",
        stderr=subprocess.DEVNULL,
    )
    for name in ["coordinator", *names]:
        csr = root / f"{name}.csr"
        client = name == "coordinator"
        ext = root / f"{name}.ext"
        ext.write_text(
            "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
            + (
                "extendedKeyUsage=clientAuth\n"
                if client
                else f"extendedKeyUsage=serverAuth\nsubjectAltName=DNS:{name}.test\n"
            )
        )
        command(
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            f"/CN={name}",
            "-keyout",
            root / f"{name}.key",
            "-out",
            csr,
            stderr=subprocess.DEVNULL,
        )
        command(
            "openssl",
            "x509",
            "-req",
            "-in",
            csr,
            "-CA",
            root / "ca.pem",
            "-CAkey",
            root / "ca.key",
            "-CAcreateserial",
            "-days",
            "3",
            "-sha256",
            "-extfile",
            ext,
            "-out",
            root / f"{name}.pem",
            stderr=subprocess.DEVNULL,
        )


def boot(root: Path, image: Path, guest: dict[str, Any]) -> None:
    name = guest["name"]
    d = root / name
    d.mkdir()
    key = d / "host_key"
    command("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key)
    pub = key.with_suffix(".pub").read_text().strip()
    with (root / "known_hosts").open("a") as f:
        f.write(f"[127.0.0.1]:{guest['ssh']} {pub}\n")
    user = {
        "ssh_pwauth": False,
        "disable_root": True,
        "ssh_authorized_keys": [(root / "login.pub").read_text().strip()],
        "ssh_keys": {"ed25519_private": key.read_text(), "ed25519_public": pub},
    }
    (d / "user-data").write_text("#cloud-config\n" + json.dumps(user))
    (d / "meta-data").write_text(f"instance-id: {name}-{guest['ssh']}\nlocal-hostname: {name}\n")
    command(
        "genisoimage",
        "-quiet",
        "-output",
        d / "seed.iso",
        "-volid",
        "cidata",
        "-joliet",
        "-rock",
        "user-data",
        "meta-data",
        cwd=d,
    )
    command(
        "qemu-img",
        "create",
        "-q",
        "-f",
        "qcow2",
        "-F",
        "qcow2",
        "-b",
        image,
        d / "disk.qcow2",
        "6G",
    )
    shutil.copyfile("/usr/share/OVMF/OVMF_VARS_4M.fd", d / "vars.fd")
    command(
        "qemu-system-x86_64",
        "-name",
        name,
        "-enable-kvm",
        "-cpu",
        "host",
        "-smp",
        2,
        "-m",
        "1536",
        "-display",
        "none",
        "-daemonize",
        "-serial",
        f"file:{d}/boot.log",
        "-monitor",
        f"unix:{d}/monitor,server,nowait",
        "-drive",
        "if=pflash,format=raw,readonly=on,file=/usr/share/OVMF/OVMF_CODE_4M.fd",
        "-drive",
        f"if=pflash,format=raw,file={d}/vars.fd",
        "-drive",
        f"if=virtio,file={d}/disk.qcow2,format=qcow2",
        "-drive",
        f"if=virtio,file={d}/seed.iso,readonly=on,format=raw",
        "-nic",
        f"user,model=virtio-net-pci,restrict=on,hostfwd=tcp:127.0.0.1:{guest['ssh']}-:22,hostfwd=tcp:127.0.0.1:{guest['port']}-:7443",
    )
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            ssh(
                root,
                guest,
                "mkdir -p stage && hostname && cat /proc/sys/kernel/random/boot_id",
                stderr=subprocess.DEVNULL,
            )
            return
        except subprocess.CalledProcessError:
            time.sleep(1)
    raise TimeoutError(f"{name} did not become ready; inspect {d}/boot.log")


def down(root: Path, guests: list[dict[str, Any]]) -> None:
    for g in guests:
        path = root / g["name"] / "monitor"
        if path.exists():
            with socket.socket(socket.AF_UNIX) as s:
                try:
                    s.settimeout(10)
                    s.connect(str(path))
                    s.sendall(b"quit\n")
                    while s.recv(4096):
                        pass
                except (
                    FileNotFoundError,
                    ConnectionRefusedError,
                    ConnectionResetError,
                ):
                    pass


def deploy(root: Path, guest: dict[str, Any], wheel: Path, arrow: Path, icu: Path | None) -> None:
    name = guest["name"]
    if icu is not None:
        upload(root, guest, icu)
        ssh(root, guest, "sudo dpkg -i stage/libicu74_*_amd64.deb")
    uv = shutil.which("uv")
    if uv is None:
        raise FileNotFoundError("Deploying a guest requires uv")
    upload(
        root,
        guest,
        Path(uv),
        wheel,
        arrow,
        root / "ca.pem",
        root / f"{name}.pem",
        root / f"{name}.key",
    )
    ssh(
        root,
        guest,
        f"cd stage && chmod 700 uv && ./uv venv --allow-existing --no-python-downloads --python /usr/bin/python3 env && ./uv pip install --reinstall --no-index --python env/bin/python ./{wheel.name} ./{arrow.name} && mkdir -p scratch",
    )
    pin = hashlib.sha256(
        command(
            "openssl",
            "x509",
            "-in",
            root / "coordinator.pem",
            "-outform",
            "DER",
            capture_output=True,
        ).stdout
    ).hexdigest()
    engine = (
        f"/home/ubuntu/stage/env/bin/python -m repark_dotnet.remote --listen 0.0.0.0 --port 7443 --ca /home/ubuntu/stage/ca.pem "
        f"--cert /home/ubuntu/stage/{name}.pem --key /home/ubuntu/stage/{name}.key --coordinator-sha256 {pin} --scratch /home/ubuntu/stage/scratch"
    )
    service = f"sudo systemd-run --collect --unit=repark-reducer --uid=ubuntu --setenv=HOME=/home/ubuntu {engine}"
    (root / name / "service-command").write_text(service)
    ssh(root, guest, "sudo systemctl stop repark-reducer.service 2>/dev/null || true")
    ssh(root, guest, service)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up", "deploy", "down"])
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--image", type=Path)
    parser.add_argument("--wheel", type=Path)
    parser.add_argument("--arrow", type=Path)
    parser.add_argument("--icu-deb", type=Path, help="Ubuntu 24.04 libicu74 package for a minimal guest")
    args = parser.parse_args()
    root = args.state.resolve()
    if args.action == "up":
        if not args.image or not args.image.is_file():
            parser.error("up needs an Ubuntu minimal 24.04 amd64 cloud image")
        root.mkdir(mode=0o700, parents=True, exist_ok=False)
        os.umask(0o077)
        ports: set[int] = set()
        while len(ports) < 4:
            ports.add(free_port())
        guests: list[dict[str, Any]] = [
            {"name": f"reducer{i}", "ssh": ports.pop(), "port": ports.pop()} for i in range(2)
        ]
        (root / "guests.json").write_text(json.dumps(guests))
        command("ssh-keygen", "-q", "-t", "ed25519", "-f", root / "login", "-N", "")
        generate_pki(root, [g["name"] for g in guests])
        try:
            with ThreadPoolExecutor(2) as pool:
                list(pool.map(lambda g: boot(root, args.image.resolve(), g), guests))
        except BaseException:
            down(root, guests)
            raise
    else:
        guests = json.loads((root / "guests.json").read_text())
        if args.action == "down":
            down(root, guests)
        else:
            if not args.wheel or not args.arrow:
                parser.error("deploy needs --wheel and --arrow")
            with ThreadPoolExecutor(2) as pool:
                list(
                    pool.map(
                        lambda g: deploy(
                            root,
                            g,
                            args.wheel.resolve(),
                            args.arrow.resolve(),
                            args.icu_deb,
                        ),
                        guests,
                    )
                )


if __name__ == "__main__":
    main()
