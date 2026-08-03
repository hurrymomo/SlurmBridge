from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import keyword
import os
import pkgutil
import secrets
import socket
from pathlib import Path

from aiohttp import web

from .service import ComputeService


def discover_remote_objects(package_name: str) -> None:
    if (
        not package_name
        or not package_name.isidentifier()
        or keyword.iskeyword(package_name)
    ):
        raise RuntimeError("package name is invalid")
    package = importlib.import_module(package_name)
    prefix = f"{package.__name__}."
    for module in pkgutil.walk_packages(package.__path__, prefix):
        importlib.import_module(module.name)


async def run(package_name: str, remote_dir: str) -> None:
    discover_remote_objects(package_name)
    close_event = asyncio.Event()
    rpc_token = secrets.token_urlsafe(32)
    service = ComputeService(close_event, rpc_token=rpc_token)
    runner = web.AppRunner(service.application())
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=0)
    await site.start()
    sockets = getattr(site._server, "sockets", None)
    if not sockets:
        raise RuntimeError("HTTP worker did not open a listening socket")
    port = int(sockets[0].getsockname()[1])

    job_id = os.environ.get("SLURM_JOB_ID")
    if not job_id or not job_id.isdigit():
        raise RuntimeError("SLURM_JOB_ID is missing or invalid")
    if not remote_dir or not remote_dir.startswith("/"):
        raise RuntimeError("remote directory must be an absolute path")
    index_dir = Path.home() / ".slurmBridge" / "jobs"
    index_dir.mkdir(parents=True, exist_ok=True)
    info = {
        "hostname": socket.gethostname(),
        "port": port,
        "job_id": job_id,
        "remote_dir": remote_dir,
        "package_name": package_name,
        "rpc_token": rpc_token,
    }
    destination = index_dir / f"{job_id}.json"
    temporary = index_dir / f".{job_id}.{secrets.token_hex(8)}.tmp"
    temporary.write_text(json.dumps(info), encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(destination)
    destination.chmod(0o600)
    await close_event.wait()
    await runner.cleanup()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--package", required=True)
    parser.add_argument("--remote-dir", required=True)
    arguments = parser.parse_args()
    os.environ["SLURMBRIDGE_REMOTE"] = "1"
    asyncio.run(run(arguments.package, arguments.remote_dir))


if __name__ == "__main__":
    main()
