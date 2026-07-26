from __future__ import annotations

import asyncio
import importlib
import json
import os
import pkgutil
import re
import secrets
import socket
from pathlib import Path

from aiohttp import web

from .service import ComputeService


def discover_remote_objects() -> None:
    import remote

    prefix = f"{remote.__name__}."
    for module in pkgutil.walk_packages(remote.__path__, prefix):
        importlib.import_module(module.name)


async def run() -> None:
    discover_remote_objects()
    shutdown_event = asyncio.Event()
    rpc_token = secrets.token_urlsafe(32)
    service = ComputeService(shutdown_event, rpc_token=rpc_token)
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
    run_id = os.environ.get("SLURMBRIDGE_RUN_ID")
    if not run_id or not re.fullmatch(r"[a-f0-9]{32}", run_id):
        raise RuntimeError("SLURMBRIDGE_RUN_ID is missing or invalid")
    info = {
        "hostname": socket.gethostname(),
        "port": port,
        "job_id": job_id,
        "run_id": run_id,
        "rpc_token": rpc_token,
    }
    temporary = Path("server_info.tmp")
    destination = Path("server_info.json")
    temporary.write_text(json.dumps(info), encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(destination)
    destination.chmod(0o600)
    await shutdown_event.wait()
    await runner.cleanup()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
