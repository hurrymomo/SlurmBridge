from __future__ import annotations

import asyncio
import importlib
import json
import os
import pkgutil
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
    runner = web.AppRunner(ComputeService(shutdown_event).application())
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=0)
    await site.start()
    sockets = getattr(site._server, "sockets", None)
    if not sockets:
        raise RuntimeError("HTTP worker did not open a listening socket")
    port = int(sockets[0].getsockname()[1])

    info = {
        "hostname": socket.gethostname(),
        "port": port,
        "job_id": os.environ.get("SLURM_JOB_ID"),
    }
    temporary = Path("server_info.tmp")
    destination = Path("server_info.json")
    temporary.write_text(json.dumps(info), encoding="utf-8")
    temporary.replace(destination)
    await shutdown_event.wait()
    await runner.cleanup()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
