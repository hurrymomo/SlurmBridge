from __future__ import annotations

import argparse
import asyncio

from remote.counter import Counter
from slurmbridge import SlurmNode


async def start(target: str, remote_dir: str) -> None:
    await SlurmNode.connect(
        target=target, codebase="./remote", remote_dir=remote_dir
    )
    try:
        node = await SlurmNode.sbatch("./job.sh")
        counter = await Counter(0).to(node, persistent_id="counter")
        await counter.increment(5)
        print(f"Persistent Counter value before disconnect: {await counter.value()}")
        print(f"Reconnect with Slurm job_id={node.job_id}", flush=True)
    finally:
        await SlurmNode.disconnect()


async def reconnect(target: str, remote_dir: str, job_id: str) -> None:
    await SlurmNode.connect(
        target=target, remote_dir=remote_dir, job_id=job_id
    )
    try:
        node = await SlurmNode.sbatch("./job.sh")
        counter = await Counter(0).to(node, persistent_id="counter")
        print(f"Recovered Counter value: {await counter.value()}")
    finally:
        await SlurmNode.disconnect()


async def stop(target: str, remote_dir: str, job_id: str) -> None:
    await SlurmNode.connect(
        target=target, remote_dir=remote_dir, job_id=job_id
    )
    try:
        await SlurmNode.sbatch("./job.sh")
        await SlurmNode.close()
    finally:
        await SlurmNode.disconnect()


async def main(
    command: str, target: str, remote_dir: str, job_id: str | None
) -> None:
    if command == "start":
        await start(target, remote_dir)
        return
    if job_id is None:
        raise SystemExit(f"{command} requires a Slurm Job ID")
    if command == "reconnect":
        await reconnect(target, remote_dir, job_id)
    else:
        await stop(target, remote_dir, job_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("start", "reconnect", "stop"))
    parser.add_argument("target", help="Slurm login target, such as user@cluster")
    parser.add_argument("remote_dir")
    parser.add_argument("job_id", nargs="?")
    arguments = parser.parse_args()
    asyncio.run(
        main(
            arguments.command,
            arguments.target,
            arguments.remote_dir,
            arguments.job_id,
        )
    )
