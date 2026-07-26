from __future__ import annotations

import argparse
import asyncio
import time

from remote.counter import Counter
from slurmbridge import SlurmNode


async def connect(target: str) -> None:
    await SlurmNode.connect(target=target, codebase="./remote")
    elapsed = 0
    try:
        started_at = time.perf_counter()
        node = await SlurmNode.sbatch("./job.sh")
        elapsed = time.perf_counter() - started_at
        counter = await Counter(0).to(node)
        print(f"Counter value: {await counter.value()}")
        await counter.increment()
        print(f"Counter value after increment: {await counter.value()}")
        print("Simulating a manual crash.")
        try:
            1 / 0
        except ZeroDivisionError as error:
            print("Crash summary:")
            print(f"  Local application error: {error}")
            print(f"  Job ID: {node.job_id}")
            print(f"  Resource acquisition time: {elapsed:.3f}s")
            print(
                f"  Reconnect with: python main.py reconnect "
                f"{target} {node.job_id}"
            )
    finally:
        await SlurmNode.disconnect()


async def reconnect(target: str, job_id: str) -> None:
    started_at = time.perf_counter()
    elapsed = 0
    try:
        node = await SlurmNode.reconnect(target, job_id)
        elapsed = time.perf_counter() - started_at
        print(f"Reconnected in {elapsed:.3f}s")
        counter = await Counter(100).to(node)
        print(f"Counter value: {await counter.value()}")
    finally:
        print("Summary:")
        print(f"  Reconnect session time: {elapsed:.3f}s")
        await SlurmNode.close()


async def main(mode: str, target: str, job_id: str | None) -> None:
    if mode == "connect":
        await connect(target)
        return
    if job_id is None:
        raise SystemExit("reconnect mode requires job_id")
    await reconnect(target, job_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("connect", "reconnect"))
    parser.add_argument("target", help="Slurm login target, such as user@cluster")
    parser.add_argument("job_id", nargs="?")
    arguments = parser.parse_args()
    asyncio.run(
        main(
            arguments.mode,
            arguments.target,
            arguments.job_id,
        )
    )
