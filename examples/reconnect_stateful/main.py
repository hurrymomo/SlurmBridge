from __future__ import annotations

import argparse
import asyncio
import time

from remote.counter import Counter
from slurmbridge import SlurmNode


async def connect(target: str) -> None:
    await SlurmNode.connect(target=target, codebase="./remote")
    elapsed = 0
    value = None
    try:
        started_at = time.perf_counter()
        node = await SlurmNode.sbatch("./job.sh")
        elapsed = time.perf_counter() - started_at
        counter = await Counter(0).to(node, "counter")
        print(f"Counter value: {await counter.value()}")
        await counter.increment()
        value = await counter.value()
        print(f"Counter value after increment: {value}")
        print("Simulating a manual crash.")
        try:
            1 / 0
        except ZeroDivisionError as error:
            print("Crash summary:")
            print(f"  Local application error: {error}")
            print(f"  Job ID: {node.job_id}")
            print(f"  Resource acquisition time: {elapsed:.3f}s")
            print(f"  Counter Value: {value}")
            print(
                f"  Reconnect with: python main.py reconnect "
                f"{target} {node.job_id}"
            )
    finally:
        await SlurmNode.disconnect()


async def reconnect(target: str, job_id: str) -> None:
    started_at = time.perf_counter()
    reconnect_elapsed = 0.0
    value = None
    try:
        node = await SlurmNode.reconnect(target, job_id)
        reconnect_elapsed = time.perf_counter() - started_at
        counter = await Counter(0).to(node, "counter")
        value = await counter.value()
    finally:
        print("Summary:")
        print(f"  Reconnect session time: {reconnect_elapsed:.3f}s")
        print(f"  Counter value: {value}")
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
