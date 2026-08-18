from __future__ import annotations

import argparse
import asyncio
import time

from remote.counter import Counter
from slurmbridge import SlurmBackend


async def connect(target: str) -> None:
    remote = await SlurmBackend.connect(target=target)
    await remote.sync("./remote")
    elapsed = 0
    value = None
    try:
        started_at = time.perf_counter()
        runtime = await remote.acquire_runtime("./job.sh")
        elapsed = time.perf_counter() - started_at
        counter = await Counter(0).to(runtime, "counter")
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
            print(f"  Job ID: {runtime.runtime_id}")
            print(f"  Resource acquisition time: {elapsed:.3f}s")
            print(f"  Counter Value: {value}")
            print(
                f"  Reconnect with: python main.py reconnect "
                f"{target} {runtime.runtime_id}"
            )
    finally:
        await remote.disconnect()


async def reconnect(target: str, job_id: str) -> None:
    started_at = time.perf_counter()
    reconnect_elapsed = 0.0
    value = None
    remote = None
    try:
        remote = await SlurmBackend.connect(target)
        runtime = await remote.attach_runtime(job_id)
        reconnect_elapsed = time.perf_counter() - started_at
        counter = await Counter(0).to(runtime, "counter")
        value = await counter.value()
    finally:
        print("Summary:")
        print(f"  Reconnect session time: {reconnect_elapsed:.3f}s")
        print(f"  Counter value: {value}")
        if remote is not None:
            await remote.close()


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
