from __future__ import annotations

import argparse
import asyncio
import os

from remote.counter import Counter
from slurmbridge import SlurmBackend


TARGET = os.environ.get("SLURM_TARGET", "username@login.cluster.example")


async def create_runtimes() -> None:
    backend = await SlurmBackend.connect(TARGET)
    await backend.sync("./remote")
    runtimes = []
    try:
        runtime1, runtime2 = await asyncio.gather(
            backend.acquire_runtime("./job.sh"),
            backend.acquire_runtime("./job.sh"),
        )
        runtimes.extend((runtime1, runtime2))

        counter1 = await Counter(1).to(runtime1, "counter")
        counter2 = await Counter(2).to(runtime2, "counter")
        await counter1.increment()
        await counter2.increment()

        print(f"Runtime 1: job_id={runtime1.runtime_id}, value={await counter1.value()}")
        print(f"Runtime 2: job_id={runtime2.runtime_id}, value={await counter2.value()}")
        print("Simulating a local crash with 1 / 0.")
        1 / 0
    except ZeroDivisionError as error:
        print(f"Local application error: {error}")
        if len(runtimes) == 2:
            print(
                "Attach again with: python main.py attach "
                f"{runtimes[0].runtime_id} {runtimes[1].runtime_id}"
            )
    finally:
        await backend.disconnect()


async def attach_runtimes(job_id1: str, job_id2: str) -> None:
    backend = await SlurmBackend.connect(TARGET)
    try:
        runtime1, runtime2 = await asyncio.gather(
            backend.attach_runtime(job_id1),
            backend.attach_runtime(job_id2),
        )
        counter1 = await Counter(1).to(runtime1, "counter")
        counter2 = await Counter(2).to(runtime2, "counter")
        print(f"Runtime 1: job_id={job_id1}, value={await counter1.value()}")
        print(f"Runtime 2: job_id={job_id2}, value={await counter2.value()}")
    finally:
        await backend.close()


async def main(mode: str, job_ids: list[str]) -> None:
    if mode == "create":
        await create_runtimes()
        return
    if len(job_ids) != 2:
        raise SystemExit("attach requires exactly two job IDs")
    await attach_runtimes(job_ids[0], job_ids[1])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "mode", nargs="?", default="create", choices=("create", "attach")
    )
    parser.add_argument("job_ids", nargs="*")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.mode, arguments.job_ids))
