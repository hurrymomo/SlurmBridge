from __future__ import annotations

import argparse
import asyncio

from remote.counter import Counter
from slurmbridge import SlurmNode


async def main(target: str, remote_dir: str) -> None:
    await SlurmNode.connect(
        target=target, codebase="./remote", remote_dir=remote_dir
    )
    try:
        node = await SlurmNode.sbatch("./job.sh")
        counter = await Counter(0).to(node, "counter")
        await counter.increment(5)
        print(f"Persistent Counter value before disconnect: {await counter.value()}")
    finally:
        await SlurmNode.disconnect()

    node = await SlurmNode.reconnect(node.job_id)
    try:
        counter = await Counter(0).to(node, "counter")
        print(f"Recovered Counter value: {await counter.value()}")
    finally:
        await SlurmNode.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", help="Slurm login target, such as user@cluster")
    parser.add_argument("remote_dir")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.target, arguments.remote_dir))
