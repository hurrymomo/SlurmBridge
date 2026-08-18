import argparse
import asyncio

from remote.counter import Counter
from slurmbridge import SlurmBackend


async def main(target: str) -> None:
    remote = await SlurmBackend.connect(target=target)
    await remote.sync("./remote")

    try:
        # The script contains only Slurm and environment configuration.
        # SlurmBackend appends the Runtime server command to its remote copy.
        runtime = await remote.acquire_runtime("./job.sh")

        # Counter(...) records the constructor call locally. Awaiting
        # .to(runtime) creates the real Counter in the remote Runtime.
        counter = await Counter(10).to(runtime)

        print(f"[_Read Counter_]: Initial value is {await counter.value()}")
        print(
            f"[_Increment Counter_]: "
            f"Value after adding 1 is {await counter.increment()}"
        )
        print(
            f"[_Increment Counter_]: "
            f"Value after adding 5 is {await counter.increment(5)}"
        )
    finally:
        # Gracefully stops every worker and releases every Slurm job.
        await remote.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", help="Slurm login target, such as user@cluster")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.target))
