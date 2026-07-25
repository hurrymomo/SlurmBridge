import argparse
import asyncio

from remote.counter import Counter
from slurmbridge import SlurmNode


async def main(target: str, remote_dir: str) -> None:
    await SlurmNode.connect(
        target=target, codebase="./remote", remote_dir=remote_dir
    )

    try:
        # The script contains only Slurm and environment configuration.
        # SlurmBridge appends the HTTP worker command to its remote copy.
        node = await SlurmNode.sbatch("./job.sh")

        # Counter(...) records the constructor call locally. Awaiting .to(node)
        # immediately creates the real Counter on the compute node.
        counter = await Counter(10).to(node)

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
        await SlurmNode.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", help="Slurm login target, such as user@cluster")
    parser.add_argument("remote_dir", help="Project directory on the cluster")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.target, arguments.remote_dir))
