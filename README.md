# SlurmBridge

SlurmBridge lets local Python programs create and call persistent Python
objects inside Slurm compute jobs. It handles code synchronization, job
submission, SSH port forwarding, and asynchronous HTTP JSON RPC.

The local application stays small while CPU-, GPU-, and memory-intensive code
runs on the allocated compute node.

## How it works

1. `SlurmNode.connect()` opens a shared SSH master connection.
2. SlurmBridge synchronizes the installed framework and the user's remote
   Python package to `~/.slurmbridge/` on the cluster.
3. `SlurmNode.sbatch()` uploads a user-provided Slurm configuration script.
4. SlurmBridge appends the HTTP worker command to the remote copy of the
   script and submits it with `sbatch`.
5. The worker imports classes marked with `@remote` and publishes its address.
6. SlurmBridge opens an SSH tunnel from the local machine to the compute node.
7. Local proxies send asynchronous HTTP requests to objects stored by the
   worker.

The remote workspace has this layout:

```text
~/.slurmbridge/
├── framework/
│   └── slurmbridge/
├── remote/
└── jobs/
    └── <tag>/
        ├── job.sh
        ├── server_info.json
        └── slurm-<job-id>.out
```

## Requirements

Local requirements:

- Python 3.10 or newer
- OpenSSH
- `rsync`
- access to a Slurm cluster through a login host

The Python environment activated by the Slurm script must contain `aiohttp`.
User code must also install its own remote dependencies, such as PyTorch,
vLLM, or Transformers.

## Installation

For local development:

```bash
git clone https://github.com/<username>/SlurmBridge.git
cd SlurmBridge
python -m pip install -e .
```

An editable installation imports directly from the checked-out source tree, so
source changes become available without reinstalling the package.

To install a fixed local copy:

```bash
python -m pip install .
```

## Included examples

Each directory under `examples/` is a self-contained example. The first
example demonstrates a remote Counter:

```text
examples/
└── counter/
    ├── main.py
    ├── job.sh
    └── remote/
        ├── __init__.py
        └── counter.py
```

Edit `examples/counter/job.sh` for the modules and virtual environment
available on your cluster. Then run the example from its own directory:

```bash
cd examples/counter
export SLURM_TARGET="username@login.cluster.example"
python main.py
```

Running from this directory makes `./remote` and `./job.sh` resolve to the
files belonging to this example.

## User project layout

SlurmBridge is installed as a library. Remote application code belongs to the
user's own project:

```text
my-project/
├── main.py
├── job.sh
└── remote/
    ├── __init__.py
    └── counter.py
```

The `remote/` directory must be a Python package and therefore must contain
`__init__.py`.

## Define a remote class

`remote/counter.py`:

```python
from slurmbridge import remote


@remote
class Counter:
    def __init__(self, initial: int = 0) -> None:
        self._value = initial

    def increment(self, amount: int = 1) -> int:
        self._value += amount
        return self._value

    def value(self) -> int:
        return self._value
```

All public methods are callable through RPC. Methods whose names begin with an
underscore are not exposed.

Only classes created directly from the local application need `@remote`.
Helper classes instantiated exclusively by remote code can remain ordinary
Python classes.

## Configure the Slurm job

`job.sh` contains resource requests and environment setup only:

```bash
#!/bin/bash
#SBATCH --job-name=slurmbridge-example
#SBATCH --time=00:20:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G

set -euo pipefail

module --force purge
module load python/3.11

source ~/slurmbridge-env/bin/activate
```

Do not start the worker in this script. SlurmBridge modifies only the uploaded
copy and appends:

```bash
export PYTHONPATH="${HOME}/.slurmbridge/framework:${HOME}/.slurmbridge:${PYTHONPATH:-}"
export SLURMBRIDGE_REMOTE=1
python -m slurmbridge.runtime.worker
```

The local script is never modified.

## Run the application

`main.py`:

```python
import asyncio

from remote.counter import Counter
from slurmbridge import SlurmNode


async def main() -> None:
    await SlurmNode.connect(
        target="username@login.cluster.example",
        remote_source="./remote",
    )

    try:
        node = await SlurmNode.sbatch("./job.sh")
        counter = await Counter(10).to(node)

        print(f"[_Read Counter_]: {await counter.value()}")
        print(f"[_Increment Counter_]: {await counter.increment(5)}")

        await counter.close()
    finally:
        await SlurmNode.close()


if __name__ == "__main__":
    asyncio.run(main())
```

`Counter(10)` creates a local constructor description. The awaited
`.to(node)` call immediately creates the real `Counter` on the compute node and
returns a local `RemoteObject` proxy.

## Concurrent requests

Local calls are asynchronous. Use `asyncio.gather()` to issue requests
concurrently:

```python
results = await asyncio.gather(
    model.generate("first prompt"),
    model.generate("second prompt"),
    model.generate("third prompt"),
)
```

The aiohttp worker accepts concurrent requests. Async remote methods are
awaited directly, while synchronous methods run through the server's thread
pool so that they do not block the HTTP event loop.

Methods on the same remote object may run concurrently. User-defined mutable
objects must provide their own locking when concurrent mutation is unsafe.

## Serialization

Constructor arguments, method arguments, and return values must be JSON
serializable. Convert unsupported values or save them remotely and return a
path:

```python
def run(self) -> dict[str, str]:
    output_path = self.save_result()
    return {"output_path": str(output_path)}
```

Large tensors, model instances, open files, and arbitrary Python objects cannot
be returned directly.

## Timeouts

Use `_rpc_timeout` for long-running calls:

```python
result = await application.run(
    epochs=10,
    _rpc_timeout=7200,
)
```

An HTTP timeout does not automatically cancel work already running on the
compute node. Long jobs should save checkpoints and results to persistent
cluster storage.

## Cleanup

Destroy one remote object:

```python
await counter.close()
```

Gracefully stop all workers and close the shared SSH connection:

```python
await SlurmNode.close()
```

`SlurmNode.close()` first requests an HTTP shutdown so the worker can release
objects and let the Slurm script finish normally. If graceful shutdown fails,
SlurmBridge falls back to `scancel`.

Force-cancel one job:

```python
await SlurmNode.cancel(node)
```

## Development

Install the package in editable mode and run the test suite:

```bash
python -m pip install -e .
python -m unittest discover -s tests -v
```

## Security notes

- Do not store access tokens, passwords, or SSH private keys in job scripts.
- SlurmBridge binds the worker on the compute node and reaches it through an
  SSH tunnel; it does not expose the local tunnel on a public interface.
- RPC payloads use JSON. Pickle is not used.
- Only public Python method names are exposed by the worker.
