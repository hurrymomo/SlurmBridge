# Reconnect stateless

Edit `job.sh` for your cluster before running the example. The script must load
the required cluster modules and use `source` to activate your own remote
Python environment. That environment must contain `aiohttp` and all packages
used by the remote application. Your local Python environment is not reused on
the compute node.

Then run every command from this directory.
Pass the Slurm login target directly to each command; no environment variable
is required.

```bash
cd examples/reconnect_stateless
```

Submit a new job and disconnect locally without stopping its worker:

```bash
python main.py start username@login.cluster.example projects/reconnect-stateless
```

`start` is the initial connection: it uploads this example's `remote/` package,
submits the Slurm job, starts the worker, and creates an anonymous Counter.
The empty `remote/__init__.py` is required only to mark `remote/` as a Python
package; it does not need to contain imports or initialization code.

The command prints the Slurm Job ID, then intentionally raises
`ZeroDivisionError` with `1 / 0` to simulate a local application crash. The
remote worker and its Slurm allocation remain running. Pass the printed Job ID to
a new local Python process:

```bash
python main.py reconnect username@login.cluster.example projects/reconnect-stateless 123456
```

The reconnect command does not upload `remote/` or submit another Slurm job.
It connects directly to the existing worker and creates a new anonymous
Counter. Finally, pass the same Job ID to stop the remote worker:

```bash
python main.py stop username@login.cluster.example projects/reconnect-stateless 123456
```

Reconnect restores communication with the existing server, but this example
does not preserve object state. Objects created without a persistent ID are
discarded when reconnecting, so the reconnect command creates a new Counter.
See `examples/reconnect_stateful` for object-state preservation.
