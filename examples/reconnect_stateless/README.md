# Reconnect stateless

Edit `job.sh` for your cluster before running the example. The script must load
the required cluster modules and use `source` to activate your own remote
Python environment. That environment must contain `aiohttp` and all packages
used by the remote application. Your local Python environment is not reused on
the compute node.

Run the example from this directory:

```bash
cd examples/reconnect_stateless
python main.py username@login.cluster.example projects/reconnect-stateless
```

The example uploads `remote/`, submits one Slurm job, and creates an anonymous
Counter. It then disconnects locally, calls `reconnect(job_id)` in the same
Python process, and creates a new anonymous Counter without another `sbatch`.
The empty `remote/__init__.py` is required only to mark `remote/` as a Python
package; it does not need to contain imports or initialization code.

Reconnect restores communication with the existing server, but this example
does not preserve object state. Objects created without a persistent ID are
discarded when reconnecting, so the reconnect step creates a new Counter.
See `examples/reconnect_stateful` for object-state preservation.
