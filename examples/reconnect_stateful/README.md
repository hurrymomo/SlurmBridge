# Reconnect stateful

This example preserves a remote Counter across a local disconnect by giving it a
persistent ID. First, edit `job.sh` for your cluster and activate a remote
Python environment containing `aiohttp`.

Run it from this directory:

```bash
cd examples/reconnect_stateful
python main.py username@login.cluster.example projects/reconnect-stateful
```

The program uploads `remote/`, submits one Slurm job, creates the Counter with
persistent ID `counter`, increments it to `5`, and disconnects locally. It then
calls `reconnect(job_id)` in the same Python process. The new proxy uses the
same ID, so `.to(node, "counter")` recovers the existing object and prints `5`.
The program closes the remote worker when finished.

The Slurm Job ID identifies the worker. The persistent ID (`counter`)
identifies the stateful object inside that worker.
