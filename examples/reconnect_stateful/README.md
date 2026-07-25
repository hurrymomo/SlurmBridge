# Reconnect stateful

This example preserves a remote Counter across local processes by giving it a
persistent ID. First, edit `job.sh` for your cluster and activate a remote
Python environment containing `aiohttp`.

Run the initial connection from this directory:

```bash
cd examples/reconnect_stateful
python main.py start username@login.cluster.example projects/reconnect-stateful
```

`start` uploads `remote/`, submits a Slurm job, creates the Counter with
persistent ID `counter`, increments it to `5`, prints the value, and disconnects locally.
Save the Slurm Job ID printed by SlurmBridge.

Reconnect from a new local process:

```bash
python main.py reconnect username@login.cluster.example projects/reconnect-stateful 123456
```

The new local proxy uses the same persistent ID `counter`, so `.to()` finds the
existing remote Counter instead of running its constructor again. The printed
value remains `5`.

Stop the remote worker when finished:

```bash
python main.py stop username@login.cluster.example projects/reconnect-stateful 123456
```

The Slurm Job ID identifies the worker. The persistent ID (`counter`)
identifies the stateful object inside that worker.
