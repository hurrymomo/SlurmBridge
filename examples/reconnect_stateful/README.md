# Reconnect stateful

This example preserves a remote Counter across a local disconnect by giving it a
persistent ID. First, edit `job.sh` for your cluster and activate a remote
Python environment containing `aiohttp`.

Run it from this directory:

```bash
cd examples/reconnect_stateful
python main.py connect username@login.cluster.example
```

Connect mode prints the connection and resource-acquisition time, creates the
Counter with persistent ID `counter`, prints its value, increments it, and
prints the new value. It then catches a simulated `ZeroDivisionError`, prints
a summary containing the Job ID, resource-acquisition time, and reconnect
command, and disconnects locally without stopping the Slurm job.

Pass the printed Job ID to reconnect mode:

```bash
python main.py reconnect username@login.cluster.example 123456
```

Reconnect mode prints the reconnection time and creates a proxy with the same
persistent ID. `.to(runtime, "counter")` therefore recovers the existing
Counter and prints the incremented value without submitting another job.

The Slurm Job ID identifies the worker. The persistent ID (`counter`)
identifies the stateful object inside that worker.
