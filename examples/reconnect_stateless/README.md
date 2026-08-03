# Reconnect stateless

Edit `job.sh` for your cluster before running the example. The script must load
the required cluster modules and use `source` to activate your own remote
Python environment. That environment must contain `aiohttp` and all packages
used by the remote application. Your local Python environment is not reused on
the compute node.

Run the example from this directory:

```bash
cd examples/reconnect_stateless
python main.py connect username@login.cluster.example
```

Connect mode prints the connection and resource-acquisition time, creates an
anonymous Counter, prints its value, increments it, and prints the new value.
It then catches a simulated `ZeroDivisionError`, prints a summary containing
the Job ID, resource-acquisition time, and reconnect command, and disconnects
locally without stopping the Slurm job.
The empty `remote/__init__.py` is required only to mark `remote/` as a Python
package; it does not need to contain imports or initialization code.

Pass the printed Job ID to reconnect mode:

```bash
python main.py reconnect username@login.cluster.example 123456
```

Reconnect mode prints the reconnection time and creates a new anonymous
Counter without submitting another Slurm job.

Reconnect restores communication with the existing server, but this example
does not preserve object state. Objects created without a persistent ID are
discarded when reconnecting, so reconnect mode creates a new Counter.
See `examples/reconnect_stateful` for object-state preservation.
