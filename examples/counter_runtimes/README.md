# Two persistent Runtimes

This example submits two Slurm jobs concurrently, creates one persistent
Counter in each Runtime, and increments their initial values from 1 and 2 to 2
and 3. It then simulates a local crash and disconnects without stopping either
job.

Edit `job.sh` for the modules and Python environment available on your cluster,
then set the login target:

```bash
cd examples/counter_runtimes
export SLURM_TARGET=username@login.cluster.example
python main.py
```

The program prints both Job IDs and an attach command. Run that command to
connect a new backend to both existing Runtimes:

```bash
python main.py attach 123456 123457
```

The recovered persistent Counters print values 2 and 3. The attach process then
closes both Runtimes and lets their Slurm jobs finish normally.
