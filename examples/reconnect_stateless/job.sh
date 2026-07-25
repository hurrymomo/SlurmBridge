#!/bin/bash
#SBATCH --job-name=slurmbridge-reconnect-stateless
#SBATCH --time=01:00:00
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=4G

set -euo pipefail

# Adapt these lines to the modules and environment on your cluster.
module --force purge
module load StdEnv/2023
module load python/3.13

source ~/vllm_env/bin/activate
