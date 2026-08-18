#!/bin/bash
#SBATCH --job-name=slurmbridge-counter-runtime
#SBATCH --time=00:10:00
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=1G

set -euo pipefail

# Adapt these lines to the modules and environment available on your cluster.
module --force purge
module load StdEnv/2023
module load python/3.13

source ~/vllm_env/bin/activate
