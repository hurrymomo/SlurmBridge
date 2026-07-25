#!/bin/bash
#SBATCH --job-name=slurmbridge
#SBATCH --time=0:10:00
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=8G

set -euo pipefail

module --force purge
module load StdEnv/2023
module load python/3.13

# Create this environment on the cluster and install the dependencies needed
# by both SlurmBridge and your remote application.
source ~/vllm_env/bin/activate
