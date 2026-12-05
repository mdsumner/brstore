#!/bin/bash
# Route (b) of the copy comparison, as a Slurm job on Setonix's copy
# partition (the same command also runs on a login node). Sources are read
# from NCI's THREDDS (--target public), the store is written to Acacia.
# After "bash pawsey/run.sh real <flat url>" has made the replay:
#
#   sbatch --export=ALL,BULK_ARGS="--route setonix-copy-j8 --jobs 8 --last 8" pawsey/copy.sbatch
#
# --jobs is capped at 10 (THREDDS is thought to take between 10 and 20).
#SBATCH --account=pawsey1362
#SBATCH --partition=copy
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=16G
#SBATCH --time=04:00:00
#SBATCH --job-name=brstore-copy
set -eo pipefail
cd "${SLURM_SUBMIT_DIR:-.}"
echo "slurm job ${SLURM_JOB_ID:-none} on $(hostname), $(nproc) cpu(s) usable"
# shellcheck disable=SC2086
bash pawsey/run.sh copy --target public ${BULK_ARGS:---route setonix-copy-j8 --jobs 8}
