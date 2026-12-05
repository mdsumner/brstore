#!/usr/bin/env bash
# Run the prototype's checks on Pawsey: Acacia for the object-storage
# questions, the gdal-r-python-extras image for a real GDAL read. Follows
# raad.virtualize hpc/pawsey/singularity-run.sh. From a Setonix login node:
#
#   bash pawsey/run.sh                 # probe, demo on Acacia, GDAL read
#   bash pawsey/run.sh zarr            # only: xarray writes through brzarr with
#                                            # the store on Acacia (wants xarray,
#                                            # zarr 3, fsspec and obstore: use
#                                            # BR_NATIVE=1 with a venv that has them)
#   bash pawsey/run.sh pixels [args]   # only: after "real", read chunks through
#                                            # that store and compare with the
#                                            # source files (args go to pixels.py)
#   bash pawsey/run.sh bottom [args]   # only: after "real", derive the bottom
#                                            # of a (time, level, y, x) array
#                                            # and commit it beside the refs
#                                            # (args go to derive_bottom.py)
#   bash pawsey/run.sh levels [args]   # only: after "real", derive the coarser
#                                            # levels the source lacks and commit
#                                            # them (args go to derive_levels.py)
#   bash pawsey/run.sh materialize [args] # only: after "real", fetch the bytes
#                                            # a selection points at, each range
#                                            # once, into the store, and time it
#                                            # (args go to materialize.py)
#   bash pawsey/run.sh copy [args]     # only: after "real", copy that store to
#                                            # Acacia, materialize a selection
#                                            # into it there, check bytes, export
#                                            # flat; timed (args: bulkcopy.py,
#                                            # e.g. --route setonix-j8 --jobs 8)
#   bash pawsey/run.sh real <flat>     # only: replay a real flat refs store
#                                            # as a history, local. <flat> is a
#                                            # directory or https URL holding
#                                            # arrays.json and refs_<array>.parquet,
#                                            # e.g. a published <dataset>/flat
#
#   BR_NATIVE=1    no container: use the Python on PATH (BR_PYTHON, default
#                  python3) with pyarrow, duckdb, numcodecs, numpy and h5py.
#                  Enough for "real" and "pixels" on any machine; the full
#                  run also wants obstore, netCDF4 and GDAL 3.11 or later.
#   BR_S3_ROOT     default s3://aad-derived/raad-scratch/brstore-test
#                  (each run writes under <root>/<run id>/, a few hundred KB)
#   RCLONE_REMOTE  default pawsey1197: keys and endpoint are read from its
#                  rclone config when AWS_ACCESS_KEY_ID is not already set.
#                  They are exported to the container and never printed.
#   SIF            default $MYSOFTWARE/sif_lib/gdal-r-python-extras_latest.sif
#   BR_WORK        default $MYSCRATCH/brstore-work (else ./brstore-work)
#   RV_PYUSER      default $MYSOFTWARE/rv-pyuser (pip --target for what the
#                  image lacks: obstore, duckdb, numcodecs)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE=${RCLONE_REMOTE:-pawsey1197}
if { [ "${1:-all}" = all ] || [ "${1:-}" = zarr ]; } && [ -z "${AWS_ACCESS_KEY_ID:-}" ]; then  # these write to Acacia
  command -v rclone > /dev/null || module load "${RCLONE_MODULE:-rclone/1.68.1}" 2> /dev/null || true
  command -v rclone > /dev/null || { echo "run.sh: rclone not found (module load rclone, or export AWS_* yourself)" >&2; exit 1; }
  cfg=$(rclone config show "$REMOTE")
  get() { printf '%s\n' "$cfg" | awk -F' *= *' -v k="$1" '$1==k{print $2; exit}'; }
  AWS_ACCESS_KEY_ID=$(get access_key_id); AWS_SECRET_ACCESS_KEY=$(get secret_access_key)
  AWS_ENDPOINT_URL=${AWS_ENDPOINT_URL:-$(get endpoint)}
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_ENDPOINT_URL
  [ -n "$AWS_ACCESS_KEY_ID" ] || { echo "run.sh: no access_key_id in rclone remote $REMOTE; export AWS_* yourself" >&2; exit 1; }
fi
export AWS_ENDPOINT_URL=${AWS_ENDPOINT_URL:-https://projects.pawsey.org.au}
case $AWS_ENDPOINT_URL in *://*) ;; *) AWS_ENDPOINT_URL=https://$AWS_ENDPOINT_URL ;; esac
export AWS_REGION=${AWS_REGION:-us-east-1}
RUN=$(date -u +%Y%m%dT%H%M%SZ)
export BR_S3=${BR_S3_ROOT:-s3://aad-derived/raad-scratch/brstore-test}/$RUN
export BR_WORK=${BR_WORK:-${MYSCRATCH:-$PWD}/brstore-work}
export BR_MODE=${1:-all} BR_EXPORT=${2:-} BR_PIXEL_ARGS=
if [ "$BR_MODE" = pixels ] || [ "$BR_MODE" = bottom ] || [ "$BR_MODE" = levels ] || [ "$BR_MODE" = materialize ] || [ "$BR_MODE" = copy ]; then BR_PIXEL_ARGS="${*:2}"; BR_EXPORT=; fi
export BR_PIXEL_ARGS
mkdir -p "$BR_WORK"
[ "$BR_MODE" != all ] || [ -d "$BR_WORK/fixtures" ] || git clone -q --depth 1 https://github.com/wxylib/fixtures "$BR_WORK/fixtures"
export TMPDIR=$BR_WORK/tmp; mkdir -p "$TMPDIR"
case $BR_EXPORT in ""|http://*|https://*) ;; *) BR_EXPORT=$(cd "$BR_EXPORT" && pwd) ;; esac
export BR_NATIVE=${BR_NATIVE:-} BR_PYTHON=${BR_PYTHON:-python3} PYSITE=
if [ -n "$BR_NATIVE" ]; then
  RUNNER=  # no container: the Python on PATH, with whatever modules are loaded
else
  command -v singularity > /dev/null || module load pawseyenv/2025.08 "${SINGULARITY_MODULE:-singularity/4.1.0-slurm}"
  SIF=${SIF:-$MYSOFTWARE/sif_lib/gdal-r-python-extras_latest.sif}
  PYSITE=${RV_PYUSER:-$MYSOFTWARE/rv-pyuser}/site
  export PYTHONPATH=$PYSITE${PYTHONPATH:+:$PYTHONPATH}
  BIND="-B $MYSOFTWARE -B $BR_WORK -B $HERE"
  case $BR_EXPORT in ""|http://*|https://*) ;; *) BIND="$BIND -B $BR_EXPORT" ;; esac
  RUNNER="singularity exec $BIND $SIF"
fi
export PYSITE
# shellcheck disable=SC2086
exec $RUNNER bash -c '
  set -uo pipefail
  if [ -n "$BR_NATIVE" ]; then
    # every step calls "python": make that name mean BR_PYTHON, also for steps started through env
    real=$(command -v "$BR_PYTHON") || { echo "run.sh: no $BR_PYTHON on PATH (set BR_PYTHON)"; exit 1; }
    mkdir -p "$TMPDIR/brbin" && printf "#!/bin/sh\nexec \"%s\" \"\$@\"\n" "$real" > "$TMPDIR/brbin/python"
    chmod +x "$TMPDIR/brbin/python"; export PATH=$TMPDIR/brbin:$PATH; BR_PYTHON=python
    python -c "import sys; sys.exit(sys.version_info < (3, 9))" || {
      echo "run.sh: $BR_PYTHON is $(python --version 2>&1); Python 3.9 or later is needed (set BR_PYTHON)"; exit 1; }
    need="pyarrow duckdb numcodecs numpy h5py"; [ "$BR_MODE" = zarr ] && need="$need xarray zarr fsspec obstore"; [ "$BR_MODE" = copy ] && need="$need obstore"
    miss=; for p in $need; do
      timeout 120 "$BR_PYTHON" -c "import $p" 2>/dev/null || miss="$miss $p"
    done
    [ -z "$miss" ] || { echo "run.sh: this Python lacks, or cannot import within 2 minutes:$miss (pip install them into a venv, then rerun)"; exit 1; }
  else
    for p in obstore duckdb numcodecs; do
      python -c "import $p" 2>/dev/null || python -m pip install -q --target "$PYSITE" --no-deps $p
    done
  fi
  cd "'"$HERE"'"; F=$BR_WORK/fixtures/mdimrefs; fail=0
  step() { echo; echo "######## $1"; shift; "$@" || { echo "######## FAILED: $1 (exit $?)"; fail=1; }; }
  if [ "$BR_MODE" = real ]; then
    step "a real flat refs store replayed as a history" python real_rows.py "$BR_EXPORT" "$BR_WORK/real"
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = zarr ]; then
    step "xarray writes, appends and races through brzarr, store on Acacia ($BR_S3)" env BRSTORE_ROOT="$BR_S3/zarr" python zarr_write_check.py "$BR_WORK/zarr"
    echo; echo "store written to $BR_S3 (remove with: rclone purge '"$REMOTE"':${BR_S3#s3://})"
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = bottom ]; then
    step "the bottom, derived through the replayed store and committed beside its references" python derive_bottom.py "$BR_WORK/real/real-store" $BR_PIXEL_ARGS
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = materialize ]; then
    step "the bytes a selection points at, fetched once each into the replayed store" python materialize.py "$BR_WORK/real/real-store" $BR_PIXEL_ARGS
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = copy ]; then
    # credentials: AWS_* if set, else read from the rclone config by bulkcopy.py (never printed)
    step "a selection copied to Acacia, timed: seed, copy, verify, flat ($BR_S3)" python bulkcopy.py "$BR_WORK/real/real-store" "$BR_S3" --out "$BR_WORK/bulkcopy-$(date -u +%Y%m%dT%H%M%SZ).json" $BR_PIXEL_ARGS
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = levels ]; then
    step "coarser levels, derived through the replayed store and committed beside its references" python derive_levels.py "$BR_WORK/real/real-store" $BR_PIXEL_ARGS
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  if [ "$BR_MODE" = pixels ]; then
    step "chunks read through the replayed store, against the source files" python pawsey/pixels.py "$BR_WORK/real/real-store" $BR_PIXEL_ARGS
    [ $fail = 0 ] && echo "PASSED" || echo "FAILED: send the output back"; exit $fail
  fi
  step "1. object storage: conditional PUT, write race, listing ($BR_S3)" python pawsey/probe.py "$BR_S3"
  step "2. the full history with the store on Acacia" env BRSTORE_ROOT="$BR_S3/demo" python demo.py "$F" "$BR_WORK/acacia"
  step "3. the full history with a local store" python demo.py "$F" "$BR_WORK/local"
  step "3b. oracle manifests" python wxy_check.py "$F" "$BR_WORK/local"
  step "4. GDAL reads the committed versions" python pawsey/gdal_check.py "$F" "$BR_WORK/local"
  echo; echo "store written to $BR_S3 (remove with: rclone purge '"$REMOTE"':${BR_S3#s3://})"
  [ $fail = 0 ] && echo "ALL STEPS PASSED" || echo "SOME STEPS FAILED: send the output back"
  exit $fail'
