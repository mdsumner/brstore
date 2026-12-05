# Copying Bluelink bytes onto Acacia: in place on Gadi or from outside

A practical comparison, not a controlled one. The question is what it takes,
end to end, to bring a selection of BRAN2023 bytes into a store on Acacia by
two routes that exist today:

- **(a) in place, NCI Gadi.** Sources are local files under
  `/g/data/gb6/BRAN/BRAN2023/daily/`, read as the rows name them (remap
  target `none`). Only the copyq reaches Acacia, so the whole job runs there
  on one CPU.
- **(b) from outside, Pawsey Setonix.** Sources are read over NCI's THREDDS
  (remap target `public`, `/g/data/gb6/` to
  `https://thredds.nci.org.au/thredds/fileServer/gb6/`), 8 requests at a
  time (THREDDS takes somewhere between 10 and 20; `--jobs` is capped at 10).

Both write to Acacia, so the destination is the same. A third run, **(c)**,
is (b) with `--jobs 1`: same machine, same network path, same destination,
only the parallelism differs. That is the fair half of the comparison; (a)
against (b) is the real-world half.

## What each run does

`bulkcopy.py`, in four timed phases, with the same code on both machines:

1. **seed**: the replayed store (`run.sh real` makes it, rows pointing at
   the sources) is copied object by object to `<run>/store` on Acacia.
   Every object is immutable and create-only, so this is a plain copy;
   `versions/` go last, so a reader never sees a version whose objects are
   missing. This is the prep: one store, rows as published.
2. **copy**: `materialize.py` on the store on Acacia. The selection's
   distinct byte ranges are fetched once, neighbours joined (up to 16 MB a
   request), packed, and the rows rewritten to point at the packs, a commit
   per 256 MB.
3. **verify**: 24 rows picked across the selection; the bytes in the pack on
   Acacia must equal the bytes at the source range (sha256).
4. **flat**: the new version exported as the three-file flat store, packs
   remapped to the store's own `s3://` prefix, and put at `<run>/flat/`. Only
   needed for readers without brstore, such as an Icechunk projection.

It prints one JSON object (seconds per phase, MB, MB/s, CPUs usable, queue
or partition) and writes it to `$BR_WORK/bulkcopy-<time>.json`.

## How to run

Use the same selection for all three runs. The default is `salt`, the last 8
days (about 1.2 GB, from the earlier 2-day run of 291 MB). Every run writes
to a fresh `s3://aad-derived/raad-scratch/brstore-test/<UTC time>/`, so runs
never see each other's packs.

Credentials: `bulkcopy.py` uses `AWS_*` if set, else reads the
`pawsey1197` remote from your rclone config file (never printed). On Gadi
that remote must be in `~/.config/rclone/rclone.conf` there, unencrypted,
or pass `AWS_*` to the job with `qsub -v`.

The flat URL below is the one used for the earlier salt run; change the
dataset name if it differs.

```sh
FLAT=https://data.source.coop/ausantarctic/ausantarctic-scratch/bluelink/bluelink-daily-salt/flat
```

**(a) Gadi**, from the brstore checkout:

```sh
bash nci/run.sh real $FLAT            # login node: replay, installs duckdb
qsub -v BULK_ARGS="--route gadi-copyq-j1 --jobs 1 --last 8" nci/copyq.pbs
```

`nci/run.sh copy` needs obstore, which it installs once into
`/g/data/$PROJECT/$USER/brstore-py` (pip, so it needs the network; the
copyq has it, so the job does this itself the first time). Check
`nci/copyq.pbs` for `-P jk72` and the storage line before submitting.

**(b) and (c) Setonix**, from the brstore checkout, login node or the copy
partition:

```sh
bash pawsey/run.sh real $FLAT
bash pawsey/run.sh copy --target public --route setonix-j8 --jobs 8 --last 8
bash pawsey/run.sh copy --target public --route setonix-j1 --jobs 1 --last 8
# or as jobs:
sbatch --export=ALL,BULK_ARGS="--route setonix-copy-j8 --jobs 8 --last 8" pawsey/copy.sbatch
```

Paste back the three JSON objects. Remove the stores afterwards with the
`rclone purge` line each run prints.

## What to read in the results

- `seconds.seed` is the price of putting the published rows on Acacia. It is
  the same work on both routes; on Gadi it is paid from the copyq.
- `seconds.copy` and `copy.mb_per_s` are the comparison. On Gadi the read is
  local and the cost should be the single PUT stream from Canberra to Perth;
  on Setonix the cost is THREDDS. The earlier Setonix run did 291 MB in 42.8 s
  at 4 jobs (6.8 MB/s).
- `plan.requests` against `copy.requests`: they must agree, as before.
- `verify.equal` must equal `verify.rows`.

## Prep for Icechunk, by route

What the published stores hold today: flat rows name `/g/data/gb6/...`
paths with a `public` remap rule to THREDDS. The published Icechunk repo is a
projection of that flat store with absolute `https://thredds.nci.org.au/`
virtual refs (its one container).

**Reading in place, before any copy.**

| | brstore / flat | Icechunk |
|---|---|---|
| Gadi | nothing: `--target none` reads the paths as stored | the published repo names THREDDS URLs. Reading `/g/data` needs a second projection of the flat store with the paths left as they are and a `file:///g/data/gb6/` container: a new repo, because the absolute URL is written into every manifest |
| Setonix | `--target public` | the published repo as it is |

Icechunk 2 also has relative virtual refs (`_vcc://<container name>/<path>`,
resolved against the container's `url_prefix` from config). A repo written
that way could be pointed at `/g/data` or THREDDS by configuration alone,
which is the remap rule again. Not checked here whether a container's prefix
can be changed on an existing repo; worth a test before relying on it.

**After the copy, bytes on Acacia.** Both routes end with the same store, so
the prep from here is the same whichever route made it:

1. **brstore**: nothing. Rows point at `packs/` inside the store; any site
   reads the version through the store, or through the flat export.
2. **Icechunk re-initialised from flat byte refs** (recommended if a repo is
   wanted): project `<run>/flat/` as raad.virtualize projects the published
   flat store, with one virtual chunk container for `s3://aad-derived/` at
   the Acacia endpoint. No byte moves; the cost is the manifests (16 MB per
   365 steps for bluelink-daily-temp).
3. **Icechunk with its own (native) chunks**: read every chunk through a
   virtual repo and write it as a native chunk. One request a chunk, which is
   the 380.6 s against 42.8 s case for two days of salt, and a second copy of
   the bytes if the packs are also kept. Only worth it if the repo must own
   its bytes outright.

Rewriting the virtual refs of the existing repo in place does the same work
as (2), since every manifest changes, and leaves a history whose earlier
versions still point at THREDDS.

Not done: a source check at fetch time (If-Match on the source ETag), and
overlapping a batch's PUT with the next batch's reads, which would help most
on the one-CPU copyq.

## Results, 2026-12-05

Run by Michael, 05:37 to 06:07 UTC. Bluelink daily `salt`, the last 8 days
(24,480 chunks, 1,160.9 MB), from version 61 of the replayed flat store,
planned as 76 requests (16 MB at most each) and 4 commits on every route.
Every run checked 24 of 24 sampled chunks equal to their source bytes. Raw
numbers in `results/bulkcopy-2026-12-05.json`.

| route | where | parallel reads | copy, s | MB/s | seed, s | flat, s |
|---|---|---|---|---|---|---|
| (a) in place | Gadi copyq, 1 CPU, `/g/data` | 1 | 42.5 | 27.1 | 13.6 | (out of memory) |
| (b) from outside | Setonix login, THREDDS | 8 | 128.4 | 9.0 | 8.9 | 51.6 |
| (c) from outside | Setonix login, THREDDS | 1 | 738.7 | 1.6 | 7.5 | 51.3 |

- In place on one CPU is 3 times the external route at 8 parallel reads, and
  17 times it at one. The copyq's single CPU is not the limit: it reads
  `/g/data` locally and the time is mostly one PUT stream to Perth.
- Over THREDDS, 8 reads at a time is 5.8 times one at a time. One 16 MB
  request takes about 10 s from THREDDS alone.
- The flat export failed on Gadi because `checkout` held all 37.5 million
  rows as Python objects; it now writes a fragment at a time (PR 19). On
  Setonix it took 51 s for 395 MB, the same on both runs.
- One run each. (b) went before (c), so if THREDDS kept anything warm it
  favoured (c), and the gap between them is if anything understated.

For a sense of scale, at these rates (about 145 MB a day of salt, 12,265
days, so about 1.8 TB): about 18 hours on the copyq, 2 to 3 days at 8
THREDDS reads. Packs are committed every 256 MB and a rerun skips rows
already in packs, so a run that hits the copyq's walltime resumes where it
stopped. Not measured: more than one read at a time on the copyq, or a PUT
overlapped with the next batch's reads.
