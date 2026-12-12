# R support in the brstore world: a landscape check

2026-12-11. Read-only survey of the public repos at these heads:
mdsumner/brstore (main, after PR 20), hypertidy/zaro (0.0.1.9049),
hypertidy/tabularberg (0.1.0.9000, icechunk crate 2.3.1),
USDAForestService/gdalraster (2.7.0.9080, 2026-12-09), OSGeo/gdal (main,
2026-12-11), mdsumner/raad.virtualize (main). Nothing was run. Effort
figures are guesses from reading the code.

## 1. Is the A / B / C framing fair?

Mostly yes, with one change. A and B are not alternatives to C. They sit
on a different layer.

- A (GDAL Icechunk driver plus gdalraster mdim) and B (tabularberg) are
  both **ways for R to reach the Icechunk projection** of a store. A reads
  it, and B reads it, writes it and versions it.
- C (brstore) is **what the store is**: flat byterefs tables, owned bytes
  in content-addressed packs, and one create-only root manifest per
  version. Icechunk is one projection of it, beside kerchunk JSON or
  Parquet, mdim.vrt and the flat export.

So I would frame it as three layers rather than three paths:

| Layer | What it is | R pieces today |
|---|---|---|
| Store | flat tables plus versions (brstore), or an Icechunk repo | brstore (Python only), tabularberg (Icechunk) |
| Projections | Icechunk, kerchunk, mdim.vrt, flat export | raad.virtualize renders all of them; tabularberg can write Icechunk from a byterefs table |
| Access | read a version, query the refs, decode pixels | GDAL/gdalraster, zaro, tabularberg DBI, DuckDB/Arrow |

The choice and flexibility you describe come from that layering, so the
framing stays a strength and not just complexity. A user can pick any
access tool, and the store does not care which one. The real choice is
only at the store layer: is the source of truth an Icechunk repo (A and B
are enough), or a brstore (C, with A and B still working on its Icechunk
projection)?

## 2. What exists today, path by path

### A. GDAL Icechunk driver plus gdalraster mdim

- GDAL main has an `Icechunk` raster driver (`frmts/icechunk`,
  `doc/source/drivers/raster/icechunk.rst`, "versionadded 3.14"). It is
  read-only. It reads Icechunk format v1 and v2 with inline, native and
  virtual refs, selects a branch or tag (`ICECHUNK:<dir>?branch=` or
  `?tag=`), and has `gdal driver icechunk list-branches` and `list-tags`.
  Under the hood it wraps `/vsiicechunk/{...}` around the Zarr driver. So
  it is unreleased until 3.14, but it is in main now.
- gdalraster dev (2.7.0.9080) has the mdim API: `GDALMultiDimRaster`,
  `GDALMDArray` with `$read()`, `mdim_read()`, and as of 2026-11-25
  `mdim_create()` with group, dimension and array creation. Most relevant
  here are `$getRawBlockRefs()` and `mdim_block_refs()` (GDAL >= 3.12, PR
  1043). They return file, offset, size and encoding for each stored
  block without reading it.
- What A gives brstore: (1) any brstore version is readable by GDAL
  already, through its kerchunk JSON render (proven on Setonix with GDAL
  3.13.3) or its Icechunk projection once 3.14 ships. (2)
  `mdim_block_refs()` is a **harvester in R**. It turns netCDF, HDF5, Zarr
  and (with 3.14) Icechunk into byterefs rows using GDAL's own idea of
  where the blocks are. That makes GDAL the oracle and the producer at
  once, which fits "prove bytes against GDAL".
- Gaps: GDAL has no brstore reader and no write path to Icechunk. Neither
  is needed if brstore keeps publishing projections. I have not checked
  whether `getRawBlockRefs()` through the Icechunk driver reports the
  virtual target URL or the repo-internal path. It is worth one test,
  because it decides whether A alone can harvest an Icechunk repo.

### B. tabularberg (Rust icechunk 2.3.1 via extendr)

- Full Icechunk API: repos, branches, tags, ancestry, diff, sessions,
  commit, rebase, conflicts, virtual refs with container authorisation.
- A DBI driver (`dbConnect(Icechunk(), url)`) that exposes `arrays`,
  `sources`, `nodes`, `ancestry`, `branches`, `tags` and one
  `refs_<array>` table per array, with chunk-index filters pushed down
  into Icechunk. Appending to a refs table writes a commit.
- Already a two-way bridge to byterefs:
  - `ic_to_byterefs(session, native = TRUE)` turns one snapshot into a
    byterefs table. Virtual refs become rows, and native or inline chunks
    become rows with a `data` blob.
  - `ic_repo_from_byterefs()` and `ic_write_byterefs()` go the other way.
- zaro already uses it: `zaro` opens an Icechunk snapshot through
  tabularberg (`R/icechunk.R`), optionally fetching virtual chunks
  itself (`direct = TRUE`).
- Its Rust side already links the `object_store` crate (through
  icechunk's `object-store-*` features) and Arrow FFI.

### C. brstore

- Today it is Python only (`brstore.py`, format `byterefs-store/draft-4`).
  Layout: `versions/<n>.json` root manifests, `meta/` array descriptions,
  `lists/` fragment trees, `frags/` Parquet fragments, `packs/` owned
  bytes, `tags/`.
- **C(i), created as brstores.** The producer is raad.virtualize. It is
  already R plus Python: harvest and collate in R/SQLite, then
  `py/render_icechunk.py` makes the Icechunk projection from the flat
  export. Adding a brstore commit step there is a pipeline change, not an
  R package change.
- **C(ii), translated from Icechunk.** tabularberg's `ic_to_byterefs()` is
  about 80 percent of the translator. What it lacks: native chunk bytes
  should go into packs (rows that point at `packs/<sha>.pack` with offset
  and size) instead of inline `data` blobs, and the result should be
  committed as a brstore version. History translates snapshot by snapshot
  (`ic_ancestry()` then one brstore version per snapshot). Branches do not
  translate yet, because brstore has none.
- R reading of brstore: none yet. zaro reads the **flat export**
  (`R/flatrefs.R`, `open_flatrefs()`), which is what any brstore checkout
  produces. So R can read any brstore version today, one step removed.

## 3. Effort, honestly

| Piece | Where | Size | Notes |
|---|---|---|---|
| Read a pinned brstore version in place | zaro | small (days) | root manifest JSON, then `meta/` and `lists/` JSON, then fragment URLs. Fragments are small Parquet, and pack rows are ordinary byte ranges that zaro's fetch already handles. The rest of zaro (plan, fetch, decode, altarr) is unchanged. |
| Same, as SQL | DuckDB from R | tiny | once the fragment URLs are known, `read_parquet([...])` views give `refs_<array>` for a version. Use tabularberg's table names so both look the same. |
| "Latest version" over plain HTTPS | store convention | small, needs a decision | `latest()` lists `versions/`. Over source.coop HTTPS without listing, a reader needs a tag, a version number or a pointer object. |
| Icechunk to brstore translator, C(ii) | tabularberg | moderate | packs for native bytes, a commit, a snapshot-by-snapshot replay. No branches. |
| Commit from R (conditional PUT) | tabularberg Rust, or call brstore.py | moderate | create-only PUT is `PutMode::Create` in `object_store`, which tabularberg already links. Doing SigV4 plus `If-None-Match` in pure R is possible but would be a second implementation to keep honest. |
| Harvest in R | raad.virtualize, gdalraster | exists | `mdim_block_refs()` is a second, GDAL-backed harvester. |
| GDAL reads brstore | GDAL | none needed now | keep publishing kerchunk and Icechunk projections per version. A native GDAL reader is a later ask, after the format settles. |

The bigger cost is the one you named: moving users from "a store is a
Zarr or Icechunk URL" to "a store is a versioned table". Two things soften
it. First, zaro users are already there, since every zaro read is a plan
of byte refs. Second, projections keep the URL habit working: a stable
Icechunk or kerchunk path per dataset still opens in GDAL, pizzarr and
xarray. The table is underneath for anyone who wants versions, diffs or
SQL.

## 4. Where the paths compose rather than compete

1. **tabularberg is the bridge**: Icechunk to byterefs (C(ii)), byterefs
   to Icechunk (the projection for C(i)), and the likely home of the
   Rust commit primitive. One Rust build, not a new package.
2. **The DBI vocabulary is the shared face.** `arrays`, `sources`,
   `refs_<array>` and `ancestry` already exist in tabularberg for
   Icechunk. A brstore version has the same tables, so DuckDB views over
   its fragments can expose the same names. dbplyr code would then not
   care which store it is talking to.
3. **GDAL is reader, oracle and harvester.** It reads the projections
   (A), checks the bytes, and `mdim_block_refs()` feeds rows into C(i).
4. **zaro is the R reader for every form**: flat export (today),
   Icechunk via tabularberg (today), and a pinned brstore version (small
   addition).
5. **Writing stays in the producer.** raad.virtualize harvests and
   commits, and R packages stay readers plus the tabularberg bridge. This
   matches "compose with GDAL, DuckDB, Arrow/Parquet" and avoids an R
   monolith.

## 5. brstore plus byterefs as the home of the alternative take

Read together, the two repos already split the story cleanly:

- **byterefs/spec** says what a store *is*: a table of byte ranges plus a
  plan, with every format a projection. It is the noun.
- **brstore** says how that table *changes safely*: harvest into packs,
  one create-only root manifest per version, and a conflict check as a
  join. It is the verb, and the obvious place to show how the pieces fit,
  because it is where the projections, the readers and the producers
  meet.

A short "map" page in brstore (store, projections, access, with R, GDAL,
DuckDB and Python as columns) would make it the front door. This doc is a
draft of the R column.

### Where it is a good run

- **Archive-style virtual stores** (everything raad.virtualize publishes):
  mostly virtual refs, daily or slower appends, one writer. Measured
  history cost is level with Delta and Icechunk, and commits take
  hundredths of a second.
- **Reading from anything.** A version is plain Parquet plus JSON, so
  DuckDB, Arrow, zaro, GDAL (through a render) and wxy-refs all read it,
  with no Icechunk library in the path.
- **Asking questions of the refs**: diffs, "which files does this
  version touch", cost per array. These are SQL over fragments.
- **Held bytes** (materialize, derived levels, bottom field): packs make
  owned and virtual chunks the same kind of row.
- **Browsers**: one small root manifest plus pruned Parquet, against
  Icechunk manifests at about 16 MB per 365 steps.

### Where it is painful

- **Users who write through Icechunk.** For someone doing
  `xarray.to_zarr(icechunk_session)` today, brstore offers `brzarr.py`.
  That is a Python prototype, and R has no equivalent of either.
- **Branches.** Icechunk has them, brstore does not yet. Any translation
  from a branched repo flattens it.
- **Two histories.** Icechunk snapshot ids and brstore version numbers
  are different clocks. Once both are published, a mapping (snapshot id
  per brstore version) has to be recorded somewhere, or readers cannot
  say which Icechunk snapshot equals version 61.
- **Draft format.** Every R reader written now tracks a moving target.

### The "Icechunk would need to support flat byterefs" scene

This is where it gets messy, and it helps to separate four degrees of it:

1. **Projection, one way (today).** brstore or the flat export is the
   truth, and Icechunk is rendered from it (`render_icechunk.py`,
   `ic_repo_from_byterefs()`). Icechunk needs no change. Its virtual
   refs can point straight into `packs/` (a pack is just a file with
   offsets), with the store prefix authorised as a container. Costs:
   manifests are duplicated, re-rendered at the slow cadence (daily to 4x
   daily), and the history mapping above. This is clean, and is what the
   project already decided.
2. **Round trip.** Someone writes to the Icechunk projection and the
   write must come back. That means `ic_to_byterefs()` on the new
   snapshot, a diff against the last brstore version, and a commit. It
   works per snapshot, but it is a sync job with two commit logs that
   can diverge, and conflict resolution happens twice (Icechunk's
   rebase, then brstore's join). This is the first truly messy level. I
   would refuse it as a general mode and allow it only as an explicit
   import (C(ii)), never as live two-way sync.
3. **Icechunk reads byterefs fragments as manifests.** This would be an
   upstream format change: a manifest kind that says "rows live in this
   Parquet file" in place of Icechunk's flatbuffer manifests. It would
   remove the duplication, but it asks Icechunk to adopt the core idea
   of this project, and it couples their release cycle to the byterefs
   schema. It is worth raising as an idea. It is not worth planning on.
4. **Icechunk adopts store-level commits over tables.** At that point
   Icechunk is brstore. This is the "we built a database" rhetoric taken
   seriously, and it is out of our hands.

The honest position for the write-up: level 1 is the design, level 2 is
an import tool and not a mode, and levels 3 and 4 are a conversation with
upstream. R sits comfortably at level 1. tabularberg covers both
directions of it, zaro reads all forms, and GDAL reads the projections.

## 6. Suggested order

1. zaro: `open_brstore(url, version = or tag =)` that resolves a version
   to fragment URLs and reuses the flat-refs reader. Keep it on a branch
   or behind an experimental flag until the store format leaves draft.
2. Decide how a reader finds "latest" over HTTPS (a tag, or a pointer
   object written after each commit).
3. tabularberg: let `ic_to_byterefs()` write native bytes to packs, then
   commit. That gives C(ii) with history.
4. Test once whether gdalraster's `getRawBlockRefs()` through the GDAL
   3.14 Icechunk driver reports virtual target URLs.
5. Only then decide whether R commits go through tabularberg's Rust or
   stay in Python inside raad.virtualize.

Risks: brstore is a draft format (draft-4), so R readers must expect
change. It has no branches, so translating branched Icechunk repos loses
branches. And with three tools there are three things to keep in step,
which the shared table vocabulary is meant to limit.
