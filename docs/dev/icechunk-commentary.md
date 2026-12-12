# Icechunk on its own terms: a commentary

2026-12-12. A reading of Icechunk as it is, not as a foil for brstore.
Written so it can be reworked into a blog post: each section makes one
point, and the evidence is listed with it.

Sources, read at these heads (nothing new was run for this note; the
measurements quoted are from earlier runs, cited where used):

- earth-mover/icechunk main at 94ce637 (2026-12-11): `Changelog.md`
  (library 2.4.2), the spec (`icechunk-python/docs/docs/reference/spec-v2-1.md`),
  `version-policy.md`, `languages.md`, `design-docs/`, the Cargo workspace.
- crates.io and PyPI metadata (2026-12-12): icechunk 2.4.2; GDAL 3.13.4 on
  PyPI is an sdist only; rasterio 1.5.2 ships 36 wheels.
- OSGeo/gdal main (2026-12-11): `frmts/icechunk/` and
  `doc/source/drivers/raster/icechunk.rst`.
- zarr-developers/zarr-specs and zarr-extensions main (2026-12-12).
- hypertidy/altarr main (0.1.1.9000, 2026-11-19), r-lib/rray main (0.2.0
  RC, 2026-11-17).
- Earlier work in this project: byterefs/spec `notes/bytes-in-place.md`
  section 5, wxylib/design `docs/m16`, the Icechunk wasm assessment
  (2026-11-30, project files), and [r-support-landscape.md](r-support-landscape.md).

## Summary

Icechunk is two things that are easy to conflate: a published storage
specification, and the one engine that fully implements it. The
specification is good: RFC 2119 language, implementer notes, a small set
of file types, and a commit protocol that needs nothing but conditional
writes on object storage. It is implementable, and has been: GDAL has an
independent C++ reader of about 3,800 lines, and there is a pure Go
implementation that writes.

What is monolithic is not the code (the Rust workspace is split into
published crates) but where the operations live and who moves the format.
Every question you can ask of a repository (which chunks, which source
files, what changed) is answered by the engine or not at all. The spec
lives in the engine's repository, versions with it, and is changed by the
company that ships it. The format moved v1 to v2 to v2.1 in about a year.

Cross-platform reach has improved fast in 2026: an official browser build,
a GDAL driver in main, community implementations in Go, TypeScript and
C++. The gaps that remain are structural: no C ABI, no tabular view of
manifests, virtual references that are not a Zarr-level standard, and no
native R binding (the Icechunk docs say "planned"; the community has
already built one).

The things that would have made it more community integrated are mostly
about layering: put the chunk manifest in Zarr, expose manifests as plain
tables, give the format its own home, and meet the OSGeo binary stack
where R, QGIS and the GDAL CLI already live. Some of this is happening.

## Short form

A version for a post or a talk slide, with the argument in four steps.

1. **kerchunk Parquet hinted at a table.** Its refs were plain Parquet:
   byte ranges that anything reading Parquet could open. It was not yet a
   database form. Rows are positional (the chunk index is implied by row
   number), the layout is fsspec's, an update is a full rewrite, and there
   are no checksums or versions.
2. **Icechunk folded the idea into an engine.** It fixed those problems:
   explicit chunk keys, transactions, checksums against changed sources,
   history, splitting. It is imperfect but has good qualities. What it
   lost was the part worth keeping: the refs are no longer something you
   can hold. They live in flatbuffers manifests, reached through the
   engine.
3. **byterefs makes it a real table.** Explicit `dim_*` keys, `path`,
   `offset`, `size`, `sources` with etags, and every format a projection
   of the rows.
4. **A small I/O scheme would open the crack.** It would give the table
   back without touching Icechunk's format:
   - *Import a table as a commit.* This half exists.
     `set_virtual_refs_arr` (Python) takes an array path, a list of
     locations and numpy arrays of offsets and lengths, zero-copy. That is
     a byterefs fragment in all but name.
   - *Export a snapshot's refs as a table.* This half is missing. It needs
     Arrow out, with a documented schema: array path, chunk index columns,
     location, offset, length, etag or last-modified, and an inline or
     native flag. tabularberg's `ic_to_byterefs()` already does it in R,
     so the ask is "upstream this, with a stable column schema".

That is a feature request, not a spec negotiation. If it landed, the
byterefs spec could carry an "Icechunk profile" mapping those columns,
and the two would interoperate by acknowledged convention, with neither
changing its format. In one paragraph:

> kerchunk's Parquet refs were a plain table of byte ranges that anything
> reading Parquet could open. Icechunk took that idea into an engine:
> transactional, checksummed and fast, but the table is no longer
> something you can hold. It is imperfect but has good qualities. A small
> I/O scheme would give the table back without touching Icechunk's
> format: export a snapshot's refs as a table, and import a table as a
> commit. Half of that already exists.

## 1. What it is

### The specification

The current spec is version 2.1 (Icechunk 2.1.0 and later). It describes
one repository as a Zarr hierarchy plus five kinds of file:

| File | Role | Mutable? |
|---|---|---|
| `repo` (repo info) | entry point: branches, tags, snapshot list, ops log | yes, by conditional update only |
| `snapshots/<id>` | the hierarchy, array metadata, pointers to manifests with extents | no |
| `manifests/<id>` | chunk references: inline bytes, a native chunk object, or a virtual (url, offset, length, checksum) | no |
| `chunks/<id>` | native chunk bytes, possibly several per object | no |
| `transactions/<id>` | what a session changed, for rebase and diff | no |

Every metadata file is a 39-byte header (magic, a 24-byte implementation
name, spec version, file type, compression) followed by a zstd-compressed
flatbuffers payload. The schemas are `icechunk-format/flatbuffers/*.fbs`
(about 680 lines in all), and the spec says the comments in them are
normative.

The goals are stated plainly: object storage only, no catalog,
serializable isolation, time travel, chunk references into other files,
cheap schema evolution. The non-goals are just as plain: low latency, a
catalog across repositories, and access control. A commit writes
immutable objects, then swaps `repo` with `If-Match`. We checked this
protocol on Acacia (2026-11-30): one winner out of 16 racing writers.

This is a careful, honest spec. It borrows from Iceberg and says so.

### The engine

The `icechunk` crate (2.4.2) does everything else: storage backends (S3,
GCS, Azure, HTTP, local, R2, Tigris, custom callbacks), sessions, change
sets, conflict detection and rebase, the Zarr key/value store interface,
virtual chunk containers with credentials and authorization, manifest
splitting and preloading, garbage collection and expiration, migrations,
feature flags. The official Python, Node and browser packages bind this
crate (PyO3, napi, wasm-bindgen).

The version policy ties the two together: a library's major version
equals the on-disk major version, and "breaking API changes may occur in
minor releases". So the spec has a version number, but its release
cadence is the engine's.

## 2. How monolithic is it?

"Monolithic" can mean three different things here, and the answers
differ.

**Code: less than its reputation.** The Rust workspace is split into
published crates: `icechunk-format` (types and serialization),
`icechunk-storage` (the storage trait), `icechunk-types`, `icechunk-s3`,
`icechunk-arrow-object-store`, and the engine. All are on crates.io. A
Rust project could read the format with `icechunk-format` alone.

**Operations: yes.** Everything you might want to know about a repository
is reached through the engine's session and store API, or through
`inspect_*` calls that return Python dicts. There is no table to query.
Questions like "which source files does this snapshot depend on", "how
many chunks of this array are virtual", or "what differs between these two
snapshots for this region" are engine calls, or a walk of every manifest.
In the wasm assessment, `store.list()` on a 37.5 million chunk repo
returned 37,530,910 keys and had to load every manifest to do it. The
format holds all of this as rows; it is just not handed out as rows.

**Format stewardship: yes.** The spec is a Markdown page inside
`icechunk-python/docs/` in the engine's monorepo, changed in the same
pull requests as the code. Design documents are public (18 of them), and
the licence is Apache-2.0, but most of the last 50 commits come from
company addresses, and there is no process by which an outside
implementer proposes a format change. The test repositories that pin
each spec version (`icechunk-python/tests/data/test-repo-v1`, `-v2`, and
split and expiry variants) live in the Python test tree rather than as a
published conformance suite.

**The counter-evidence matters.** Independent implementations exist and
are listed on Icechunk's own languages page:

| Implementation | Language | Access |
|---|---|---|
| GDAL Icechunk driver (3.14, in main) | C++ | read; spec v1 and v2; inline, native and virtual refs; branches and tags |
| solomonsealed/icechunk-go | Go | read and write; also runs in Cloudflare Workers |
| EarthyScience/icechunk-js | TypeScript | read |
| Neuroglancer | JavaScript | read |

GDAL's reader is about 3,800 lines and needs only libzstd, flatbuffers
headers and its own Zarr driver. That is the best evidence that the spec
is complete enough to implement from. Writing is another matter: only the
Rust engine and the Go implementation write, and only the Rust engine does
rebase, garbage collection and expiration.

Verdict: the format is open and readable by others; the system is
single-vendor in practice, because writing, querying and evolving it all
go through one codebase.

## 3. Cross-platform reach, December 2026

| Platform | Path | Read | Write | Notes |
|---|---|---|---|---|
| Rust | `icechunk` crate | yes | yes | reference implementation |
| Python | `icechunk` on PyPI (2.4.2) | yes | yes | first class for zarr-python and xarray |
| Node | `@earthmover/icechunk`, native addons | yes | yes | includes `setVirtualRefs` |
| Browser | same package, wasm (2.4.0+) | yes | yes, but **not virtual refs** | 4.5 MB wasm; no isolation headers; needs CORS and exposed `ETag` on every host |
| Java, Julia | icechunk-java, Zarrs.jl | yes | yes | experimental, own repos |
| Go | icechunk-go | yes | yes | independent |
| GDAL (C++) | Icechunk driver, 3.14 | yes | no | reaches every GDAL binding: gdalraster, terra, sf, osgeo.gdal, QGIS, the CLI |
| R | tabularberg (extendr, crate 2.3.1) | yes | yes | community; full API plus a DBI driver; Icechunk docs say native R is "planned" and point to reticulate |

Platform costs we measured (wasm assessment, 2026-11-30):

- **Manifests dominate remote reads.** On bluelink-daily-temp, manifests
  split every 365 time steps are about 16 MB each. Reading 50 scattered
  chunks (3 MB of data) fetched 458 MB of manifests. The split is the
  producer's choice, but nothing in the format tells a reader how big
  the thing it is about to fetch is before it decides.
- **Daily commits rewrite the manifest they touch** (m16, Icechunk 2.3.0):
  one year of daily appends is 22 MB split per day, 1.84 GB split per
  365 days. Producers need to know this, and the docs do not lead with it.
- **Public is not browser-readable.** Earthmover's own public bucket sent
  no CORS headers, so no page could open it.
- **One GET per virtual chunk.** No coalescing of adjacent ranges in the
  browser path.

## 4. The R and Python asymmetry

Michael's observation is that R is about to get Icechunk support that
Python lacks. That is true in a specific sense, and it is worth being
exact about which.

**Python is not short of Icechunk.** icechunk-python is the flagship.
For xarray and Zarr users, reading and writing Icechunk in Python is
better supported than anywhere else.

**Python is short of the GDAL path.** The `GDAL` package on PyPI is a
source distribution only (3.13.4); there are no official osgeo.gdal
wheels. rasterio ships 36 wheels with its own GDAL inside, but exposes
the classic raster API, not GDAL's multidimensional API. So the GDAL 3.14
Icechunk driver reaches Python users mainly through conda-forge, and the
pip-installed majority sees Icechunk only through icechunk-python. In
Python, "GDAL reads Icechunk" and "Icechunk reads Icechunk" are separate
worlds.

**R gets all three layers at once.** On the GDAL side, CRAN binaries of
gdalraster, terra and sf link a GDAL, and gdalraster dev has the
multidimensional API plus `mdim_block_refs()` (file, offset and size per
block from GDAL itself). On the engine side, tabularberg gives the full
Icechunk API and a DBI driver with one refs table per array. Underneath,
two array projects line up:

- **altarr** (hypertidy, 0.1.1.9000) makes a lazy chunked array that R
  sees as a plain double, integer or logical vector with a `dim` and no
  class. Chunks come from a fetch function, so Icechunk, a byterefs table
  or GDAL can sit behind it. `x[cbind(i, j, k)]` and `x[i]` become planned,
  batched chunk reads in unpatched R; `x[i, j, k]` does not yet, and the
  README names the small change to R's `ArraySubset` that would fix it.
- **rray** (r-lib, Posit) was revived on 2026-11-17 as 0.2.0, "array
  helpers" that "broadcast, reshape, reduce, and index base R arrays",
  with no class of its own.

Put together: a remote Icechunk or byterefs array that is a base R array,
handled by Posit-maintained array tooling, with no class to negotiate
between packages. That is a cleaner story than Python has, where
xarray's lazy backends, dask and the array API standard are separate
layers. People who work in both languages (Michael names Eli Holmes and
Openscapes) are starting to notice.

The caveats are real and unchecked:

- Whether CRAN's Windows and macOS GDAL builds will include the Icechunk
  driver (it needs libzstd and the Zarr driver) is a build choice by
  package maintainers, not yet made.
- Whether rray 0.2.0 is on CRAN yet was not checked.
- Most rray operations will need the data, so on an altarr array they
  will materialize through `DATAPTR`. The win is a shared vocabulary of
  plain arrays, not lazy algebra.
- altarr and tabularberg are experimental, and the change to R that
  would let `x[i, j, k]` plan its reads is a proposal, not in R.

## 5. What is missing

On its own terms, not against any alternative:

1. **A spec with a life of its own.** A separate repository, versioned
   releases, published conformance fixtures, and a change process that
   outside implementers can use. The languages page shows the demand: it
   lists four independent implementations and warns that they "may lag
   behind new spec versions".
2. **A tabular view of manifests.** No official Arrow or Parquet export of
   chunk references, sources or diffs. The rows exist; they are reached
   one engine call at a time, or not at all outside Python and Rust.
   tabularberg's DBI driver shows how little it takes to add one.
3. **Virtual references as a Zarr standard.** zarr-specs defines no core
   storage transformers, and zarr-extensions registers none, so there is
   still no Zarr-level chunk manifest; the proposal (zarr-specs issue 287)
   is older than Icechunk 1.0 and its status was not checked here. Virtual references therefore live in
   Icechunk's own format, in kerchunk's fsspec convention, or in DMR++.
   Icechunk is a Zarr store, not a Zarr extension.
4. **A C ABI.** Every binding is language specific (PyO3, napi,
   wasm-bindgen, JNI, extendr). There is no `libicechunk` with a header
   that GDAL, R, Julia or Fortran could link once. GDAL reimplemented
   instead.
5. **Virtual refs from the browser.** The wasm build reads virtual chunks
   but cannot write them.
6. **Producer guidance up front.** Manifest split size decides both
   browser read cost and daily commit cost by one to two orders of
   magnitude (section 3). It is a configuration option, not a headline.
7. **Range coalescing** for neighbouring virtual chunks.
8. **Stability.** Three on-disk formats in about a year, and API breaks
   allowed in minor releases. The migration path is documented and
   tested, which helps, but every independent implementation pays for
   each change.

Explicit non-goals (a catalog across repositories, access control inside
a repository) are not counted as missing; the spec is right to leave
them out.

## 6. What could have made it more community integrated

These are counterfactuals, so they are opinions, but each has a precedent.

1. **Layer it.** Put the chunk manifest (references, inline bytes,
   checksums) into Zarr as an extension, and build transactions and
   history on top. Then kerchunk, VirtualiZarr, GDAL's Zarr driver and
   Icechunk would share one reference layer, and Icechunk would be the
   versioning layer rather than the only home of versioned references.
   Precedent: Iceberg is a table format layered on Parquet, not a new
   file format.
2. **Give the spec its own home.** A standalone repository with releases
   and fixtures, as GeoParquet and Zarr have. Once there are several
   implementations, a neutral steward (the Zarr community, Pangeo,
   NumFOCUS or OSGeo) makes outside implementers partners rather than
   followers.
3. **Expose manifests as tables.** Flatbuffers were chosen for zero-copy
   speed, and that is a fair engineering choice for the engine. An
   official Arrow export beside it would let DuckDB, Polars, R and GDAL's
   vector side ask questions without the engine. Earthmover's own writing
   says virtual chunks "play a similar role that an 'external table' does
   in more traditional databases" (Nicholas and Galkin, June 2026), so the
   tabular view is already in their framing.
4. **Ship a C ABI and meet the OSGeo binary stack.** A `libicechunk` in
   conda-forge, OSGeo4W and the static GDAL builds used by CRAN packages
   would have put Icechunk under R, QGIS and the GDAL CLI from the start.
   (GDAL's independent reader is arguably the better outcome for the
   spec, since it tests it; but it arrives in 3.14, not yet released,
   and it is read-only.)
5. **Treat R as a first audience, not a reticulate example.** The R
   community built tabularberg with a DBI interface. Endorsing or
   co-maintaining it would cost less than a native binding and would
   reach a community with strong array and spatial traditions.

**In fairness.** A single company shipping fast is why Icechunk exists at
all, with a careful spec, Apache-2.0 code, public design documents, a
browser build, and a languages page that credits independent work. Each
of the suggestions above trades speed for breadth, and standards
processes are slow. The direction of travel in 2026 (split crates,
wasm, community implementations listed, native R "planned") is toward
more openness. The question is whether the format and the reference layer
get a home outside the engine before the community needs one.

## 7. What this means for brstore

Briefly, since this note is not a pitch: the things missing from
Icechunk on its own terms (a tabular view, a reference layer separate from
versioning, a format readable with no engine) are the things byterefs and
brstore already are. That supports the current position: Icechunk is a
projection, rendered on the producer's cadence, and read through
whichever engine the reader has. It is not a reason to compete with it.

## 8. Worth checking next

- Whether CRAN GDAL builds (rwinlib, the macOS recipes) will enable the
  Icechunk driver in 3.14.
- rray 0.2.0 on CRAN, and which rray operations an altarr array survives
  without materializing.
- Whether Earthmover would take an Arrow export of manifests upstream (a
  small, concrete ask that tests point 3).
- The status of zarr-specs issue 287 and any newer chunk-manifest
  extension proposal.
- Whether gdalraster's `getRawBlockRefs()` through the GDAL Icechunk
  driver reports virtual target URLs (also in the R landscape doc).
