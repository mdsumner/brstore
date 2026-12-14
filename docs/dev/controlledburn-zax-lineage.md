# controlledburn, burnscars and Zax: what the record shows

Status: fact-finding note, 2026-12-12. Read only: nothing here was posted or
sent to anyone. Times are UTC unless marked. Each fact links to its source;
inference is marked as such and kept to the sections that say so.

## 1. Short answer

- Earthmover's Zax preview (2026-12-07) burns county polygons onto the HRRR
  grid "as coverage weights" for zonal statistics. The post names no library
  for that step. It credits only Haskell's Control.Foldl for the fold design.
- The burning almost certainly comes from `burnscars`, a Rust crate in the
  `earth-mover` GitHub org written by Deepak Cherian. Its GitHub description
  is "A Claude-derived Rust port of `controlledburn`". Deepak said on
  2026-11-20 that he restructured it "to compose with generic folding
  infrastructure in brix/zax". No public Zax code exists yet to confirm the
  call path.
- `burnscars` attributes its sources well in the code: a NOTICE file, a
  README credits section, and per-file headers that name controlledburn
  (Michael Sumner), exactextract (Daniel Baston, ISciences) and fasterize, with
  pinned commits. Licence compliance is not in question.
- The gap is in three places: the Zax post credits none of this lineage; the
  burnscars README and NOTICE omit controlledburn-rs, which existed six weeks
  before burnscars and whose tests burnscars ported; and the one public
  exchange about joining efforts (burnscars issue 10) ended with Deepak
  preferring his own design and no plan to converge.
- exactextract's algorithm is now also in GEOS (since 3.14, as
  `GEOSGridIntersectionFractions`, by Dan Baston), but under LGPL.
  burnscars bans reading GEOS for that reason and ports the Apache-2.0
  exactextract code instead. That is a reasonable licence choice, and it is
  stated openly.
- SedonaDB (Apache, Rust, with R and Python packages) has zonal statistics
  today, but by GDAL's centre or all-touched mask, with no coverage weights.
  That is a concrete, open-source gap that controlledburn-rs fits, and
  Michael is already in its design discussion on chunk references.

## 2. What the Zax post says

Source: <https://www.earthmover.io/blog/zax-preview>, dated 2026-12-07,
authors Deepak Cherian, Matt Iannucci, Sebastian Galkin, Lindsey Nield,
Tom Nicholas, Samantha Hughes, Brian Davis.

- The demo computes a NaN-skipping, coverage-weighted mean of 2 m air
  temperature for 3,235 US counties over 16 HRRR runs. Zax "reprojects the
  counties to HRRR's Lambert conformal grid, and burns them onto it as
  coverage weights". The mean is two folds, sum of w*x and sum of w.
- The FAQ lists "Vector-raster joins, i.e. zonal statistics, with optional
  coverage weighting" as available today.
- Named: Xarray, Dask, Zarr, Polars, Pandas, Icechunk, Arraylake, Iceberg,
  Parquet/GeoParquet, GeoZarr, OME-Zarr, Control.Foldl, Rust, PROJ (in graph
  labels), OGC services, data sources.
- Not named: exactextract, Dan Baston, GEOS, controlledburn, fasterize,
  burnscars, or any Rust crate.
- "An open-source, embedded version of Zax will be released early next
  year."

The earlier compute roadmap post (2026-09-15,
<https://www.earthmover.io/blog/compute-roadmap>) mentions none of these
either. Earthmover's AGU list
(<https://www.earthmover.io/blog/earthmover-at-agu-2026/>) has Deepak's
poster "Zax: An AI-ready cloud-native array query engine" (IN23D-2589,
2026-12-08). I could not get the abstract text (see section 9).

## 3. Timeline

| Date (UTC) | Event | Source |
|---|---|---|
| 2018-2023 | exactextract (ISciences, Dan Baston), Apache-2.0, needs GEOS | [isciences/exactextract](https://github.com/isciences/exactextract), `CMakeLists.txt` |
| 2022-07-08 | controlledburn first commit: "first working port from fasterize" | [hypertidy/controlledburn](https://github.com/hypertidy/controlledburn) `33e88ea` |
| 2022-11 to 2023-03 | Sparse scanline runs, lines, polygon ids | same repo, 22 commits in 2022-23 |
| 2025-08-11 | Dan Baston adds `GEOSGridIntersectionFractions` to GEOS (released in 3.14), files copyright ISciences, LGPL | [libgeos/geos](https://github.com/libgeos/geos) `2a6889ec`, `NEWS.md` |
| 2026-02-12 | controlledburn "total rewrite, from fasterize -> controlledburn -> gridburn+ee -> denseburn -> controlledburn" | `c6d0846` |
| 2026-07-08 | Pure C++17 core under `cpp/`, Python bindings | `a39b167`, `c90d0b8` |
| 2026-07-30 | Approx (centre-rule) mode; GEOS dependency removed | `63791c0`, `52eab38` |
| 2026-09-03 | controlledburn-rs first commit (10:00) and crate `controlledburn` 0.1.0 on crates.io (12:22) | [hypertidy/controlledburn-rs](https://github.com/hypertidy/controlledburn-rs) `e09ff29`; [crates.io/crates/controlledburn](https://crates.io/crates/controlledburn) |
| 2026-09-15 | Earthmover compute roadmap introduces Zax | blog |
| 2026-10-13 22:30 | controlledburn PR 19 merged, commit `1f8a25f` (the commit burnscars later pins) | controlledburn |
| 2026-10-13 to 14 | Same fixes in controlledburn-rs; property tests merged at `6198e44` (2026-10-13 22:30) | controlledburn-rs PRs 1, 2 |
| 2026-10-14 23:07 | Deepak opens controlledburn issue 20, "please add a LICENSE!" | [issue 20](https://github.com/hypertidy/controlledburn/issues/20) |
| 2026-10-14 23:47 | burnscars first commit: design spec and agent rules | [earth-mover/burnscars](https://github.com/earth-mover/burnscars) `3302b0b` |
| 2026-10-15 01:47 | Michael adds licence files (`2dfc93a`); Deepak: "LGTM. Thanks." Issue closed | issue 20 |
| 2026-10-15 04:34 | burnscars core done: 30 commits in under 5 hours, spec to oracle suite | `bca8fae` |
| 2026-10-19 | controlledburn ports a hole-coverage fix from controlledburn-rs issue 11 | controlledburn `810fbd6` |
| 2026-10-22 | `earth-mover/burnscars` repository created on GitHub | GitHub search API `created_at` |
| 2026-11-02 | burnscars 0.1.0 on crates.io (published by mpiannucci, Earthmover) | [crates.io/crates/burnscars](https://crates.io/crates/burnscars) |
| 2026-11-09 | Michael starts cb-compare: correctness and timing of both Rust crates | [hypertidy/cb-compare](https://github.com/hypertidy/cb-compare) |
| 2026-11-11 | Michael opens burnscars issue 10; controlledburn-rs PR 28 adopts burnscars' oracle fixtures, with credit | [burnscars issue 10](https://github.com/earth-mover/burnscars/issues/10); controlledburn-rs `2df6daf` |
| 2026-11-19 | controlledburn-rs 0.3.3 | crates.io |
| 2026-11-20 | Deepak replies on issue 10 (quoted in section 5); burnscars 0.2.0 turns output into a sparse coverage matrix (`Stretches`, after Finch.jl) | issue 10; burnscars PRs 13, 14 |
| 2026-12-07 | Zax preview post with coverage-weighted zonal stats | blog |
| 2026-12-08 | AGU poster IN23D-2589 | AGU list |

## 4. The code lineage

### burnscars

From the repository at its latest commit (cloned 2026-12-12):

- 51 commits: Deepak Cherian 39, dependabot 9, Samantha Hughes 2, Matthew
  Iannucci 1. Apache-2.0. Has a `CLAUDE.md` and `docs/superpowers/` spec and
  plan, so it was built with Claude Code agents, as its description says.
- `NOTICE`: "This product includes code ported from controlledburn
  (https://github.com/hypertidy/controlledburn), Copyright 2025 Michael
  Sumner" and "code ported from the exactextract library ... Copyright
  2018-2022 ISciences, LLC ... The ported subset is the algorithm core only".
- `README.md`, "Inspiration and credits": controlledburn, "the code that
  this crate ports; sparse output, the winding sweep, the approx mode";
  exactextract, "the exact coverage algorithm ... the reference for
  correctness"; fasterize, rusterize, GDAL rasterize, Finch.jl. "burnscars is
  a port of the controlledburn C++ core."
- Pins: controlledburn `1f8a25fd` and exactextract `67969d99`. "If
  controlledburn and exactextract disagree, exactextract wins."
- Per-file headers in `src/` repeat the controlledburn attribution with the
  commit.
- `tests/properties.rs`: "Ported from controlledburn-rs `tests/properties.rs`
  (Apache-2.0, Copyright 2026 Michael Sumner), commit 6198e44f."
  `benches/burn.rs` reuses the controlledburn-rs coastline bench "for a direct
  comparison with that crate".
- controlledburn-rs is not in the NOTICE or the README credits.
- Small inaccuracies: the copyright years. controlledburn's own `COPYRIGHTS`
  says 2022-2026, and its exactextract subset 2018-2023.
- The design spec says the crate leaves parallelism to "an external
  orchestrator (for example brix)", copies its tooling and CI "from brix",
  and plans "Materialize and pixel functions, as a brix adapter".
- "No code comes from GEOS or JTS. GEOS is used only as a black-box test
  oracle." The agent rules say why: "GEOS is LGPL-2.1. Translated GEOS code is
  a derivative work and makes the crate LGPL."
- crates.io: 0.2.2, about 2,600 downloads, no public reverse dependencies.

The spec gives no reason for porting the C++ core afresh rather than building
on controlledburn-rs, although it cites controlledburn-rs twice.

### controlledburn and controlledburn-rs

- controlledburn: 177 commits, 153 of them in 2026. R package on CRAN (0.3.2),
  C++17 core, Python bindings, Apache-2.0. `DESCRIPTION` and
  `inst/COPYRIGHTS` credit Noam Ross and EcoHealth Alliance (fasterize), Jim
  Hester, and Daniel Baston and ISciences (exactextract, vendored). The
  `architecture` vignette tells the story: fasterize, the sparse insight,
  exactextract, then replacing GEOS with a native core.
- controlledburn-rs: 121 commits (Michael 116, Claude 5), crate name
  `controlledburn`, 0.3.3, about 1,170 downloads. Its `NOTICE` credits the C++
  core, exactextract, fasterize (MIT text included) and, since 2026-11-11,
  burnscars for the oracle fixtures and two property tests.

### Exchange between the two

Code went both ways and was credited both ways at the file level:
controlledburn-rs tests went into burnscars on day one, and burnscars' oracle
suite went into controlledburn-rs on 2026-11-11. cb-compare found that the
two crates agree on output; the main trade-off is re-burning per tile against
burning once and slicing.

## 5. Is burnscars what Zax uses?

Evidence that it is:

- Deepak on burnscars issue 10, 2026-11-20: "#13 rejiggers the internal data
  structures (more inspired by Finch.jl's SparseRunList) to make it easy for me
  to compose with generic folding infrastructure in brix/zax." And: "I see
  this crate as just providing the sparse encoding that is used elsewhere for
  various purposes ... So I would happily eat a 20% slowdown in exchange for
  better composability."
- The Zax post computes the mean as two folds over coverage weights, which
  matches a sparse W[geometry, cell] matrix feeding a fold.
- burnscars lives in the `earth-mover` org; Earthmover staff set up its
  releases and CI.

What would confirm it: the open-source Zax release "early next year", its
`Cargo.toml`, and its NOTICE.

Inference: "brix" appears to be the internal name of the engine that is now
Zax, or a component of it. I found no public reference to brix outside
burnscars and issue 10.

## 6. exactextract and GEOS

- exactextract is the source of the exact coverage algorithm in all three
  codebases. controlledburn vendors an unmodified subset; burnscars and
  controlledburn-rs translate that subset to Rust.
- exactextract itself depends on GEOS. controlledburn removed the GEOS
  coupling in July 2026, which is what made a standalone core, and then a
  pure Rust port, possible.
- Dan Baston moved the same algorithm into GEOS in 2025 as
  `GEOSGridIntersectionFractions` (3.14), and fixed its robustness in
  October and November 2026 (`fc3eca90`, `06da4f3a`). Those files are LGPL,
  copyright ISciences. So GEOS, and anything that links it (R via sf, terra,
  geos; Python via shapely; GDAL), now has exact coverage built in.
- The Zax post credits neither. The algorithm's author has spent eight years
  on it, and it is in GEOS, the library most of the field links. That is the
  strongest and least personal attribution point.

## 7. SedonaDB and the cross-language opening

From `apache/sedona-db` (cloned 2026-12-12, latest commit 2026-12-11):

- Apache-2.0, Rust on DataFusion, with Python and R packages (`sedonadb`,
  `sdplyr`, a dplyr backend). Takes geometry through `geo-traits` 0.3, the
  same input trait that burnscars and controlledburn-rs (feature
  `geo-traits`, PR 35) accept.
- `RS_ZonalStats` and `RS_ZonalStatsAll` since 0.4.1 (PR 1066, 2026-07-31).
  They build a dense 0/1 mask with GDAL rasterize, centre rule or
  `all_touched` (`rust/sedona-raster-gdal/src/mask.rs`). No coverage
  fractions, no weighting, and the docs ask users to merge tiles with
  `RS_Union_Aggr` first.
- It has a Zarr reader (`sedona-raster-zarr`, 0.5.0) and active raster work.
- Issue 1598 (James Willis, 2026-11-19) proposes one chunk reference per band
  (uri, offset, size, codecs) with a Parquet and Iceberg mapping. Michael has
  already contributed the byterefs and "ladder" framing there.

What this means (inference):

- Zax has coverage-weighted zonal stats; SedonaDB has unweighted ones. A
  coverage mode in SedonaDB, through controlledburn-rs, would give R and
  Python users the same capability in an Apache project, with exactextract
  credited. Sparse output also removes the tile-merge step, because a burn on
  global lattice indices can be sliced per chunk.
- It is also a natural place to argue the attribution case without making
  it about Earthmover: the ASF expects NOTICE and provenance.
- Two engines with different licences and governance computing the same
  zonal statistics from the same exactextract core is a good basis for an
  open cross-check: same polygons, same grid, same weights.

## 8. The three grievances, against the record

1. Attribution of the method. Supported. The crate credits its sources well;
   the product announcement credits none of them, while it credits a Haskell
   library. It is fair to say this publicly and calmly, and it lands best
   framed around exactextract and Dan Baston first, then controlledburn.
2. The idea co-opted. Partly supported. burnscars is openly a port of
   controlledburn and says so. What was not acknowledged is controlledburn-rs:
   it existed for six weeks, burnscars took its tests, and then a parallel Rust
   crate was built rather than a contribution to it. The record gives no
   reason. Apache-2.0 allows all of this, so the claim is about community
   practice, not rights.
3. The fork without a conversation. The public record is thinner than the
   private one. Publicly there are two exchanges: issue 20 (licence, cordial,
   resolved within three hours) and issue 10 (Michael's comparison and his
   question about motivating data; Deepak's answer that his aims differ and
   composability matters more than speed). Issue 10 is still open. Anything
   beyond that is private and is not evidenced here.

## 9. What I could not verify

- Whether Zax depends on burnscars. No Zax source is public; PyPI `zax` and
  `brix` are unrelated projects.
- The text of AGU abstract IN23D-2589. The AGU site was not reachable from
  this session and search did not return it.
- What brix is, beyond the mentions above.
- Why burnscars was ported from the C++ core rather than built on
  controlledburn-rs.
- Any private correspondence between Michael and Deepak.
- The GitHub issue text was read through a page summarizer, so the issue
  quotes above should be checked against the pages before reuse.

## 10. Options (none acted on)

- Wait for the open-source Zax release and check its `Cargo.toml` and NOTICE
  for burnscars and exactextract. That turns section 5 from inference into
  fact.
- A short public note that credits exactextract, Dan Baston and GEOS for exact
  coverage, and mentions controlledburn and its Rust crate as the sparse,
  standalone form, without naming grievances.
- A friendly issue on burnscars asking to add controlledburn-rs to NOTICE and
  README credits, since tests came from it. Low cost, factual.
- Propose a coverage-weighted mode for SedonaDB `RS_ZonalStats` on top of
  controlledburn-rs, with an exactextract and GEOS oracle, and link it to the
  chunk-reference work in issue 1598.
