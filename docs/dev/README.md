# Development documents

Working notes on where brstore fits with other tools and what it would
take to support them. These are surveys and scoping notes, not decisions
or format proposals; the design record is in `docs/` one level up.

| Document | What it covers |
|---|---|
| [r-support-landscape.md](r-support-landscape.md) | R access to brstore and Icechunk (GDAL Icechunk driver and gdalraster, tabularberg, zaro), how the paths compose, where the approach runs well or hurts, and the levels of "Icechunk supports flat byterefs" |
| [icechunk-commentary.md](icechunk-commentary.md) | Icechunk on its own terms: spec versus engine, how monolithic it is, cross-platform reach, the R and Python asymmetry, what is missing, and what could have made it more community integrated |
| [controlledburn-zax-lineage.md](controlledburn-zax-lineage.md) | Fact-finding on controlledburn, controlledburn-rs, Earthmover's burnscars crate and the Zax preview: dated timeline, attribution in code versus the announcement, exactextract and GEOS, and where SedonaDB fits |
