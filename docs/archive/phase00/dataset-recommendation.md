# Dataset recommendation — Phase 00

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

**Conditional decision:** PORTAL is suitable as a candidate primary source for replay and quality-aware detector analytics. Do not replace PeMS or claim a final station bottleneck/forecast product until mainline classification, volume units, topology and historical access are verified. PORTAL’s detector quality and location metadata provide tangible advantages; this 30-day single-direction sample cannot alone establish generalization, scale, or real-time freshness.

| Scope | Proposed coverage and dates | Estimated size and feasibility |
|---|---|---|
| Development | Existing I-205 north, Nov 1–30 2026, 72 observed detectors / 23 stations, five-minute | **Actual** 569,940 rows, 13.46 MB gzip. Use actual active-metadata coverage; verify ramp/mainline. |
| Final analytics | Candidate both directions I-5, I-205, I-84, I-405, US26, OR-217, Nov 2026, five-minute | Metadata lists **773 detector records, 266 station records**, including ramps and uncertain classes; upper-bound 773 × 8,652 = **6.69 million rows**. Scaled from existing JSON: roughly **0.16 GB gzip** or **1.5 GB JSON**, highly approximate and excludes metadata and outputs. Probes only confirm one timestamp, not complete month availability. |
| Scalability | Same candidate corridors over a year of five-minute data, only after availability/terms verified | Rough upper bound **81 million rows**, **~1.9 GB gzip / ~18 GB JSON**, extrapolated from one corridor; actual coverage, storage format and output sizes may differ substantially. API capacity, historical access, quota, and storage need separate validation. |

20-second acquisition is not yet established: same-date and explicit five-minute timestamp requests returned empty arrays. Do not assume an empty response means no underlying data; endpoint semantics, source retention and authorization remain unresolved. 2017 I-205 north one-timestamp 5-minute probe returned 55 rows; one instant does not establish historical continuity. Twelve current highway-direction probes returned nonempty responses, recorded in `reports/phase00/results/api-probes.json`.

Obtain access/redistribution terms from the provider; no explicit applicable license or permission to redistribute the source was verified. Avoid committing raw data. Before bulk acquisition confirm remaining storage, date ranges, rate limits, detector classification and route coverage. The current C: free space was approximately 2.2 GB during investigation, inadequate for an uncompressed year-scale estimate.

---

## Phase 00B update — 1 December 2026

The current recommendation and specific three-corridor scope supersede the preliminary scope above: [Phase 00B decision](phase00-decision.md). Current metadata has 272 detector records and 91 station IDs for I-5 north, I-205 north and I-84 east, but neither station IDs nor map categories establish a verified mainline detector list. Obtain source-qualified mappings, terms, volume semantics or adopt the documented detector-level speed-only workaround before acquisition.
