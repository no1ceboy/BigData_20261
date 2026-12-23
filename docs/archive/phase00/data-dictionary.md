# PORTAL API data dictionary — Phase 00

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

Source: [PORTAL freeway API](https://adus.github.io/portal-documentation/documents/freewaydata/), [PORTAL download definitions](https://adus.github.io/portal-documentation/documents/downloads/), [PORTAL definitions](https://adus.github.io/portal-documentation/documents/definitions/) and [historical aggregation dictionary](https://new.portal.its.pdx.edu/static/files/fhwa/Freeway%20Data%20Documentation.pdf). The latter describes a different historical release and cannot independently establish every current API semantic.

| Field | Observed type | Meaning and limitation |
|---|---|---|
| id | integer | API row identifier; uniqueness observed in this dataset, stability not guaranteed. |
| starttime | ISO timestamp with -07:00 or -08:00 | Interval start; compare instants using UTC and use America/Los_Angeles for local-day analysis. |
| resolution | string | `00:05:00` in this sample. |
| detector_id | integer | Detector/lane identifier, not station ID; join detector metadata on `detectorid`. |
| volume | integer | Detector traffic volume; likely interval count, but current downloads documentation says per hour while PORTAL's definitions and older dictionary describe interval counts. Unit/normalization is **unresolved**. |
| speed | float/null | Average detector speed in mph; source defines station-page speed as volume weighted. Null occurs with zero volume here; null does not automatically imply detector failure. |
| occupancy | float/null | Percentage of time detector is occupied, 0–100; divide by 100 only when converting to a fractional contract. |
| countreadings | integer | Number of source readings used. Historical documentation expects 15 × 20 seconds per five-minute interval; confirm current feed and sensor type before making this a universal quality rule. |
| vmt, vht, delay, traveltime | numeric/null | Derived distance, travel time and delay metrics; consult source documentation; negative delay occurs and should not automatically be deemed invalid. |

Example: `{"starttime":"2026-11-24T00:00:00-08:00","detector_id":100919,"volume":8,"speed":63.38,"occupancy":0.92,"countreadings":13,"resolution":"00:05:00"}`. Detector metadata gives `stationid`, `highwayid`, lane and active dates; station metadata gives station description, milepost and geometry. The geometry coordinates look projected, but their CRS is not confirmed; do not label them longitude/latitude. Metadata labels contain ramp-like descriptions, therefore mainline must not be inferred from highway ID alone.

---

## Phase 00B update — 1 December 2026

Use [Phase 00B decision](phase00-decision.md) for the current classification, spatial and source evidence. Numeric station ID alone is ambiguous across PORTAL map namespaces; its map response explicitly declares EPSG:4326, while the separate stationmetadata projected geometry is still not declared. Unresolved volume units must be preserved as raw rather than interpreted as counts.
