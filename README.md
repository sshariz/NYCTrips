
# NYC For-Hire Ride Market Analysis: Lyft vs Uber vs Taxi

NYC Taxi and Rideshare Trip Analysis with Databricks and Spark. 

An end-to-end data engineering project on NYC TLC trip data, built on Databricks and Spark. It compares how riders split across Lyft, Uber, and taxis, and how that market responded to congestion pricing.

> Independent portfolio project. Not affiliated with Lyft, Uber, or the NYC TLC.

## Why this project

Each ride-hailing operator can see its own trips but not its competitors'. The public TLC dataset is one of the few places where the whole NYC market can be compared side by side. The questions below are chosen around that angle: **comparing Lyft with Uber, and with taxis.**

## Scope

### Data sources
| Dataset | Included | Notes |
|---|---|---|
| Yellow taxi trips | Yes | Monthly Parquet files from TLC |
| Green taxi trips | Yes | Small volume, mostly outer boroughs |
| High Volume FHV (HVFHV) | Yes | Uber, Lyft, and others. Largest dataset (~375-513 MB/month) |
| Taxi Zone Lookup | Yes | Zone, borough, and service-zone reference data |
| FHV (traditional) | No | Limited fields (little beyond pickup time, zone, base), adds volume without analytical value for these questions |

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

### Time range
- **Tier 1 (current scope):** January 2024 through the latest published month (September 2026 at time of writing). Roughly 15-20 GB of Parquet, estimated from sampled file sizes.
- **Automated ingestion:** the pipeline discovers and loads newly published months (October 2026 onward) without manual downloads. TLC publishes monthly, typically with a two-month delay.
- **Tier 2 (stretch, not committed):** extend back to 2019 if platform quotas allow.

## Questions this project answers

### 1. Market share: Lyft vs Uber vs taxis
- Where and when does Lyft over-index or under-index against Uber (by pickup zone, borough, hour of day, day type)?
- How has the split between yellow taxis and ride-hailing shifted by zone and hour over time?
- Draft metric: share of trips among in-scope for-hire trips, per operator. Operators are identified by the HVFHV license number (Lyft = HV0005, Uber = HV0003), with yellow and green as separate groups.

### 2. Congestion pricing impact
- What changed in trip volume, fares, and tip rates for trips affected by the Central Business District (CBD) congestion fee, starting January 2025?
- How does the impact differ across Lyft, Uber, and taxis?
- Design: before/after comparison using year-over-year same-month comparisons (to remove seasonality), with trips entirely outside the CBD as a control group. Tier 1 gives 12 months before and 21 months after.
- Assumption to finalize: the CBD is defined from the Taxi Zone Lookup (Manhattan zones south of 60th Street). TLC does not flag this directly.
- Limitation: this is an observational comparison, not proof of causation.

### 3. Airport trips
- Trip volume, average fare, distance, and duration by airport (JFK, LaGuardia, Newark) and direction (to vs from).
- Operator share at airports: Lyft vs Uber vs taxis.
- Time-of-day patterns, and the effect of airport fees.

## What the data can and cannot do

**Can answer:** trip counts, pickup and drop-off zones, timestamps, fares, tips, fees (including congestion and airport fees), driver pay (HVFHV only), shared-ride flags, and operator identity for HVFHV trips.

**Cannot answer:** rider or driver identity (no retention or driver-utilization analysis), ride product tier (standard vs XL vs premium), surge pricing, cancellations, driver idle time, or true company margin.

*Column-level availability is confirmed against TLC data dictionaries and will be re-verified during Bronze-layer profiling.*

## Out of scope
- Take-rate / profitability analysis (considered, deferred to keep depth on the three questions above)
- Traditional FHV data
- History before 2024 (Tier 2 stretch)
- Streaming or real-time processing
- Forecasting / ML models

## Data quality and trust
- TLC states it does not guarantee the accuracy of this data, which is provided by licensed technology providers and bases.
- Expected issues: schema changes over time (for example the `cbd_congestion_fee` column added from 2025), invalid timestamps, negative or extreme fares, and differences between taxi and HVFHV field sets.
- **Reconciliation goal:** pipeline trip counts will be checked against TLC's officially published totals (for example the February 2026 FHV License Review reports 22,108,438 high-volume trips for December 2025: https://www.nyc.gov/assets/tlc/downloads/pdf/license-pause-report-2026-02.pdf).

## Platform and architecture (confirmed so far)
- **Databricks Free Edition** (serverless compute, quota-limited), Apache Spark, Delta Lake, Unity Catalog.
- **Medallion architecture:** raw files in a Unity Catalog Volume, then Bronze, Silver, and Gold Delta tables.
- Ingestion is fully automated from the TLC CDN into a Unity Catalog Volume (no local downloads).
- Tooling, orchestration, testing, and CI/CD choices: *to be defined in the next phase.*

## Feasibility checks completed
- [x] Databricks Free Edition serverless notebook can reach the TLC CDN
- [x] Schema and Volume created; file write to Volume works
- [x] One Yellow file (Jan 2025, ~59 MB) streamed into the Volume with a size integrity check
- [x] Spark read the file: 3,475,226 rows, expected schema including `cbd_congestion_fee`
- [x] File sizes sampled across trip types and years to plan quota use

## Approach
Develop and validate every stage on a single month first (January 2025), then backfill the remaining months in controlled batches to respect Free Edition quotas.

## Engineering goals
- Idempotent, incremental ingestion of newly published months
- Schema evolution handling across years and trip types
- Documented data quality rules, with counts of rejected records
- Reconciliation against official TLC totals
- Tests, and reproducible deployment

## Status
- [x] Feasibility
- [x] Scope definition
- [ ] Workflow and tooling decisions
- [ ] Ingestion
- [ ] Bronze / Silver / Gold
- [ ] Analysis and write-up

simple status check