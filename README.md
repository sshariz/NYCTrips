# Project: NYC Ride-Share Analysis

<details><summary><strong>ToDo</strong></summary>
* clean the README and add more detail
* combine all EDA into one, separate away medallion
  
LATER
* clean and revise the python scripts 
 To-Do: Engineering goals
 - Idempotent, incremental ingestion of newly published months
 - Schema evolution handling across years and trip types
 - Documented data quality rules, with counts of rejected records
 - Reconciliation against official TLC totals
 - Tests, and reproducible deployment
</details> 



Analyzing trips (rideshare + taxi) at major NYC airports. This project is aimed at comparing ride-hailing operators in NYC and determining market-share and patterns observed. 

* An end-to-end data engineering project on NYC TLC trip data, built on Databricks and Spark. It compares how riders split across Lyft, Uber, and taxis, and how that market responded to congestion pricing.

focus areas:
* Airport Trips
* Market Share: Lyft v. Uber v. Taxis
* Congestion Pricing Impact



***


# Dataset

## [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
The New York City Taxi and Limousine Commission (TLC), created in 1971, is the agency responsible
for licensing and regulating New York City's medallion (yellow) taxis, street hail livery (green) taxis,
for-hire vehicles (FHVs), commuter vans, and paratransit vehicles. The TLC collects trip record
information for each taxi and for-hire vehicle trip completed by our licensed drivers and vehicles.

| Dataset | Included | Notes |
|---|---|---|
| Yellow taxi trips | Yes | |
| Green taxi trips | Yes |  |
| High Volume FHV (HVFHV) | Yes | Uber, Lyft, and others. Largest dataset (~375-513 MB/month) |
| Taxi Zone Lookup | Yes | Zone, borough, and service-zone reference data |
| FHV (traditional) | No | Limited fields |


### Move to Project Scope


<details><summary><h4>Project Questions<h4></summary>

### 1. Market share: Lyft vs Uber vs taxis
- Where and when does Lyft over-index or under-index against Uber (by pickup zone, borough, hour of day, day type)?
- How has the split between yellow taxis and ride-hailing shifted by zone and hour over time?

### 2. Congestion pricing impact
- What changed in trip volume, fares, and tip rates for trips affected by the Central Business District (CBD) congestion fee, starting January 2025?
- How does the impact differ across Lyft, Uber, and taxis?

### 3. Airport trips
- Trip volume, average fare, distance, and duration by airport (JFK, LaGuardia, Newark) and direction (to vs from).
- Operator share at airports: Lyft vs Uber vs taxis.
- Time-of-day patterns, and the effect of airport fees.

Rules:
* Only interested in trips to and from and airport
* want to analyze market share, patterns, and congestion pricing from these rides
</details>

#### What the data can and cannot do

* **Can answer:** trip counts, pickup and drop-off zones, timestamps, fares, tips, fees (including congestion and airport fees), driver pay (HVFHV only), shared-ride flags, and operator identity for HVFHV trips.

* **Cannot answer:** rider or driver id's (no retention or driver-utilization analysis), ride product tier (standard vs XL vs premium), surge pricing, cancellations, driver idle time, or company margin.

    
#### Time range
- **Tier 1 (current scope):** January 2024 through the latest published month (September 2026 at time of writing). Roughly 15-20 GB of Parquet, estimated from sampled file sizes.
- **Automated ingestion:** the pipeline discovers and loads newly published months (October 2026 onward) without manual downloads. TLC publishes monthly, typically with a two-month delay.
- **Tier 2 (stretch, not committed):** extend back to 2019 if platform quotas allow.


***




