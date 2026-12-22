"""Project constants shared by the ingestion, Bronze, and Silver code."""

# --- Platform ---------------------------------------------------------------
CATALOG = "workspace"
RAW_VOLUME = "/Volumes/workspace/nyc_taxi/raw"
START_MONTH = "2024-01"
DATASETS = ("yellow", "green", "fhvhv")
LOG_TABLE = f"{CATALOG}.bronze.ingestion_log"

# --- Bronze tables ----------------------------------------------------------
BRONZE_TABLES = {ds: f"{CATALOG}.bronze.{ds}_trips" for ds in DATASETS}
BRONZE_ZONES = f"{CATALOG}.bronze.taxi_zones"

# --- Silver tables ----------------------------------------------------------
SILVER_TRIPS = f"{CATALOG}.silver.airport_trips"
SILVER_QUARANTINE = f"{CATALOG}.silver.airport_trips_quarantine"  # same columns + reject_reasons
SILVER_ZONES = f"{CATALOG}.silver.taxi_zones"

# --- Silver business rules --------------------------------------------------
# Airport trips are identified by zone ID, never by the airport_fee column
# (HVFHV charges it on pickup and drop-off, Yellow on pickup only, Green has none).
AIRPORT_ZONES = {1: "EWR", 132: "JFK", 138: "LGA"}
PLACEHOLDER_ZONES = (264, 265)  # 264 = Unknown, 265 = Outside of NYC (not real locations)

# License numbers from the TLC HVFHV data dictionary. Anything else becomes "Other HVFHV".
HVFHV_OPERATORS = {"HV0002": "Juno", "HV0003": "Uber", "HV0004": "Via", "HV0005": "Lyft"}

MAX_MPH = 100                 # chosen from the Jan 2025 speed profile: only ~10 airport rows sit between 80 and 100 mph
MAX_DURATION_MIN = 24 * 60    # a trip longer than 24 hours is treated as a timestamp error

# Components summed into total_excl_tip. The same definition is used for every dataset,
# so we never depend on Yellow/Green's total_amount (which HVFHV doesn't have).
MONEY_COMPONENTS = [
    "fare_base", "tolls", "airport_fee", "congestion_surcharge", "cbd_congestion_fee", "other_charges",
]

# Canonical Silver schema: (column, Spark type), in output order.
# Casts never narrow a type (long stays bigint), so a cast can't fail on a bad value.
SILVER_COLUMNS = [
    # Lineage: where each row came from and when it was built
    ("source_dataset", "string"),          # yellow | green | fhvhv
    ("source_month", "string"),            # month of the Bronze file, 'YYYY-MM'
    ("silver_loaded_at", "timestamp"),
    # Who
    ("operator", "string"),                # Uber | Lyft | Juno | Via | Yellow taxi | Green taxi | Other HVFHV
    # When and where
    ("pickup_ts", "timestamp_ntz"),
    ("dropoff_ts", "timestamp_ntz"),
    ("request_ts", "timestamp_ntz"),       # HVFHV only
    ("on_scene_ts", "timestamp_ntz"),      # HVFHV only; Lyft leaves it null (~99.7%)
    ("pickup_zone_id", "int"),
    ("dropoff_zone_id", "int"),
    ("pickup_airport", "string"),          # EWR | JFK | LGA | null
    ("dropoff_airport", "string"),
    ("direction", "string"),               # to_airport | from_airport | airport_to_airport
    # Trip
    ("distance_mi", "double"),
    ("duration_min", "double"),            # computed from the timestamps for all datasets
    ("passenger_count", "bigint"),         # taxi only
    # Money
    ("fare_base", "double"),               # taxi meter fare / HVFHV base_passenger_fare (not like-for-like)
    ("tolls", "double"),
    ("airport_fee", "double"),             # null for Green (no such column)
    ("congestion_surcharge", "double"),
    ("cbd_congestion_fee", "double"),      # null before 2025 (the fee did not exist)
    ("other_charges", "double"),           # remaining taxes and surcharges (see mappers)
    ("tip", "double"),
    ("driver_pay", "double"),              # HVFHV only
    ("total_excl_tip", "double"),
    # Taxi only
    ("payment_type", "bigint"),
    ("rate_code", "bigint"),               # 99 (unknown) becomes null
    # HVFHV only
    ("dispatching_base_num", "string"),
    ("originating_base_num", "string"),    # Lyft leaves it null (~99.7%)
    ("shared_request_flag", "string"),
    ("shared_match_flag", "string"),
    # Flags: rows are kept and marked, not removed
    ("is_flex_fare", "boolean"),
    ("has_placeholder_zone", "boolean"),
    ("zero_distance", "boolean"),
    ("tip_comparable", "boolean"),         # HVFHV always; taxis only when paid by credit card
]