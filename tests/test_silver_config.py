from nyctrips.config import AIRPORT_ZONES, MONEY_COMPONENTS, PLACEHOLDER_ZONES, SILVER_COLUMNS
from nyctrips.ingest import month_bounds

NAMES = [name for name, _ in SILVER_COLUMNS]


def test_column_names_are_unique():
    assert len(NAMES) == len(set(NAMES))


def test_lineage_columns_present():
    assert {"source_dataset", "source_month", "silver_loaded_at"} <= set(NAMES)


def test_money_components_are_silver_columns():
    assert set(MONEY_COMPONENTS) <= set(NAMES)


def test_airport_and_placeholder_zones_do_not_overlap():
    assert not set(AIRPORT_ZONES) & set(PLACEHOLDER_ZONES)


def test_month_bounds():
    assert month_bounds("2025-01") == ("2025-01-01", "2025-02-01")
    assert month_bounds("2024-12") == ("2024-12-01", "2025-01-01")