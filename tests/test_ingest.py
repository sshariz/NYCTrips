from datetime import datetime

from nyctrips.ingest import month_range, needs_load, plan_landing, shift_month, source_url


def test_month_range_crosses_year():
    assert month_range("2024-11", "2025-02") == ["2024-11", "2024-12", "2025-01", "2025-02"]


def test_shift_month_wraps_years():
    assert shift_month("2025-01", -1) == "2024-12"
    assert shift_month("2024-12", 1) == "2025-01"


def test_source_url():
    assert source_url("fhvhv", "2025-01") == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2025-01.parquet")


def test_plan_landing():
    assert plan_landing(None, None, None) == "unpublished"
    assert plan_landing(100, None, None) == "download"
    assert plan_landing(100, 50, 100) == "download"   # file on disk differs from remote
    assert plan_landing(100, 100, None) == "adopt"    # present but never logged
    assert plan_landing(100, 100, 100) == "skip"


def test_needs_load():
    t1, t2 = datetime(2026, 1, 1), datetime(2026, 1, 2)
    assert not needs_load(None, None)
    assert needs_load(t1, None)
    assert needs_load(t2, t1)      # re-landed after the last load
    assert not needs_load(t1, t2)