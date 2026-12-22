"""Discovery and landing of raw TLC files into a Unity Catalog Volume (no Spark dependency)."""
import os
import shutil
import time
import urllib.error
import urllib.request
from datetime import date

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_URL = f"{BASE_URL}/misc/taxi_zone_lookup.csv"
NOT_PUBLISHED_CODES = (403, 404)  # CloudFront answers 403 for files that don't exist
GRACE_MONTHS = 4                  # TLC lags ~2 months; a gap older than this is an error


def current_month(today: date | None = None) -> str:
    today = today or date.today()
    return f"{today.year:04d}-{today.month:02d}"


def month_range(start: str, end: str) -> list[str]:
    """Inclusive list of 'YYYY-MM' strings from start to end."""
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    months = []
    while (y, m) <= (ey, em):
        months.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def shift_month(month: str, delta: int) -> str:
    """Move a 'YYYY-MM' string forward or backward by delta months."""
    y, m = map(int, month.split("-"))
    idx = y * 12 + (m - 1) + delta
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"

def month_bounds(month: str) -> tuple[str, str]:
    """Return ('YYYY-MM-01', first day of the next month) for a 'YYYY-MM' string; end is exclusive."""
    return f"{month}-01", f"{shift_month(month, 1)}-01"

def source_url(dataset: str, month: str) -> str:
    return f"{BASE_URL}/trip-data/{dataset}_tripdata_{month}.parquet"


def raw_path(vol: str, dataset: str, month: str) -> str:
    return f"{vol}/{dataset}/{dataset}_tripdata_{month}.parquet"


def plan_landing(remote_bytes: int | None, local_bytes: int | None, logged_bytes: int | None) -> str:
    """Decide the action for one file: unpublished, skip, adopt (file present but unlogged), or download."""
    if remote_bytes is None:
        return "unpublished"
    if local_bytes == remote_bytes:
        return "skip" if logged_bytes == remote_bytes else "adopt"
    return "download"


def needs_load(landed_ts, loaded_ts) -> bool:
    """A month needs loading if it has landed and was never loaded, or was re-landed after its last load."""
    return landed_ts is not None and (loaded_ts is None or loaded_ts < landed_ts)


def _request(url: str, method: str, timeout: int, retries: int = 3):
    """Open a URL, retrying transient network errors but not HTTP status errors."""
    for attempt in range(1, retries + 1):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=timeout)
        except urllib.error.HTTPError:
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == retries:
                raise
            time.sleep(2 ** attempt)


def probe(url: str) -> int | None:
    """Return the remote file size in bytes, or None if the file isn't published."""
    try:
        with _request(url, "HEAD", timeout=15) as r:
            return int(r.headers["Content-Length"])
    except urllib.error.HTTPError as e:
        if e.code in NOT_PUBLISHED_CODES:
            return None
        raise


def download(url: str, dest: str, expected_bytes: int) -> int:
    """Stream url to dest via a .part file, verify the size, then move into place. Never leaves a partial file at dest."""
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    try:
        with _request(url, "GET", timeout=60) as r, open(tmp, "wb") as f:
            shutil.copyfileobj(r, f, length=1024 * 1024)
        written = os.path.getsize(tmp)
        if written != expected_bytes:
            raise IOError(f"size mismatch: expected {expected_bytes}, got {written}")
        shutil.move(tmp, dest)
        return written
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def land_all(vol, datasets, months, logged_bytes, log, max_downloads, this_month) -> list[dict]:
    """Probe every dataset/month; download new or changed files; log what happened. Returns a per-file summary."""
    summary, downloads = [], 0
    overdue_before = shift_month(this_month, -GRACE_MONTHS)
    for month in months:
        for ds in datasets:
            url, dest = source_url(ds, month), raw_path(vol, ds, month)
            try:
                remote = probe(url)
                if remote is None and month <= overdue_before:
                    raise FileNotFoundError(f"not published, but expected by now: {url}")
                local = os.path.getsize(dest) if os.path.exists(dest) else None
                action = plan_landing(remote, local, logged_bytes.get((ds, month)))
                if action == "download":
                    if downloads >= max_downloads:
                        action = "deferred"
                    else:
                        download(url, dest, remote)
                        downloads += 1
                if action in ("download", "adopt"):
                    log("landed", ds, month, remote, None, action)
            except Exception as e:
                action = "error"
                log("error", ds, month, None, None, f"landing: {e}"[:500])
            summary.append({"dataset": ds, "month": month, "action": action})
    return summary


def land_zones(vol: str) -> str:
    """Download the taxi zone lookup if it isn't in the Volume yet."""
    dest = f"{vol}/zones/taxi_zone_lookup.csv"
    if os.path.exists(dest):
        return "skip"
    size = probe(ZONES_URL)
    if size is None:
        raise FileNotFoundError(ZONES_URL)
    download(ZONES_URL, dest, size)
    return "download"