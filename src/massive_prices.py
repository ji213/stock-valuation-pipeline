"""Download one day of prices from Massive and save it to the landing volume.

Shared by the nightly and backfill ingest notebooks. It gets the API key as an
argument, so it never reads secrets itself.
"""

import json
import os
import time
from datetime import date, datetime, timezone

import requests

SOURCE = "massive"
BASE_URL = "https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/daily_prices"

SECONDS_BETWEEN_CALLS = 13  # free plan allows 5 calls a minute
MAX_ATTEMPTS = 5
MAX_WAIT_SECONDS = 300

_last_call_at: float | None = None


class DownloadError(Exception):
    def __init__(self, message: str, http_status: int | None = None) -> None:
        super().__init__(message)
        self.http_status = http_status


def _wait_for_turn() -> None:
    """Keep calls far enough apart that we rarely hit the rate limit."""
    global _last_call_at
    if _last_call_at is not None:
        remaining = SECONDS_BETWEEN_CALLS - (time.monotonic() - _last_call_at)
        if remaining > 0:
            time.sleep(remaining)
    _last_call_at = time.monotonic()


def _retry_delay(response: "requests.Response | None", attempt: int) -> int:
    """Use the server's Retry-After if it sends one, else wait longer each time."""
    header = response.headers.get("Retry-After") if response is not None else None
    if header and header.isdigit():
        return min(int(header), MAX_WAIT_SECONDS)
    return min(60 * attempt, MAX_WAIT_SECONDS)


def request_day(trading_date: date, api_key: str) -> "requests.Response":
    """Call the API, retrying only problems that waiting can fix."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        _wait_for_turn()
        response = None
        try:
            response = requests.get(
                f"{BASE_URL}/{trading_date.isoformat()}",
                params={"adjusted": "false"},
                headers={"Authorization": f"Bearer {api_key}"},
                timeout=60,
            )
        except requests.RequestException as error:  # timeout, dropped connection
            problem = type(error).__name__
        else:
            if response.status_code == 200:
                return response
            problem = f"HTTP {response.status_code}"
            if response.status_code != 429 and response.status_code < 500:
                raise DownloadError(f"{problem} (not retried)", response.status_code)

        if attempt < MAX_ATTEMPTS:
            delay = _retry_delay(response, attempt)
            print(f"{trading_date}: {problem}, attempt {attempt}. Waiting {delay}s.")
            time.sleep(delay)

    status = response.status_code if response is not None else None
    raise DownloadError(f"{problem} after {MAX_ATTEMPTS} attempts", status)


def landing_folder(trading_date: date) -> str:
    return f"{LANDING_ROOT}/source={SOURCE}/trading_date={trading_date.isoformat()}"


def has_complete_download(trading_date: date) -> bool:
    """True if a .json and its .meta.json are both already in landing."""
    folder = landing_folder(trading_date)
    if not os.path.isdir(folder):
        return False
    names = set(os.listdir(folder))
    return any(
        name.endswith(".meta.json") and f"{name.removesuffix('.meta.json')}.json" in names
        for name in names
    )


def download_day(trading_date: date, api_key: str) -> dict:
    """Download one date and save it unchanged.

    Returns status "success", or "skipped" when the market had no prices.
    Raises DownloadError if the download or the response is bad.
    """
    response = request_day(trading_date, api_key)
    downloaded_at = datetime.now(timezone.utc)

    try:
        body = response.json()
    except ValueError:
        raise DownloadError("Response was not valid JSON", response.status_code)

    if body.get("status") != "OK":
        raise DownloadError(f"Unexpected status: {body.get('status')}", response.status_code)

    result_count = body.get("resultsCount", 0)
    result = {
        "status": "skipped",
        "http_status": response.status_code,
        "rows": result_count,
        "downloaded_at": downloaded_at,
    }
    if result_count == 0:  # holiday or weekend: save nothing
        return result

    if body.get("adjusted") is not False:
        raise DownloadError("Expected unadjusted prices", response.status_code)

    folder = landing_folder(trading_date)
    stamp = downloaded_at.strftime("%Y%m%dT%H%M%SZ")
    os.makedirs(folder, exist_ok=True)

    with open(f"{folder}/{stamp}.json", "wb") as f:
        f.write(response.content)

    # Metadata is written last, so its presence means the download is complete
    metadata = {
        "source": SOURCE,
        "source_url": response.url,
        "downloaded_at": downloaded_at.isoformat(),
        "trading_date": trading_date.isoformat(),
        "result_count": result_count,
    }
    with open(f"{folder}/{stamp}.meta.json", "w") as f:
        json.dump(metadata, f, indent=2)

    result["status"] = "success"
    return result
