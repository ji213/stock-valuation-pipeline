"""Download one day of prices from Massive and save it to the landing volume.

Shared by the nightly and backfill ingest notebooks. It gets the API key as an
argument, so it never reads secrets itself.
"""

import json
import os
from datetime import date, datetime, timezone

from src.massive_api import DownloadError, get_with_retries

SOURCE = "massive"
BASE_URL = "https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/daily_prices"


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
    response = get_with_retries(
        f"{BASE_URL}/{trading_date.isoformat()}",
        api_key,
        {"adjusted": "false"},
        label=str(trading_date),
    )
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
