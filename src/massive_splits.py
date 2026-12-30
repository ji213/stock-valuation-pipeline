"""Download stock splits from Massive and save them to the landing volume."""

import json
import os
from datetime import date, datetime, timezone

from src.massive_api import DownloadError, get_with_retries

SOURCE = "massive"
URL = "https://api.massive.com/stocks/v1/splits"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/stock_splits"
PAGE_SIZE = 5000  # the API maximum; the default is 100
MAX_PAGES = 50  # stops a next_url loop that never ends


def download_splits(api_key: str, window_start: date | None) -> dict:
    """Save every page of splits unchanged, then one metadata file.

    window_start limits the download to splits executing on or after that date.
    None downloads all of them. There is no end date, so announced splits are
    included. Raises DownloadError if any page is bad or nothing comes back.
    """
    downloaded_at = datetime.now(timezone.utc)
    stamp = downloaded_at.strftime("%Y%m%dT%H%M%SZ")
    folder = f"{LANDING_ROOT}/source={SOURCE}/download_date={downloaded_at.date().isoformat()}"

    url = URL
    params = {"limit": PAGE_SIZE, "sort": "execution_date.asc"}
    if window_start:
        params["execution_date.gte"] = window_start.isoformat()

    files: list[str] = []
    source_urls: list[str] = []
    row_count = 0

    while url:
        page = len(files) + 1
        if page > MAX_PAGES:
            raise DownloadError(f"More than {MAX_PAGES} pages")

        response = get_with_retries(url, api_key, params, label=f"splits page {page}")
        try:
            body = response.json()
        except ValueError:
            raise DownloadError(f"Page {page} was not valid JSON", response.status_code)
        if body.get("status") != "OK":
            raise DownloadError(f"Unexpected status: {body.get('status')}", response.status_code)

        os.makedirs(folder, exist_ok=True)
        name = f"{stamp}_page{page:03d}.json"
        with open(f"{folder}/{name}", "wb") as f:
            f.write(response.content)

        files.append(name)
        source_urls.append(response.url)
        row_count += len(body.get("results") or [])
        print(f"Page {page}: {row_count} rows so far")

        url = body.get("next_url")
        params = None  # next_url already carries the query

    if row_count == 0:  # unlike prices, an empty result is never expected
        raise DownloadError("No splits returned", response.status_code)

    # Metadata is written last, so its presence means every page was saved
    metadata = {
        "source": SOURCE,
        "source_urls": source_urls,
        "downloaded_at": downloaded_at.isoformat(),
        "window_start": window_start.isoformat() if window_start else None,
        "files": files,
        "result_count": row_count,
    }
    with open(f"{folder}/{stamp}.meta.json", "w") as f:
        json.dump(metadata, f, indent=2)

    return {
        "http_status": response.status_code,
        "rows": row_count,
        "pages": len(files),
        "downloaded_at": downloaded_at,
    }
