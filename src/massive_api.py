"""Call the Massive API with rate limiting and retries. Shared by all feeds."""

import time

import requests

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


def get_with_retries(
    url: str, api_key: str, params: dict | None, label: str
) -> "requests.Response":
    """Call the API, retrying only problems that waiting can fix.

    label names the request in retry messages.
    """
    for attempt in range(1, MAX_ATTEMPTS + 1):
        _wait_for_turn()
        response = None
        try:
            response = requests.get(
                url,
                params=params,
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
            print(f"{label}: {problem}, attempt {attempt}. Waiting {delay}s.")
            time.sleep(delay)

    status = response.status_code if response is not None else None
    raise DownloadError(f"{problem} after {MAX_ATTEMPTS} attempts", status)
