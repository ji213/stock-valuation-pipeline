"""Date helpers shared by the notebooks."""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo


def today_new_york() -> date:
    return datetime.now(ZoneInfo("America/New_York")).date()


def read_date_range(start_text: str, end_text: str) -> tuple[date, date]:
    """Both dates are required and the range must be in the past."""
    if not start_text or not end_text:
        raise ValueError("Set both start_date and end_date (YYYY-MM-DD)")

    start = date.fromisoformat(start_text)
    end = date.fromisoformat(end_text)
    yesterday = today_new_york() - timedelta(days=1)

    if start > end:
        raise ValueError("start_date is after end_date")
    if end > yesterday:
        raise ValueError(f"end_date can be {yesterday} at the latest")
    return start, end


def weekdays_between(start: date, end: date) -> list[date]:
    days = (start + timedelta(days=i) for i in range((end - start).days + 1))
    return [day for day in days if day.weekday() < 5]  # Monday is 0
