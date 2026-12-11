"""NYSE trading days and 1 pm early closes, computed from the standing rules. Standard library only.

Full holidays: New Year's Day, Martin Luther King Jr. Day (3rd Monday of January), Washington's Birthday (3rd Monday
of February), Good Friday, Memorial Day (last Monday of May), Juneteenth (June 19, from 2022), Independence Day,
Labor Day (1st Monday of September), Thanksgiving (4th Thursday of November) and Christmas. A fixed-date holiday on a
Saturday is observed the Friday before and on a Sunday the Monday after, except New Year's Day on a Saturday, which
is not observed at all (December 31 trades).

Early closes (13:00 ET): the day after Thanksgiving, and July 3 and December 24 when they fall Monday to Thursday.

Unscheduled closures (days of mourning, weather) cannot be derived. They are listed in ``SPECIAL_CLOSURES``; add new
ones when the exchange announces them. The rules are checked from 2006 onwards.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Dict, Optional, Tuple
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
OPEN_ET = time(9, 30)
CLOSE_ET = time(16, 0)
EARLY_CLOSE_ET = time(13, 0)
RULES_VALID_FROM = 2006
JUNETEENTH_FROM = 2022

SPECIAL_CLOSURES: Dict[date, str] = {
    date(2007, 1, 2): 'National Day of Mourning (President Ford)',
    date(2012, 10, 29): 'Hurricane Sandy',
    date(2012, 10, 30): 'Hurricane Sandy',
    date(2018, 12, 5): 'National Day of Mourning (President G. H. W. Bush)',
    date(2025, 1, 9): 'National Day of Mourning (President Carter)',
}


def _check_year(year: int) -> None:
    if year < RULES_VALID_FROM:
        raise ValueError(f'{year}: the NYSE rules here are checked from {RULES_VALID_FROM} only')


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """The n-th ``weekday`` (Monday = 0) of the month; n = -1 for the last one."""
    if n > 0:
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    last = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def easter_sunday(year: int) -> date:
    """Gregorian Easter (the anonymous Gregorian algorithm)."""
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month, day = divmod(h + l - 7 * m + 114, 31)
    return date(year, month, day + 1)


def _observed(d: date) -> date:
    if d.weekday() == 5:
        return d - timedelta(days=1)
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


@lru_cache(maxsize=None)
def _holidays(year: int) -> Tuple[Tuple[date, str], ...]:
    _check_year(year)
    out: Dict[date, str] = {}
    ny = date(year, 1, 1)
    if ny.weekday() == 6:
        out[ny + timedelta(days=1)] = "New Year's Day (observed)"
    elif ny.weekday() < 5:
        out[ny] = "New Year's Day"
    out[_nth_weekday(year, 1, 0, 3)] = 'Martin Luther King Jr. Day'
    out[_nth_weekday(year, 2, 0, 3)] = "Washington's Birthday"
    out[easter_sunday(year) - timedelta(days=2)] = 'Good Friday'
    out[_nth_weekday(year, 5, 0, -1)] = 'Memorial Day'
    if year >= JUNETEENTH_FROM:
        out[_observed(date(year, 6, 19))] = 'Juneteenth'
    out[_observed(date(year, 7, 4))] = 'Independence Day'
    out[_nth_weekday(year, 9, 0, 1)] = 'Labor Day'
    out[_nth_weekday(year, 11, 3, 4)] = 'Thanksgiving Day'
    out[_observed(date(year, 12, 25))] = 'Christmas Day'
    for d, name in SPECIAL_CLOSURES.items():
        if d.year == year:
            out[d] = name
    return tuple(sorted(out.items()))


def holidays(year: int) -> Dict[date, str]:
    """Full-day closures in ``year`` (weekdays only), including ``SPECIAL_CLOSURES``."""
    return dict(_holidays(year))


@lru_cache(maxsize=None)
def _early_closes(year: int) -> Tuple[date, ...]:
    _check_year(year)
    out = [_nth_weekday(year, 11, 3, 4) + timedelta(days=1)]
    for d in (date(year, 7, 3), date(year, 12, 24)):
        if d.weekday() <= 3:
            out.append(d)
    closed = holidays(year)
    return tuple(sorted(d for d in out if d not in closed))


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in holidays(d.year)


def is_early_close(d: date) -> bool:
    return d in _early_closes(d.year)


def session_bounds(d: date) -> Optional[Tuple[datetime, datetime]]:
    """(open, close) as timezone-aware New York datetimes, or None when the exchange is closed."""
    if not is_trading_day(d):
        return None
    close = EARLY_CLOSE_ET if is_early_close(d) else CLOSE_ET
    return datetime.combine(d, OPEN_ET, ET), datetime.combine(d, close, ET)


def effective_close(d: date) -> datetime:
    """The close to use for ``d``: 16:00 ET, 13:00 ET on an early close, and 16:00 ET on a closed date."""
    b = session_bounds(d)
    return b[1] if b is not None else datetime.combine(d, CLOSE_ET, ET)


def trading_days(start: date, end: date):
    """Every trading day in [start, end], oldest first."""
    d = start
    while d <= end:
        if is_trading_day(d):
            yield d
        d += timedelta(days=1)


def previous_trading_day(d: date) -> date:
    """The last trading day strictly before ``d``."""
    d -= timedelta(days=1)
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d
