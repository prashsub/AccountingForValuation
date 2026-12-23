"""US cash session dates. Supports end-of-session observations, never intraday."""

from datetime import timedelta

CLOSED = {
    2025: "0101 0109 0120 0217 0418 0526 0619 0704 0901 1127 1225".split(),
    2026: "0101 0119 0216 0403 0525 0619 0703 0907 1126 1225".split(),
    2027: "0101 0118 0215 0326 0531 0618 0705 0906 1125 1224".split(),
}


def last_session(day):
    while day.year in CLOSED:
        if day.weekday() < 5 and day.strftime("%m%d") not in CLOSED[day.year]:
            return day
        day -= timedelta(days=1)
    raise ValueError("verify exchange holidays outside 2025–27")
