"""Bounded one-worker transfer. No redirects, scheduled requests or persisted headers."""

import json
import os
import re
import time
from datetime import UTC, datetime
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import Request, build_opener

from .bundles import Direct, check
from .history import digest

DIRECTORY = "https://www.sec.gov/files/company_tickers_exchange.json"


def allowed(url):
    if url == DIRECTORY:
        return
    check(
        re.fullmatch(
            r"https://(?:data\.sec\.gov/(?:submissions/CIK[0-9]{10}(?:-submissions-[0-9]{3})?|api/xbrl/companyfacts/CIK[0-9]{10})\.json|www\.sec\.gov/(?:Archives/edgar/data/[0-9]+/[0-9]{18}/[A-Za-z0-9][A-Za-z0-9_.-]*|files/data/fails-deliver-data/cnsfails[0-9]{6}[ab]\.zip))",
            url,
        ),
        "unapproved destination",
    )


def fetch(url):
    allowed(url)
    agent = os.environ.get("SEC_USER_AGENT", "")
    check(re.fullmatch(r"[ -~]+ [^\s@]+@[^\s@]+\.[a-zA-Z]+", agent), "configure SEC_USER_AGENT")
    request = Request(url)
    request.add_unredirected_header("User-Agent", agent)
    try:
        with build_opener(Direct).open(request, timeout=45) as response:
            raw = response.read(64_000_001)
            check(
                0 < len(raw) <= 64_000_000 and not response.length and response.url == url,
                "incomplete response",
            )
            return response.status, raw, 0
    except HTTPError as error:
        delay = error.headers.get("Retry-After", "0")
        error.close()
        return error.code, b"", int(delay) if delay.isdigit() else 121
    except (OSError, ValueError):
        raise ValueError("transfer") from None


def audit_requests(rows):
    """Pair terminal events without inventing a response for an interrupted transfer."""
    attempts = []
    ceiling = 250
    stopped = False
    pending = None
    for row in rows:
        check(isinstance(row, dict) and not stopped, "invalid journal")
        number, cap = row.get("number"), row.get("limit")
        state, status, key = row.get("state"), row.get("status"), row.get("request")
        check(
            type(number) is int
            and type(cap) is int
            and 0 < number <= cap <= ceiling
            and isinstance(key, str)
            and re.fullmatch("[a-f0-9]{64}", key)
            and "status" in row,
            "invalid journal",
        )
        if state == "request":
            check(number == len(attempts) + 1 and status is None, "invalid request")
            ceiling = cap
            pending = number, key
            attempts.append((row, None))
        else:
            check(pending == (number, key) and cap == ceiling, "unmatched response")
            check(
                (state == "failed" and status is None)
                or (
                    state in ("response", "denied")
                    and type(status) is int
                    and (state == "denied" or status not in (401, 403, 429))
                ),
                "invalid response",
            )
            stopped = state == "denied"
            attempts[-1] = (attempts[-1][0], row)
            pending = None
    return attempts


class Budget:
    """Cumulative cap across restarts of a private acquisition workspace."""

    def __init__(self, root, limit, *, transport=fetch, sleep=time.sleep):
        check(type(limit) is int and 0 < limit <= 250, "cap")
        root.mkdir(parents=True, exist_ok=True)
        self.log = root / "requests.jsonl"
        self.transport, self.sleep = transport, sleep
        self.live = transport is fetch
        self.limit = limit
        self.calls = 0
        self.attempted = set()
        self.reserve = 0
        self.stopped = False
        self.unanswered = ()
        if self.log.exists():
            with self.log.open(encoding="ascii") as stream:
                history = audit_requests(json.loads(line) for line in stream)
            self.calls = len(history)
            self.unanswered = tuple(r["number"] for r, reply in history if reply is None)
            if history:
                last, reply = history[-1]
                self.limit = min(limit, last["limit"])
                self.stopped = reply is not None and reply["state"] == "denied"

    def record(self, url, state, status=None):
        with self.log.open("a", encoding="ascii") as f:
            print(
                json.dumps(
                    dict(
                        time=datetime.now(UTC).isoformat(),
                        request=digest(url),
                        state=state,
                        number=self.calls,
                        limit=self.limit,
                        status=status,
                    )
                ),
                file=f,
            )

    def __call__(self, url):
        allowed(url)
        check(url not in self.attempted, "transfer")
        self.attempted.add(url)
        for attempt in range(3):
            check(
                not self.stopped and self.calls < self.limit - self.reserve,
                "access stopped or cap reached",
            )
            self.calls += 1
            self.record(url, "request")
            self.sleep(1)
            try:
                status, raw, delay = self.transport(url)
            except (OSError, ValueError, HTTPException):
                self.record(url, "failed")
                raise ValueError("transfer") from None
            self.stopped = status in (401, 403, 429) or any(
                x in raw[:16384].lower()
                for x in (
                    b"undeclared automated tool",
                    b"request rate threshold exceeded",
                    b"access denied",
                )
            )
            self.record(url, "denied" if self.stopped else "response", status)
            check(not self.stopped, "access denied")
            if status == 503 and attempt < 2 and 0 <= delay <= 120:
                self.sleep(max(delay, 10 * 2**attempt))
                continue
            check(status == 200 and raw, "transfer")
            return raw
