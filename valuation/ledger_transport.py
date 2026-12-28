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


def _prior(path):
    from hashlib import sha256
    from pathlib import Path

    path = Path(path).resolve(strict=True)
    raw = path.read_bytes()
    history = audit_requests(json.loads(line) for line in raw.splitlines())
    check(
        history and all(not reply or reply["state"] != "denied" for _, reply in history),
        "prior access stop",
    )
    return dict(
        path=str(path),
        sha256=sha256(raw).hexdigest(),
        debits=len(history),
        limit=history[-1][0]["limit"],
    )


def renewal(name, scope, ledgers, urls, *, limit, reserve):
    """Prepare a private authorization. Register once against the original journal location."""
    check(
        isinstance(name, str)
        and re.fullmatch("[A-Za-z0-9_-]+", name)
        and isinstance(scope, str)
        and scope.strip()
        and type(limit) is int
        and type(reserve) is int
        and 0 < reserve < limit <= 250,
        "renewal scope or cap",
    )
    parents = [_prior(path) for path in ledgers]
    check(parents and len({p["path"] for p in parents}) == len(parents), "prior ledger")
    permitted = sorted(set(urls))
    check(permitted, "no destinations")
    for url in permitted:
        allowed(url)
    return dict(
        schema="renewal-1",
        grant=name,
        scope=scope,
        prior=parents,
        urls=permitted,
        limit=limit,
        reserve=reserve,
    )


def _location(grant):
    from pathlib import Path

    previous = [x["path"] for x in grant["prior"]]
    check(
        grant
        == renewal(
            grant["grant"],
            grant["scope"],
            previous,
            grant["urls"],
            limit=grant["limit"],
            reserve=grant["reserve"],
        ),
        "changed renewal",
    )
    # The first prior is the authority, never an output store or a copy of its budget.
    primary = Path(previous[0])
    return primary.parent.parent / ("renewal-" + digest(str(primary)))


def register(grant):
    """A predecessor can sponsor one successor, even if the caller changes the name."""
    root = _location(grant)
    try:
        root.mkdir()
    except FileExistsError:
        raise ValueError("predecessor already used") from None
    (root / "events").mkdir()
    (root / "writer").write_bytes(b"1")
    (root / "requests.jsonl").touch(exist_ok=False)
    (root / "grant.json").write_text(json.dumps(grant, sort_keys=True), encoding="ascii")


class RenewedBudget(Budget):
    """Single writer, separate from every financial store. No implicit next grant."""

    def __init__(self, grant, *, transport=fetch, sleep=time.sleep):
        root = _location(grant)
        check(
            (root / "grant.json").is_file()
            and (root / "requests.jsonl").is_file()
            and json.loads((root / "grant.json").read_bytes()) == grant,
            "unregistered renewal",
        )
        self._grant = json.loads(json.dumps(grant))
        self._seal = digest(grant)
        super().__init__(root, grant["limit"], transport=transport, sleep=sleep)
        self.reserve = grant["reserve"]
        self._events = root / "events"
        lines = self.log.read_bytes().splitlines()
        check(len(lines) == sum(1 for _ in self._events.iterdir()), "incomplete renewal journal")
        for i, line in enumerate(lines):
            check((self._events / str(i)).read_bytes() == line, "renewal journal mismatch")
        self._next = len(lines)
        self._size = self.log.stat().st_size

    def record(self, url, state, status=None):
        check(self.log.stat().st_size == self._size, "stale renewal writer")
        # Exclusive slots prevent a stale writer from spending a debit twice.
        # A crash between writes requires reconciliation, never a new allowance.
        try:
            stream = (self._events / str(self._next)).open("xb")
        except FileExistsError:
            raise ValueError("stale renewal writer") from None
        with stream:
            super().record(url, state, status)
            with self.log.open("rb") as f:
                f.seek(self._size)
                line = f.read()
            stream.write(line.rstrip(b"\r\n"))
            stream.flush()
            os.fsync(stream.fileno())
        self._size += len(line)
        self._next += 1

    def __call__(self, url):
        # Use a nonblocking OS lock so process termination releases the writer.
        # The journal debit survives even when a response never arrived.
        with (self.log.parent / "writer").open("r+b") as lock:
            try:
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise ValueError("renewal writer busy") from None
            check(
                json.loads((self.log.parent / "grant.json").read_bytes()) == self._grant,
                "changed authorization",
            )
            return self._send(url)

    def _send(self, url):
        grant = self._grant
        check(
            digest(grant) == self._seal
            and url in grant["urls"]
            and self.limit == grant["limit"]
            and _location(grant) == self.log.parent,
            "outside authorized scope",
        )
        check(self.log.stat().st_size == self._size, "stale renewal writer")
        self.reserve = (
            0
            if url.startswith("https://www.sec.gov/files/data/fails-deliver-data/")
            else grant["reserve"]
        )
        try:
            return super().__call__(url)
        finally:
            self.reserve = grant["reserve"]
