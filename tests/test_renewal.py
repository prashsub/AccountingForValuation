"""Transport tests use no identification, network or issuer data."""

import pytest

from valuation.ledger_transport import Budget, RenewedBudget, register, renewal

FILING = "https://data.sec.gov/submissions/CIK0000000001.json"
PRICE = "https://www.sec.gov/files/data/fails-deliver-data/cnsfails202001a.zip"


def ok(url):
    return 200, b"received", 0


def pause(_):
    pass


def prior(tmp_path, transport=ok):
    a = Budget(tmp_path / "original", 2, transport=transport, sleep=pause)
    a.reserve = 1
    a(FILING)
    return a.log


def new(path):
    return renewal("owner-test", "cohort-1", [path], [FILING, PRICE], limit=3, reserve=1)


def resume(grant, transport=ok):
    return RenewedBudget(grant, transport=transport, sleep=pause)


def test_one_registration_preserves_reserve_across_stores_and_retries(tmp_path):
    log = prior(tmp_path)
    saved = log.read_bytes()
    grant = new(log)
    with pytest.raises(ValueError):
        resume(grant)
    register(grant)
    with pytest.raises(ValueError):
        register(grant)
    replies = iter([(503, b"", 0), ok(FILING)])
    a = resume(grant, lambda _: next(replies))
    assert a(FILING) == b"received" and a.calls == 2
    b = resume(grant)
    assert b.calls == 2 and b.unanswered == ()
    with pytest.raises(ValueError):
        b(FILING)
    b = resume(grant)
    assert b(PRICE) == b"received"
    with pytest.raises(ValueError):
        resume(grant)(PRICE)
    assert resume(grant).calls == 3 and log.read_bytes() == saved


def test_suspended_call_is_charged_and_stale_writer_rejected(tmp_path):
    grant = new(prior(tmp_path))
    register(grant)

    def interrupt(_):
        raise KeyboardInterrupt

    old = resume(grant)
    with pytest.raises(KeyboardInterrupt):
        resume(grant, interrupt)(FILING)
    with pytest.raises(ValueError):
        old(FILING)
    second = resume(grant)
    assert second.unanswered == (1,) and second.calls == 1
    assert second(FILING)
    assert resume(grant).calls == 2
    original = second.log.read_bytes()
    second.log.write_bytes(original.splitlines(keepends=True)[0])
    with pytest.raises(ValueError):
        resume(grant)
    second.log.write_bytes(original)
    assert resume(grant).calls == 2


def test_denial_blocks_resumption_and_successor(tmp_path):
    grant = new(prior(tmp_path))
    register(grant)
    b = resume(grant, lambda _: (403, b"", 0))
    with pytest.raises(ValueError):
        b(FILING)
    with pytest.raises(ValueError):
        resume(grant)(PRICE)
    with pytest.raises(ValueError):
        new(b.log)


def test_scope_and_predecessors_are_pinned(tmp_path):
    path = prior(tmp_path)
    grant = new(path)
    register(grant)
    with pytest.raises(ValueError):
        resume(grant)(FILING.replace("1.", "2."))
    with pytest.raises(ValueError):
        resume(dict(grant, scope="different"))
    with pytest.raises(ValueError):
        register(new(path))
    with pytest.raises(ValueError):
        renewal("other", "x", [path], [FILING], limit=251, reserve=1)
    assert resume(grant).calls == 0
    path.write_bytes(b"")
    with pytest.raises(ValueError):
        resume(grant)


def test_writer_cannot_restart_during_a_live_request(tmp_path):
    grant = new(prior(tmp_path))
    register(grant)

    def overlap(url):
        with pytest.raises(ValueError, match="writer busy"):
            resume(grant)(PRICE)
        return ok(url)

    assert resume(grant, overlap)(FILING)
    assert resume(grant).calls == 1
