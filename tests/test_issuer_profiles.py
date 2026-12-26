"""Private configuration integrity. Structural cases contain no cash amounts."""

import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from valuation import issuer_profiles as ip
from valuation.history import digest

CIK = "0000000001"
DAY = "2025-12-19"


def lead(symbol="OLD", at=DAY, claim="common"):
    source = digest([symbol, at])
    return dict(
        input=symbol,
        cutoff=at,
        verified_issuer=dict(
            issuer=CIK,
            source=source,
            context="c",
            fields=dict(TradingSymbol=symbol, Security12bTitle=claim, SecurityExchangeName="venue"),
        ),
        identity=dict(issuer=CIK, venue="venue", claim=claim, instrument="share"),
        catalog=dict(reports=[]),
    )


def rule(**kwargs):
    data = dict(
        treatment="retained-income-1",
        security=CIK + ":venue:share:common",
        since=DAY,
        through=DAY,
        evidence=[digest(["evidence"])],
        review="assisted",
        active=True,
        reason="Reviewed retained column",
        exclusions="Other claims",
        invalidate="Changed context",
        rollback="Remove check",
    )
    data.update(kwargs)
    return dict(data, id=digest(data))


def test_profiles_are_atomic_even_for_unsupported_and_concurrent_renames(tmp_path):
    partial = lead("OTHER", claim="class B")
    partial.pop("identity")
    partial["gap"] = dict(reason="unsupported", scope="listing", next="check claim")
    cases = [partial, lead(), lead("NEW", "2026-12-18"), lead("SECOND", claim="class A")]
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda r: ip.ensure(tmp_path, r), cases * 2))
    assert ip.audit(tmp_path, cases) == dict(verified=1, valid=1)
    assert len(list((tmp_path / "issuers").glob("*.json"))) == 1
    doc = ip.read(tmp_path, CIK)
    assert len(doc["cases"]) == 4 and doc["decisions"] == []
    assert ip.ensure(tmp_path, lead()) == doc
    assert ip.audit(tmp_path, [{}]) == dict(verified=0, valid=0)
    with pytest.raises(ValueError):
        ip.ensure(tmp_path, dict(input="UNKNOWN"))


def test_migration_conflict_and_rollback_preserve_original(tmp_path):
    initial = ip.ensure(tmp_path, lead())
    old = dict(decisions=[rule()])
    updated = ip.migrate(tmp_path, CIK, old)
    assert updated == ip.migrate(tmp_path, CIK, old) and updated["decisions"] == old["decisions"]
    assert ip.ensure(tmp_path, lead("SECOND", claim="class A"))["decisions"] == old["decisions"]
    unchanged = ip.read(tmp_path, CIK)
    for bad in [
        rule(through="2024-01-01"),
        rule(reason="conflict"),
        rule(price="not permitted"),
        rule(security="0000000002:venue:share:common"),
        dict(rule(), reason="rewritten"),
    ]:
        with pytest.raises(ValueError):
            ip.migrate(tmp_path, CIK, dict(decisions=[bad]))
    assert ip.read(tmp_path, CIK) == unchanged
    assert ip.rollback(tmp_path, CIK, digest(initial)) == initial
    assert ip.rollback(tmp_path, CIK, digest(updated)) == updated


def test_failed_publication_and_tampered_revision(tmp_path, monkeypatch):
    first = ip.ensure(tmp_path, lead())

    def fail(*args):
        raise OSError

    with monkeypatch.context() as ctx:
        ctx.setattr(ip, "publish", fail)
        with pytest.raises(OSError):
            ip.migrate(tmp_path, CIK, dict(decisions=[rule()]))
    assert ip.read(tmp_path, CIK) == first
    path = tmp_path / "issuers" / (CIK + ".json")
    data = json.loads(path.read_bytes())
    data["versions"][data["current"]]["decisions"].append(rule())
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        ip.audit(tmp_path, [lead()])
    with pytest.raises(ValueError):
        ip.read(tmp_path, "../other")
