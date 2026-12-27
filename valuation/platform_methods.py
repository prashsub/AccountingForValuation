"""Select versioned methods on one authorized, immutable financial snapshot."""

from dataclasses import replace

from .capitalization import REFERENCE, calculate, required_return
from .financial_inventory import compare, pinned
from .financial_reader import reopen
from .financial_store import require
from .method_contract import Method
from .onboarding import operating_gap

PENMAN = Method(
    "penman",
    "1",
    ("reconciled claim", "scoped forecast approval"),
    ("basis", "version", "continuation", "decision", "hurdles"),
    "Existing approved standalone residual earnings scenario",
)

METHODS = {m.name: m for m in (PENMAN, REFERENCE)}


def select(names, rate, basis):
    requested = {}
    for spec in names:
        name, sep, version = spec.partition("@")
        require(
            name in METHODS and name not in requested and (not sep or version),
            "Choose each registered method once.",
        )
        method = METHODS[name]
        requested[name] = replace(method, version=version) if sep else method
    require(requested, "No method selected.")

    def evaluate(db, run, plan, account, trail, profile, view):
        at = plan["cutoff"]
        key = account.get("financial")
        identity = view["identity"] if view else None

        def apply(method):
            def refused(reason):
                return method.result(key, at, identity, None, reason=reason)

            if method != METHODS[method.name]:
                return refused("Unsupported method version.")
            if not key or not view:
                return refused("No financial snapshot.")
            if account["status"] != "reconciled" or view["status"] != "reconciled":
                return refused("Reconcile common claims and resolve the recorded issues first.")
            try:
                gap = operating_gap(identity["listing"], profile["classification"])
                if gap:
                    return refused(gap)
                if method.name == "capitalization":
                    if rate is None or basis != "repeat-trailing-common":
                        return refused(
                            "Select repeat-trailing-common and an annual required return."
                        )
                    s = reopen(db, key, at)
                    require(
                        s["identity"] == identity and identity["cutoff"] == at,
                        "Financial identity changed.",
                    )
                    policy = dict(
                        basis=basis,
                        rate=str(required_return(rate)),
                        shares="current-outstanding",
                        period=s["accounts"]["balance_date"],
                    )
                    uid, value = db.derive(
                        "estimate",
                        at,
                        [key],
                        "capitalization-" + method.version,
                        policy,
                        lambda _: calculate(s, policy),
                    )
                    require(
                        value["schema"] == "capitalization-1" and value["identity"] == identity,
                        "Reference cache mismatch.",
                    )
                    return method.result(key, at, identity, policy, output=value, record=uid)
                if not trail.get("policy"):
                    return refused(
                        "No approved dated forecast policy. Review financing and assumptions."
                    )
                from .ledger_penman import freeze

                policy = pinned(db.root, "policies", trail["policy"])
                uid, value = freeze(db, key, at, policy, profiles={identity["issuer"]: profile})
                require(
                    value["schema"] == "forward-1"
                    and value["identity"] == identity
                    and value["assumptions"] == policy,
                    "Stored forecast mismatch.",
                )
                result = method.result(key, at, identity, policy, output=value, record=uid)
                pointer = run["quotes"].get(uid)
                comparison = compare(db, uid, pointer, at)
                if comparison:
                    result.update(comparison=comparison, comparison_id=pointer["comparison"])
                return result
            except (
                ValueError,
                KeyError,
                OSError,
                TypeError,
                ArithmeticError,
                IndexError,
                ImportError,
            ) as exc:
                if (
                    isinstance(exc, ValueError)
                    and method.name == "capitalization"
                    and str(exc).startswith(
                        (
                            "Verify ",
                            "Resolve ",
                            "Use a ",
                            "Require ",
                            "Unsupported ",
                            "Result outside ",
                            "Confirm ",
                        )
                    )
                ):
                    return refused(str(exc))
                return refused(
                    "Validate method inputs, scoped approvals, installation and permissions."
                )

        return {name: apply(method) for name, method in requested.items()}

    return evaluate
