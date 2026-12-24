"""Presentation checks for award settlement and marginal tax sensitivities."""

import re
from datetime import date
from decimal import Decimal as D

from .annual_notes import primary_xml, text
from .event_evidence import require
from .financing import M, num, single
from .history import digest
from .observations import amount
from .quarter_roles import day_label, unique


def annual_settlement(raw, closing_date, retired, debit):
    tree = primary_xml(raw)
    summary = text(tree)
    stock = unique(tree, "stock awards nonvested balance, beginning of year")
    role = digest(text(stock))
    opening, grants, vested, lapsed, closing = map(
        int,
        single(
            r"beginning of year (\d+) \$ [\d.]+ granted \(a\) (\d+) [\d.]+ vested \( (\d+) \) [\d.]+ forfeited \( (\d+) \) [\d.]+ nonvested balance, end of year (\d+)",
            text(stock),
        ),
    )
    require(
        opening + grants - vested - lapsed == closing and "issue new shares" in summary,
        "Reconcile gross award movements and settlement method.",
    )
    end = day_label(closing_date)
    espp = int(
        single(
            re.escape("(shares in millions) year ended " + end)
            + r" \d{4} \d{4} shares purchased (\d+)",
            summary,
        )
    )
    schedule = unique(tree, "shares amount shares amount shares amount year ended " + end)
    count, buy = map(num, single(r"total (\d+) \$ ([\d,]+)", text(schedule)))
    withheld = (
        D(
            single(
                r"excludes shares repurchased to settle employee tax withholding related to the vesting of stock awards of \$ ([\d.]+) billion",
                summary,
            )
        )
        * 1000
        * M
    )
    require(
        retired == count * M and round(D(debit - buy * M) / (1000 * M), 1) == withheld / (1000 * M),
        "Reconcile program shares, equity debit and withholding at note precision.",
    )
    return dict(
        award_open=opening * M,
        grants=grants * M,
        vested=vested * M,
        forfeited=lapsed * M,
        award_close=closing * M,
        espp=espp * M,
        program=buy * M,
        retired=retired,
        debit=debit,
        withholding=amount(withheld),
        difference=amount(debit - buy * M - withheld),
        program_cost=amount(D(buy) / count),
        role=role,
        schedule=text(schedule),
    )


def settlement(raw, quarter, snapshot, inputs, terms, years, retired, debit):
    awards = annual_settlement(raw, snapshot["identity"]["closing"], retired, debit)
    role = awards.pop("role")
    schedule = awards.pop("schedule")
    require(role == snapshot["award_role"], "Recheck vesting schedule.")
    # No gross count for withholding is inferred by subtraction.
    operating = text(unique(quarter, "income before income taxes"))
    pretax, tax, net = map(
        num,
        single(
            r"income before income taxes ([\d,]+) [\d,]+ provision for income taxes ([\d,]+) [\d,]+ net income \$ ([\d,]+)",
            operating,
        ),
    )
    require(
        0 < tax < pretax
        and (pretax - tax) == net
        and net * M + inputs["current_adjustment"] == inputs["current_core"],
        "Tie current interim tax and earnings.",
    )
    effective = date.fromisoformat(terms["effective"])
    cutoff = date.fromisoformat(snapshot["identity"]["cutoff"])
    # Conditional steady pipeline. Regrant forfeitures only on eligible returns.
    use = awards["vested"] * (D(years) + D((cutoff - effective).days) / 365)
    require(
        0 < use <= terms["capacity"],
        "Verify remaining grant capacity for the assumed vesting horizon.",
    )
    return dict(
        **awards,
        projected_capacity_use=amount(use),
        quarter_tax=amount(D(tax) / pretax),
        tax_role=digest(operating),
        source=digest([role, schedule, snapshot["quarter"]]),
    )
