from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any

from uk_address_matcher.analysis.chart_defs import _load_chart_definition

if TYPE_CHECKING:
    from duckdb import DuckDBPyRelation

    from uk_address_matcher._typing import StageDiagnostics


def _percent(n: int, total: int) -> str:
    if not total:
        return "—"
    return "<0.01%" if 0 < n * 10_000 < total else f"{n / total:.2%}"


def _label_counts(
    matches: DuckDBPyRelation | None,
) -> tuple[Counter[str], Counter[str]]:
    checked: Counter[str] = Counter()
    wrong: Counter[str] = Counter()
    if matches is None:
        return checked, wrong

    counts = matches.filter("resolved_canonical_id IS NOT NULL").aggregate(
        """
        match_reason, count(ukam_label),
        count(*) FILTER (WHERE resolved_canonical_id::VARCHAR <> ukam_label::VARCHAR)
        """,
        "match_reason",
    )
    # Several match reasons can belong to the same pipeline stage.
    for reason, n, errors in counts.fetchall():
        key = reason.partition(":")[0]
        if key == "exact" or key.startswith("exact_"):
            key = "exact_matches"
        elif key.startswith("peeled_address_"):
            key = "peeled_address"
        checked[key] += n
        wrong[key] += errors
    return checked, wrong


def build_match_flow_chart_definition(
    stages: StageDiagnostics | None, labelled_matches: DuckDBPyRelation | None
) -> dict[str, Any]:
    if not stages or not stages[0]["unmatched_before"]:
        raise ValueError("The match flow chart needs stage counts for a non-empty run.")

    checked, wrong = _label_counts(labelled_matches)
    total = stages[0]["unmatched_before"]
    unmatched = stages[-1]["remaining_after"]
    matched = total - unmatched
    n_checked, errors = checked.total(), wrong.total()
    caption = f"{matched:,} matched ({_percent(matched, total)})"
    if n_checked:
        caption += f" · {n_checked - errors:,} correct"
        if matched > n_checked:
            caption += f" · {matched - n_checked:,} without a label"

    chart = _load_chart_definition("match_flow.json")
    chart["params"][0]["value"] = dict(
        total=total, caption=caption, checked=n_checked, wrong=errors, unmatched=unmatched
    )
    rows = chart["data"]["values"]
    for stage in stages:
        key = stage["stage"]
        count = stage["matched_this_stage"]
        entered = stage["unmatched_before"]
        share = _percent(count, total)
        rate = _percent(wrong[key], checked[key])
        tip = (
            f"{entered:,} reached this stage\n"
            f"{count:,} matched here ({_percent(count, entered)} of arrivals)\n"
            f"{entered - count:,} still unmatched\n{share} of all inputs matched here"
        )
        if checked[key]:
            tip += f"\n{checked[key] - wrong[key]:,} correct"
            tip += f"\nMismatches  {wrong[key]:,} of {checked[key]:,} checked ({rate})"
        if n_checked and count > checked[key]:
            tip += f"\n{count - checked[key]:,} without a label"
        rows.append(
            dict(
                stage=key,
                count=count,
                entered=entered,
                share=share,
                checked=checked[key],
                wrong=wrong[key],
                rate=rate,
                tip=tip,
            )
        )

    rows.append(
        dict(stage="unmatched", count=unmatched, share=_percent(unmatched, total))
    )
    if n_checked:
        rows.append(dict(stage="mismatches", rate=_percent(errors, n_checked)))
    chart["width"] = 976 if n_checked else 816
    chart["height"] = 176 + 77 * (len(rows) - 1) + 37
    return chart
