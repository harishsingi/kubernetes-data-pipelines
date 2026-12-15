"""Local ETL that runs inside the container in a real deployment.

Synthetic records are validated, bad rows are quarantined with a reason,
and clean rows are aggregated by date and category. The same validation
runs locally (no cluster needed) and in the Job pod.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date


def validate_record(record: dict) -> str | None:
    if not record.get("record_id"):
        return "missing_record_id"
    try:
        date.fromisoformat(str(record.get("event_date", "")))
    except ValueError:
        return "invalid_event_date"
    if not record.get("category"):
        return "missing_category"
    amount = record.get("amount")
    if not isinstance(amount, (int, float)) or isinstance(amount, bool):
        return "invalid_amount"
    if amount < 0:
        return "negative_amount"
    return None


def run_pipeline(records: list[dict]) -> dict:
    clean: list[dict] = []
    quarantine: list[dict] = []
    for record in records:
        reason = validate_record(record)
        if reason is None:
            clean.append(record)
        else:
            quarantine.append({"record": record, "reason": reason})

    totals: dict[tuple[str, str], float] = defaultdict(float)
    counts: dict[tuple[str, str], int] = defaultdict(int)
    for record in clean:
        key = (str(record["event_date"]), str(record["category"]))
        totals[key] += float(record["amount"])
        counts[key] += 1

    daily = [
        {
            "event_date": day,
            "category": category,
            "record_count": counts[(day, category)],
            "total_amount": round(totals[(day, category)], 2),
        }
        for day, category in sorted(totals)
    ]
    return {
        "input_count": len(records),
        "clean_count": len(clean),
        "quarantine_count": len(quarantine),
        "quarantine": quarantine,
        "daily_totals": daily,
    }
