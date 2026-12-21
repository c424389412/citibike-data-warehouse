"""Calendar coverage for ADS hourly patterns; retain existing wall-hour business definition."""
from common.time_axis import local_hour_counts
from common.quality_checks import validate_metrics


def validate_hourly_pattern(pattern, start, end, totals, stage):
    expected = local_hour_counts(start,end)
    rows = pattern.select("day_type","hour_of_day","observed_days").collect()
    actual = {(r.day_type,r.hour_of_day):r.observed_days for r in rows}
    if len(rows)!=len(actual) or actual!=expected:
        raise ValueError(f"{stage}: calendar coverage mismatch: expected={expected}, actual={actual}")
    validate_metrics(pattern,["SUM(total_departures) AS departures", "SUM(total_arrivals) AS arrivals"],
                     {k:totals[k] for k in ("departures","arrivals")}, stage)
