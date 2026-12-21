"""New York business calendar; elapsed-hour keys are UTC epoch seconds."""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
from collections import Counter

NY = ZoneInfo("America/New_York")
HOUR = 3600
WARMUP = 168


def as_date(value):
    return date.fromisoformat(value) if isinstance(value, str) else value


def hour_bounds(start, end):
    """Inclusive local dates, exclusive end instant; never assume 24 hours/day."""
    start, end = as_date(start), as_date(end)
    if start > end:
        raise ValueError("Invalid date range")
    a = int(datetime.combine(start, time.min, NY).timestamp())
    b = int(datetime.combine(end + timedelta(days=1), time.min, NY).timestamp())
    if (b-a) % HOUR:
        raise ValueError("Non-integral elapsed hours")
    return a, b


def elapsed_hours(start, end):
    a, b = hour_bounds(start, end)
    return (b-a)//HOUR


def feature_splits(start, end, train_end, valid_end, stations):
    start, end, train_end, valid_end = map(as_date, (start,end,train_end,valid_end))
    if not start <= train_end < valid_end < end or stations <= 0:
        raise ValueError("Invalid split boundaries or station count")
    train = elapsed_hours(start, train_end) - WARMUP
    if train <= 0:
        raise ValueError("Training requires 168 warm-up hours and at least one training hour")
    return {"train": stations*train,
            "validation": stations*elapsed_hours(train_end+timedelta(days=1), valid_end),
            "test": stations*elapsed_hours(valid_end+timedelta(days=1), end)}


def local_hour_counts(start, end):
    """ADS groups date + wall clock hour, so count each local date/hour once."""
    a, b = hour_bounds(start,end)
    keys = {(x.date(), x.hour) for x in
            (datetime.fromtimestamp(t, NY) for t in range(a,b,HOUR))}
    return dict(Counter(("weekend" if d.weekday() >= 5 else "weekday", h)
                        for d,h in keys))


def target_epoch(value):
    """Legacy local target string. Fail closed on ambiguous/nonexistent hours."""
    local = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    if local.minute or local.second:
        raise ValueError("Target must align to an hour")
    epochs = set()
    for fold in (0,1):
        t = int(local.replace(tzinfo=NY,fold=fold).timestamp())
        if datetime.fromtimestamp(t,NY).replace(tzinfo=None) == local:
            epochs.add(t)
    if len(epochs) != 1:
        raise ValueError("Target hour ambiguous or nonexistent in New York; choose an unambiguous hour")
    return epochs.pop()
