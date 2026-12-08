"""A01 reference rules for validated PORTAL observations, independent of Spark.

Inputs must already be deduplicated and conflict-resolved by the silver layer.
These functions do not replace distributed processing or publication.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from math import isfinite
from zoneinfo import ZoneInfo

from freewaypulse.analytics.traffic_state import classify_traffic_state

STEP = timedelta(minutes=5)


def _utc(value):
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError('timestamps must be timezone-aware')
    value = value.astimezone(timezone.utc)
    if value.second or value.microsecond or value.minute % 5:
        raise ValueError('timestamp must be on the UTC five-minute grid')
    return value


def _usable(value, maximum):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or not 0 <= value <= maximum:
        raise ValueError('usable value violates quality policy')
    return float(value)


def detector_state(usable_speed_mph):
    """Classify a quality-validated detector speed; unavailable stays unknown."""
    speed = _usable(usable_speed_mph, 120)
    return classify_traffic_state(speed, int(speed is not None)).traffic_state


def station_window(records, expected_detector_keys, minimum_coverage=0.5):
    """Aggregate one station/tick. None membership means unknown, not zero."""
    if not 0 <= minimum_coverage <= 1:
        raise ValueError('coverage threshold must be between 0 and 1')
    expected = None if expected_detector_keys is None else set(expected_detector_keys)
    seen, speeds, occupancies = set(), [], []
    for row in records:
        key = row['detector_key']
        if key in seen:
            raise ValueError('duplicate detector in resolved input')
        if expected is not None and key not in expected:
            raise ValueError('detector not in active station membership')
        seen.add(key)
        speed = _usable(row.get('usable_speed_mph'), 120)
        occupancy = _usable(row.get('usable_occupancy_pct'), 100)
        if speed is not None:
            speeds.append(speed)
        if occupancy is not None:
            occupancies.append(occupancy)
    n = None if expected is None else len(expected)
    coverage = len(speeds) / n if n else None
    mean = sum(speeds) / len(speeds) if speeds else None
    state = classify_traffic_state(mean, len(speeds)).traffic_state if coverage is not None and coverage >= minimum_coverage else None
    return {'expected_detector_count': n, 'received_detector_count': len(seen),
            'usable_speed_count': len(speeds), 'usable_occupancy_count': len(occupancies),
            'mean_speed_mph': mean, 'mean_occupancy_pct': sum(occupancies)/len(occupancies) if occupancies else None,
            'coverage': coverage, 'traffic_state': state}


def episodes(rows, as_of=None):
    """Return runs >=3 low-speed ticks; missing/unknown ticks end a run.

    Each row has entity_key, window_start_utc, mean_speed_mph and traffic_state.
    as_of is an exclusive snapshot boundary. An episode is ongoing only when
    it reaches that boundary; without a boundary its status is unknown (None).
    """
    boundary = _utc(as_of) if as_of is not None else None
    groups = defaultdict(dict)
    for row in rows:
        instant = _utc(row['window_start_utc'])
        if boundary is not None and instant >= boundary:
            raise ValueError('row outside snapshot')
        bucket = groups[row['entity_key']]
        if instant in bucket:
            raise ValueError('duplicate entity and interval')
        speed = _usable(row.get('mean_speed_mph'), 120)
        bucket[instant] = speed is not None and speed < 40 and row.get('traffic_state') is not None
    output = []
    for entity, ticks in groups.items():
        start = previous = None
        def finish():
            if start is not None and previous - start + STEP >= 3 * STEP:
                end = previous + STEP
                output.append({'entity_key': entity, 'start_utc': start, 'end_utc': end,
                               'duration_seconds': int((end-start).total_seconds()),
                               'ongoing': None if boundary is None else end == boundary,
                               'policy_version': 'quality-v1'})
        for instant, low in sorted(ticks.items()):
            if start is not None and (not low or instant != previous + STEP):
                finish()
                start = previous = None
            if low:
                if start is None:
                    start = instant
                previous = instant
        finish()
    return sorted(output, key=lambda row: (row['entity_key'], row['start_utc']))


def recurrence(rows, minimum_days=5):
    """Fraction of observed eligible days below 40 mph per local weekday/bin/offset.

    Unknown rows are excluded; one resolved entity/time row is required. UTC
    offset keeps repeated daylight-saving hours distinct.
    """
    if minimum_days < 1:
        raise ValueError('minimum_days must be positive')
    groups, seen = defaultdict(dict), set()
    for row in rows:
        instant = _utc(row['window_start_utc'])
        identity = (row['entity_key'], instant)
        if identity in seen:
            raise ValueError('duplicate entity and interval')
        seen.add(identity)
        speed = _usable(row.get('mean_speed_mph'), 120)
        if speed is None or row.get('traffic_state') is None:
            continue
        local = instant.astimezone(ZoneInfo('America/Los_Angeles'))
        key = (row['entity_key'], local.weekday(), local.strftime('%H:%M'), int(local.utcoffset().total_seconds()/60))
        groups[key][local.date()] = speed < 40
    result = []
    for (entity, weekday, time_bin, offset), dates in sorted(groups.items()):
        count, congested = len(dates), sum(dates.values())
        result.append({'entity_key': entity, 'local_weekday': weekday, 'local_time_bin': time_bin,
                       'utc_offset_minutes': offset, 'eligible_days': count, 'congested_days': congested,
                       'rate': congested/count if count >= minimum_days else None, 'policy_version': 'quality-v1'})
    return result
