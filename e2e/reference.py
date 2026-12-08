"""An independent, batch implementation of what the Flink job computes.

It reads the whole capture at once, so it needs no watermarks, timers or state backends: for each
station it walks the events in order. The end-to-end check compares the streaming job's output
with this.
"""

from __future__ import annotations

from collections import defaultdict


def condition(event: dict) -> str | None:
    if event["status"] != "IN_SERVICE":
        return None
    if event["bikes"] == 0 and event["renting"]:
        return "EMPTY"
    if event["docks"] == 0 and event["returning"]:
        return "FULL"
    return None


def by_station(events: list[dict]) -> dict[str, list[dict]]:
    stations: dict[str, list[dict]] = defaultdict(list)
    for event in events:
        stations[event["station_id"]].append(event)
    return stations


def movements(events: list[dict]) -> list[tuple[str, int, int]]:
    """(station, timestamp ms, delta) for every change in bikes available."""
    result = []
    for station_id, history in by_station(events).items():
        for previous, current in zip(history, history[1:]):
            if current["bikes"] != previous["bikes"]:
                result.append((station_id, current["last_reported"] * 1000, current["bikes"] - previous["bikes"]))
    return result


def flows(moves: list[tuple[str, int, int]], window_ms: int) -> dict[tuple[str, int], tuple[int, int]]:
    """(station, window end ms) -> (arrivals, departures)."""
    totals: dict[tuple[str, int], list[int]] = defaultdict(lambda: [0, 0])
    for station_id, timestamp, delta in moves:
        window_end = timestamp - timestamp % window_ms + window_ms
        if delta > 0:
            totals[(station_id, window_end)][0] += delta
        else:
            totals[(station_id, window_end)][1] -= delta
    return {key: (a, d) for key, (a, d) in totals.items()}


def alerts(events: list[dict], threshold_ms: int) -> tuple[set, set, set]:
    """Outages longer than the threshold, as sets of (station, kind, since ms, at ms).

    Returns (opened and resolved: the OPEN records, their RESOLVED records, still open at the end).
    An outage still running at the end of the capture opens at since + threshold; whether the
    streaming job has got that far depends on its watermark, so those are returned separately.
    """
    opened, resolved, ongoing = set(), set(), set()
    for station_id, history in by_station(events).items():
        kind, since = None, 0
        for event in history:
            now = event["last_reported"] * 1000
            current = condition(event)
            if current == kind:
                continue
            if kind is not None and now - since >= threshold_ms:
                opened.add((station_id, kind, since, since + threshold_ms))
                resolved.add((station_id, kind, since, now))
            kind, since = current, now
        if kind is not None:
            ongoing.add((station_id, kind, since, since + threshold_ms))
    return opened, resolved, ongoing
