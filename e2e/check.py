"""End-to-end check: does the streaming job agree with the batch reference?

Run after a capture has been replayed into the stack. It waits until the topics go quiet, reads
them from the beginning, and compares them with what reference.py computes from the same capture.

    python e2e/check.py --capture data/sample.jsonl.gz --bootstrap localhost:19092
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent / "producer"))

import reference  # noqa: E402
from producer import read_capture  # noqa: E402

TOPICS = ["station-status", "station-flows", "station-alerts", "late-movements"]


def drain(bootstrap: str, expected_status: int, quiet_seconds: float, timeout: float) -> dict[str, list[dict]]:
    """Reads every topic from the start until nothing new arrives for ``quiet_seconds``."""
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"e2e-check-{time.time_ns()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(TOPICS)
    records: dict[str, list[dict]] = defaultdict(list)
    started = last = time.monotonic()
    try:
        while True:
            message = consumer.poll(1.0)
            now = time.monotonic()
            if message is not None and message.error() is None:
                records[message.topic()].append(json.loads(message.value()))
                last = now
            all_in = len(records["station-status"]) >= expected_status
            if all_in and records["station-flows"] and now - last >= quiet_seconds:
                return records
            if now - started > timeout:
                raise TimeoutError(
                    "topics did not settle: " + ", ".join(f"{t}={len(records[t])}" for t in TOPICS)
                )
    finally:
        consumer.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--capture", required=True)
    parser.add_argument("--bootstrap", default="localhost:19092")
    parser.add_argument("--window-minutes", type=int, default=5)
    parser.add_argument("--stockout-minutes", type=int, default=10)
    parser.add_argument("--quiet-seconds", type=float, default=20)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--dashboard", default="", help="also check this dashboard URL, e.g. http://localhost:8000")
    args = parser.parse_args()

    window_ms = args.window_minutes * 60_000
    threshold_ms = args.stockout_minutes * 60_000
    events = list(read_capture(args.capture))
    print(f"capture: {len(events)} events, {len({e['station_id'] for e in events})} stations")

    records = drain(args.bootstrap, len(events), args.quiet_seconds, args.timeout)
    failures: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        print(f"  {'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail else ''}")
        if not ok:
            failures.append(name)

    # 1. Nothing was lost or duplicated on the way into Kafka.
    check("every captured event is on station-status once", len(records["station-status"]) == len(events),
          f"{len(records['station-status'])} of {len(events)}")

    # 2. Flows. The job has closed every window up to the newest one it emitted. For those windows,
    #    its flows plus the movements it set aside as late must equal the reference exactly.
    actual_flows = {(f["station_id"], f["window_end"]): (f["arrivals"], f["departures"]) for f in records["station-flows"]}
    check("no window was emitted twice", len(actual_flows) == len(records["station-flows"]))
    closed_until = max(end for _, end in actual_flows)
    late = [(m["station_id"], m["timestamp"], m["delta"]) for m in records["late-movements"]]
    combined: Counter = Counter()
    for (station_id, end), (arrivals, departures) in actual_flows.items():
        combined[(station_id, end, "in")] += arrivals
        combined[(station_id, end, "out")] += departures
    for (station_id, end), (arrivals, departures) in reference.flows(late, window_ms).items():
        combined[(station_id, end, "in")] += arrivals
        combined[(station_id, end, "out")] += departures
    expected: Counter = Counter()
    moves = reference.movements(events)
    for (station_id, end), (arrivals, departures) in reference.flows(moves, window_ms).items():
        if end <= closed_until:
            expected[(station_id, end, "in")] += arrivals
            expected[(station_id, end, "out")] += departures
    combined = +combined
    expected = +expected
    windows = len({end for _, end in actual_flows})
    check("flows match the reference for every closed window", combined == expected,
          f"{len(actual_flows)} station-windows over {windows} windows, {len(late)} late movements; "
          f"{len((combined - expected) + (expected - combined))} differences")
    moved = sum(abs(delta) for _, timestamp, delta in moves if timestamp < closed_until)
    check("the closed windows contain real traffic", moved > 0, f"{moved} bikes moved")

    # 3. Alerts. An outage that ended is proven by its recovery event, so those must match exactly.
    #    An outage still running opens when the watermark passes since + threshold: it must be
    #    there if the job is known to be past that point, and may be there otherwise.
    opened, resolved, ongoing = reference.alerts(events, threshold_ms)
    identity = lambda a: (a["station_id"], a["kind"], a["since"], a["at"])  # noqa: E731
    actual_open = Counter(identity(a) for a in records["station-alerts"] if a["state"] == "OPEN")
    actual_resolved = Counter(identity(a) for a in records["station-alerts"] if a["state"] == "RESOLVED")
    check("no alert was emitted twice", max(list(actual_open.values()) + list(actual_resolved.values()), default=1) == 1)
    check("resolved alerts match the reference", set(actual_resolved) == resolved,
          f"{len(actual_resolved)} resolved, reference has {len(resolved)}")
    must_be_open = opened | {a for a in ongoing if a[3] < closed_until}
    check("every outage past the threshold is open", must_be_open <= set(actual_open),
          f"{len(must_be_open)} required, {len(must_be_open - set(actual_open))} missing")
    check("no alert without an outage behind it", set(actual_open) <= opened | ongoing,
          f"{len(actual_open)} open alerts, {len(set(actual_open) - (opened | ongoing))} unexplained")

    # 4. The dashboard rebuilt the same picture from the topics.
    if args.dashboard:
        with urllib.request.urlopen(args.dashboard + "/api/snapshot", timeout=15) as response:
            snapshot = json.load(response)
        stations = {e["station_id"] for e in events}
        check("dashboard shows every station", snapshot["summary"]["stations"] == len(stations),
              f"{snapshot['summary']['stations']} of {len(stations)}")
        still_open = set(actual_open) - {(s, k, since, since + threshold_ms) for s, k, since, _ in actual_resolved}
        check("dashboard lists exactly the open alerts", len(snapshot["alerts"]) == len(still_open),
              f"{len(snapshot['alerts'])} listed, {len(still_open)} open")

    print("FAILED: " + ", ".join(failures) if failures else "all checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
