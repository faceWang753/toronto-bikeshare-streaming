"""Turns the Bike Share Toronto station feed into a stream of per-station change events.

The GBFS feed is a snapshot: every poll returns every station, changed or not. This module polls
it, keeps the last state seen per station, and emits an event only when a station's state changed.
Events are keyed by station id so one station's events stay in order on one Kafka partition.

    python producer.py live --bootstrap localhost:19092            # poll the feed into Kafka
    python producer.py live --record sample.jsonl --no-kafka       # capture events to a file
    python producer.py replay sample.jsonl --speed 60              # play a capture back, 60x
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import signal
import sys
import time
import urllib.request
from typing import Callable, Iterable, Iterator

STATUS_URL = "https://tor.publicbikesystem.net/ube/gbfs/v1/en/station_status"

log = logging.getLogger("producer")


def normalize(station: dict, feed_time: int) -> dict | None:
    """One feed entry as an event, or None if the entry is unusable."""
    station_id = station.get("station_id")
    bikes = station.get("num_bikes_available")
    docks = station.get("num_docks_available")
    if station_id is None or bikes is None or docks is None:
        return None
    by_type = station.get("num_bikes_available_types") or {}
    return {
        "station_id": str(station_id),
        "bikes": int(bikes),
        "ebikes": int(by_type.get("ebike") or 0),
        "docks": int(docks),
        "status": station.get("status") or "UNKNOWN",
        "renting": bool(station.get("is_renting")),
        "returning": bool(station.get("is_returning")),
        # A station that has never reported has no timestamp of its own; the feed's will do.
        "last_reported": int(station.get("last_reported") or feed_time),
    }


class ChangeDetector:
    """Passes an event on only if the station's state differs from the last one passed on.

    Event time per station never goes backwards: the feed occasionally repeats an older
    ``last_reported`` after a newer one, and downstream state assumes per-station order.
    """

    _STATE = ("bikes", "ebikes", "docks", "status", "renting", "returning")

    def __init__(self) -> None:
        self._last: dict[str, dict] = {}

    def accept(self, event: dict) -> dict | None:
        previous = self._last.get(event["station_id"])
        if previous is not None:
            if all(event[k] == previous[k] for k in self._STATE):
                return None
            if event["last_reported"] < previous["last_reported"]:
                event = {**event, "last_reported": previous["last_reported"]}
        self._last[event["station_id"]] = event
        return event


def changes(snapshot: dict, detector: ChangeDetector) -> Iterator[dict]:
    """The events one feed snapshot gives rise to."""
    feed_time = int(snapshot.get("last_updated") or time.time())
    for station in snapshot.get("data", {}).get("stations", []):
        event = normalize(station, feed_time)
        if event is not None:
            event = detector.accept(event)
            if event is not None:
                yield event


def fetch(url: str = STATUS_URL, timeout: float = 15.0) -> dict:
    request = urllib.request.Request(url, headers={"User-Agent": "bikeshare-streaming-demo"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def open_text(path: str, mode: str):
    return gzip.open(path, mode + "t", encoding="utf-8") if path.endswith(".gz") else open(path, mode, encoding="utf-8")


def read_capture(path: str) -> Iterator[dict]:
    with open_text(path, "r") as lines:
        for line in lines:
            if line.strip():
                yield json.loads(line)


def paced(events: Iterable[dict], speed: float, sleep: Callable[[float], None] = time.sleep) -> Iterator[dict]:
    """Yields captured events with the gaps they were captured with, shortened ``speed`` times.

    ``speed`` 0 means no waiting at all.
    """
    previous = None
    for event in events:
        captured_at = event.get("captured_at")
        if speed > 0 and previous is not None and captured_at is not None and captured_at > previous:
            sleep((captured_at - previous) / speed)
        if captured_at is not None:
            previous = captured_at
        yield event


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str) -> None:
        from confluent_kafka import Producer  # imported here so tests and captures need no Kafka

        self._topic = topic
        # Idempotence keeps a retried batch from being written twice or out of order.
        self._producer = Producer(
            {"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 50}
        )
        self.failed = 0

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.failed += 1
            log.error("delivery failed: %s", error)

    def send(self, event: dict) -> None:
        payload = {k: v for k, v in event.items() if k != "captured_at"}
        self._producer.produce(
            self._topic,
            key=event["station_id"],
            value=json.dumps(payload, separators=(",", ":")),
            on_delivery=self._delivered,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(30)


class FileSink:
    def __init__(self, path: str) -> None:
        self._file = open_text(path, "a")

    def send(self, event: dict) -> None:
        self._file.write(json.dumps(event, separators=(",", ":")) + "\n")

    def flush(self) -> None:
        self._file.flush()


def run_live(sinks: list, interval: float, url: str, stop: Callable[[], bool], limit_seconds: float = 0) -> int:
    detector = ChangeDetector()
    started = time.monotonic()
    sent = 0
    while not stop():
        began = time.monotonic()
        try:
            snapshot = fetch(url)
        except Exception as error:  # the feed is someone else's service: keep going
            log.warning("poll failed: %s", error)
        else:
            captured_at = int(snapshot.get("last_updated") or time.time())
            batch = 0
            for event in changes(snapshot, detector):
                for sink in sinks:
                    sink.send({**event, "captured_at": captured_at})
                batch += 1
            for sink in sinks:
                sink.flush()
            sent += batch
            log.info("poll: %d changed stations (%d events so far)", batch, sent)
        if limit_seconds and time.monotonic() - started >= limit_seconds:
            break
        time.sleep(max(0.0, interval - (time.monotonic() - began)))
    return sent


def run_replay(sinks: list, path: str, speed: float, stop: Callable[[], bool]) -> int:
    sent = 0
    for event in paced(read_capture(path), speed):
        if stop():
            break
        for sink in sinks:
            sink.send(event)
        sent += 1
    for sink in sinks:
        sink.flush()
    log.info("replayed %d events from %s", sent, path)
    return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default="localhost:19092")
    parser.add_argument("--topic", default="station-status")
    parser.add_argument("--no-kafka", action="store_true", help="do not write to Kafka")
    modes = parser.add_subparsers(dest="mode", required=True)
    live = modes.add_parser("live", help="poll the live feed")
    live.add_argument("--url", default=STATUS_URL)
    live.add_argument("--interval", type=float, default=10.0, help="seconds between polls")
    live.add_argument("--record", help="also append events to this JSON-lines file (.gz allowed)")
    live.add_argument("--for-seconds", type=float, default=0, help="stop after this long")
    replay = modes.add_parser("replay", help="play back a captured file")
    replay.add_argument("file")
    replay.add_argument("--speed", type=float, default=1.0, help="time compression; 0 = no waiting")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    stopping = []
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stopping.append(True))

    sinks: list = []
    kafka = None
    if not args.no_kafka:
        kafka = KafkaSink(args.bootstrap, args.topic)
        sinks.append(kafka)
    if args.mode == "live":
        if args.record:
            sinks.append(FileSink(args.record))
        run_live(sinks, args.interval, args.url, lambda: bool(stopping), args.for_seconds)
    else:
        run_replay(sinks, args.file, args.speed, lambda: bool(stopping))
    return 1 if kafka is not None and kafka.failed else 0


if __name__ == "__main__":
    sys.exit(main())
