import json

import producer
from producer import ChangeDetector, changes, normalize, paced


def feed_entry(**overrides):
    entry = {
        "station_id": "7000",
        "num_bikes_available": 5,
        "num_bikes_available_types": {"mechanical": 3, "ebike": 2},
        "num_docks_available": 10,
        "status": "IN_SERVICE",
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": 1000,
    }
    entry.update(overrides)
    return entry


def snapshot(*entries, last_updated=2000):
    return {"last_updated": last_updated, "data": {"stations": list(entries)}}


def test_normalize_maps_the_feed_fields():
    assert normalize(feed_entry(), feed_time=2000) == {
        "station_id": "7000",
        "bikes": 5,
        "ebikes": 2,
        "docks": 10,
        "status": "IN_SERVICE",
        "renting": True,
        "returning": True,
        "last_reported": 1000,
    }


def test_normalize_uses_the_feed_time_when_a_station_never_reported():
    assert normalize(feed_entry(last_reported=None), feed_time=2000)["last_reported"] == 2000


def test_normalize_drops_entries_without_counts():
    assert normalize(feed_entry(num_bikes_available=None), feed_time=2000) is None
    assert normalize({"station_id": "1"}, feed_time=2000) is None


def test_first_sighting_of_a_station_is_an_event():
    assert len(list(changes(snapshot(feed_entry()), ChangeDetector()))) == 1


def test_an_unchanged_station_emits_nothing_even_if_it_reported_again():
    detector = ChangeDetector()
    list(changes(snapshot(feed_entry()), detector))
    assert list(changes(snapshot(feed_entry(last_reported=1060)), detector)) == []


def test_a_changed_count_emits_one_event_for_that_station_only():
    detector = ChangeDetector()
    list(changes(snapshot(feed_entry(), feed_entry(station_id="7001")), detector))
    later = snapshot(
        feed_entry(num_bikes_available=4, num_docks_available=11, last_reported=1060),
        feed_entry(station_id="7001"),
    )
    events = list(changes(later, detector))
    assert [(e["station_id"], e["bikes"], e["last_reported"]) for e in events] == [("7000", 4, 1060)]


def test_a_status_change_alone_is_an_event():
    detector = ChangeDetector()
    list(changes(snapshot(feed_entry()), detector))
    events = list(changes(snapshot(feed_entry(status="END_OF_LIFE", is_renting=0)), detector))
    assert [(e["status"], e["renting"]) for e in events] == [("END_OF_LIFE", False)]


def test_event_time_never_goes_backwards_for_a_station():
    detector = ChangeDetector()
    list(changes(snapshot(feed_entry(last_reported=1060)), detector))
    events = list(changes(snapshot(feed_entry(num_bikes_available=4, last_reported=1000)), detector))
    assert events[0]["last_reported"] == 1060


def test_paced_waits_the_captured_gap_divided_by_the_speed():
    waits = []
    events = [{"captured_at": 100}, {"captured_at": 100}, {"captured_at": 160}, {"captured_at": 190}]
    assert list(paced(events, speed=60, sleep=waits.append)) == events
    assert waits == [1.0, 0.5]


def test_paced_with_speed_zero_never_waits():
    waits = []
    list(paced([{"captured_at": 100}, {"captured_at": 500}], speed=0, sleep=waits.append))
    assert waits == []


def test_capture_round_trips_through_a_gzip_file(tmp_path):
    path = str(tmp_path / "capture.jsonl.gz")
    sink = producer.FileSink(path)
    event = {**normalize(feed_entry(), 2000), "captured_at": 2000}
    sink.send(event)
    sink._file.close()
    assert list(producer.read_capture(path)) == [event]
    assert json.dumps(event)  # plain JSON types only
