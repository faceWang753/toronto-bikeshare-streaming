from state import State


def status(station_id="7000", bikes=5, docks=10, last_reported=1000, service="IN_SERVICE", ebikes=1):
    return {
        "station_id": station_id,
        "bikes": bikes,
        "ebikes": ebikes,
        "docks": docks,
        "status": service,
        "renting": True,
        "returning": True,
        "last_reported": last_reported,
    }


def alert(state, station_id="7000", kind="EMPTY", since=1_000):
    return {"station_id": station_id, "kind": kind, "state": state, "since": since, "at": since + 600_000}


def flow(station_id, window_end, arrivals, departures):
    return {
        "station_id": station_id,
        "window_start": window_end - 300_000,
        "window_end": window_end,
        "arrivals": arrivals,
        "departures": departures,
    }


def test_delta_returns_only_stations_changed_since_the_given_version():
    state = State({"7000": {"name": "Fort York", "lat": 43.6, "lon": -79.4}})
    state.apply_status(status("7000"))
    state.apply_status(status("7001"))
    seen = state.delta()["version"]
    state.apply_status(status("7001", bikes=4, last_reported=1060))
    delta = state.delta(seen)
    assert [(s["id"], s["bikes"]) for s in delta["stations"]] == [("7001", 4)]
    assert [s["name"] for s in state.delta()["stations"]] == ["Fort York", "7001"]


def test_an_older_report_does_not_replace_a_newer_one():
    state = State()
    state.apply_status(status(bikes=4, last_reported=1060))
    state.apply_status(status(bikes=9, last_reported=1000))
    assert state.delta()["stations"][0]["bikes"] == 4


def test_summary_counts_only_stations_in_service():
    state = State()
    state.apply_status(status("1", bikes=0, docks=10))
    state.apply_status(status("2", bikes=10, docks=0))
    state.apply_status(status("3", bikes=0, docks=10, service="END_OF_LIFE"))
    summary = state.summary()
    assert (summary["stations"], summary["in_service"]) == (3, 2)
    assert (summary["bikes"], summary["empty"], summary["full"]) == (10, 1, 1)


def test_an_alert_is_listed_until_it_resolves():
    state = State()
    state.apply_alert(alert("OPEN"))
    state.apply_alert(alert("OPEN", station_id="7001", kind="FULL"))
    assert [a["station_id"] for a in state.delta()["alerts"]] == ["7000", "7001"]
    state.apply_alert(alert("RESOLVED"))
    assert [a["station_id"] for a in state.delta()["alerts"]] == ["7001"]


def test_replaying_the_same_alert_twice_changes_nothing():
    state = State()
    state.apply_alert(alert("OPEN"))
    state.apply_alert(alert("OPEN"))
    assert len(state.delta()["alerts"]) == 1


def test_movers_are_the_busiest_stations_of_the_latest_window():
    state = State({"B": {"name": "Busy St"}})
    state.apply_flow(flow("A", 300_000, 9, 9))
    state.apply_flow(flow("A", 600_000, 1, 0))
    state.apply_flow(flow("B", 600_000, 2, 3))
    movers = state.movers()
    assert movers["window_end"] == 600_000
    assert [(m["id"], m["name"], m["arrivals"], m["departures"]) for m in movers["stations"]] == [
        ("B", "Busy St", 2, 3),
        ("A", "A", 1, 0),
    ]


def test_only_the_last_twelve_windows_are_kept():
    state = State()
    for n in range(1, 20):
        state.apply_flow(flow("A", n * 300_000, 1, 1))
    assert len(state.flows) == 12 and min(state.flows) == 8 * 300_000
