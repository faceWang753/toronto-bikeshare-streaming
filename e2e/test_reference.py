from reference import alerts, flows, movements

MINUTE = 60_000


def event(minute, station, bikes, docks, status="IN_SERVICE"):
    return {
        "station_id": station,
        "bikes": bikes,
        "docks": docks,
        "status": status,
        "renting": True,
        "returning": True,
        "last_reported": int(minute * 60),
    }


def test_movements_and_flows():
    events = [event(0, "A", 10, 5), event(1, "A", 8, 7), event(3, "A", 9, 6), event(6, "A", 4, 11)]
    moves = movements(events)
    assert moves == [("A", 1 * MINUTE, -2), ("A", 3 * MINUTE, 1), ("A", 6 * MINUTE, -5)]
    assert flows(moves, 5 * MINUTE) == {("A", 5 * MINUTE): (1, 2), ("A", 10 * MINUTE): (0, 5)}


def test_a_movement_on_a_window_boundary_belongs_to_the_next_window():
    assert flows([("A", 5 * MINUTE, 1)], 5 * MINUTE) == {("A", 10 * MINUTE): (1, 0)}


def test_alerts():
    events = [
        event(0, "A", 3, 7),
        event(2, "A", 0, 10),
        event(17, "A", 2, 8),  # 15 minutes empty: opened and resolved
        event(20, "A", 0, 10),
        event(25, "A", 1, 9),  # 5 minutes: nothing
        event(30, "A", 10, 0),  # full until the end: ongoing
        event(0, "B", 0, 10, status="END_OF_LIFE"),
    ]
    opened, resolved, ongoing = alerts(events, 10 * MINUTE)
    assert opened == {("A", "EMPTY", 2 * MINUTE, 12 * MINUTE)}
    assert resolved == {("A", "EMPTY", 2 * MINUTE, 17 * MINUTE)}
    assert ongoing == {("A", "FULL", 30 * MINUTE, 40 * MINUTE)}
