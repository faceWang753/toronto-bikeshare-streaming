"""What the dashboard knows, built purely from the three Kafka topics.

Nothing here is stored anywhere else: on start the dashboard reads the topics from the beginning
and arrives at the same state again.
"""

from __future__ import annotations


class State:
    def __init__(self, info: dict[str, dict] | None = None) -> None:
        self.info = info or {}  # station id -> name, lat, lon, capacity
        self.stations: dict[str, dict] = {}
        self.alerts: dict[tuple, dict] = {}  # open alerts by (station, kind, since)
        self.flows: dict[int, dict[str, dict]] = {}  # window end -> station id -> flow
        self.version = 0
        self.events = 0
        self._changed: dict[str, int] = {}  # station id -> version of its last change

    def apply_status(self, event: dict) -> None:
        station_id = event["station_id"]
        current = self.stations.get(station_id)
        if current is not None and event["last_reported"] < current["last_reported"]:
            return
        self.version += 1
        self.events += 1
        self.stations[station_id] = event
        self._changed[station_id] = self.version

    def apply_alert(self, alert: dict) -> None:
        key = (alert["station_id"], alert["kind"], alert["since"])
        self.version += 1
        if alert["state"] == "OPEN":
            self.alerts[key] = alert
        else:
            self.alerts.pop(key, None)

    def apply_flow(self, flow: dict) -> None:
        self.version += 1
        self.flows.setdefault(flow["window_end"], {})[flow["station_id"]] = flow
        for old in sorted(self.flows)[:-12]:  # keep the last hour of five-minute windows
            del self.flows[old]

    def _station(self, station_id: str) -> dict:
        status = self.stations[station_id]
        info = self.info.get(station_id, {})
        return {
            "id": station_id,
            "name": info.get("name", station_id),
            "lat": info.get("lat"),
            "lon": info.get("lon"),
            "bikes": status["bikes"],
            "ebikes": status["ebikes"],
            "docks": status["docks"],
            "in_service": status["status"] == "IN_SERVICE",
            "last_reported": status["last_reported"],
        }

    def movers(self, limit: int = 8) -> dict:
        """The busiest stations in the most recent closed window."""
        if not self.flows:
            return {"window_end": None, "stations": []}
        window_end = max(self.flows)
        busiest = sorted(
            self.flows[window_end].values(),
            key=lambda f: (-(f["arrivals"] + f["departures"]), f["station_id"]),
        )[:limit]
        return {
            "window_end": window_end,
            "stations": [
                {
                    "id": f["station_id"],
                    "name": self.info.get(f["station_id"], {}).get("name", f["station_id"]),
                    "arrivals": f["arrivals"],
                    "departures": f["departures"],
                }
                for f in busiest
            ],
        }

    def summary(self) -> dict:
        in_service = [s for s in self.stations.values() if s["status"] == "IN_SERVICE"]
        return {
            "stations": len(self.stations),
            "in_service": len(in_service),
            "bikes": sum(s["bikes"] for s in in_service),
            "ebikes": sum(s["ebikes"] for s in in_service),
            "empty": sum(1 for s in in_service if s["bikes"] == 0),
            "full": sum(1 for s in in_service if s["docks"] == 0),
            "events": self.events,
            "latest_report": max((s["last_reported"] for s in self.stations.values()), default=None),
        }

    def delta(self, since: int = 0) -> dict:
        """Everything a client that has seen ``since`` needs to be current."""
        alerts = sorted(self.alerts.values(), key=lambda a: a["since"])
        return {
            "version": self.version,
            "stations": [self._station(i) for i, v in self._changed.items() if v > since],
            "alerts": [
                {**a, "name": self.info.get(a["station_id"], {}).get("name", a["station_id"])}
                for a in alerts
            ],
            "movers": self.movers(),
            "summary": self.summary(),
        }
