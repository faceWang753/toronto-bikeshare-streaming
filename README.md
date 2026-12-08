# toronto-bikeshare-streaming

A real-time pipeline over the public Bike Share Toronto feed. Every change at each of the city's
1,080 stations becomes a Kafka event; an Apache Flink job turns the events into five-minute bike
flows per station and into alerts for stations that have been empty or full for ten minutes; a
live map shows the result.

```
GBFS feed ──▶ producer ──▶ station-status ──▶ Flink job ──▶ station-flows  ──▶ dashboard
(snapshot     (change       (Kafka, keyed     (event time)   station-alerts     (map, SSE)
 every 10 s)   events)       by station)                     late-movements
```

![The dashboard: a map of stations coloured by availability, with open alerts and the busiest stations](docs/dashboard.jpg)

The companion batch project is
[toronto-bikeshare-lakehouse](https://github.com/faceWang753/toronto-bikeshare-lakehouse): the
same system's trip history in a dbt and DuckDB lakehouse. This repository is the streaming half.

## Run it

Needs Docker only.

```bash
make up        # live feed; map on http://localhost:8000, Flink UI on http://localhost:8081
make replay    # the same, fed from the bundled capture at 60x speed
make e2e       # replay the capture and check the job's output against a batch reference
make test      # unit tests (needs Python 3.13 and JDK 21)
```

`make up` starts Redpanda (a Kafka-compatible broker), the producer, a Flink job manager and task
manager running the job in application mode, and the dashboard.

## What makes it a streaming problem

**The feed is a snapshot, not a stream.** Each poll returns every station whether it changed or
not. The [producer](producer/producer.py) keeps the last state per station and emits an event only
on a change, keyed by station id so one station's events stay ordered on one partition. In the
bundled capture, 300 polls of 1,080 stations (324,000 rows) reduce to 3,185 events, 1,080 of which are the
first poll announcing every station.

**Time belongs to the stations.** Each station reports on its own schedule, so the job runs on
event time (`last_reported`), not on when a poll happened to see the change. Watermarks tolerate
two minutes of disorder across stations. A movement that still arrives after its window has closed
goes to a `late-movements` topic instead of being dropped silently.

**"Still empty after ten minutes" is the absence of an event.** A station says nothing while
nothing changes. [`StockoutFunction`](flink-job/src/main/java/io/github/facewang753/bikeshare/StockoutFunction.java)
sets an event-time timer when a station becomes empty or full, and the timer firing is what opens
the alert.

There is a second path, and it is the part worth reading. The watermark trails the newest event,
so a station's recovery can be processed before its timer has fired even though the outage was
long enough. The recovery event's own timestamp proves the duration, so the alert is opened and
resolved on the spot. Without that, alerts would depend on how fast the job happened to be
reading: a replay at full speed would produce fewer alerts than the same data arriving live. The
tests run every alert scenario under two watermark strategies, one that lags and one that advances
on every event, and require identical output.

## How it is tested

| Layer | What is checked |
|---|---|
| Producer, 11 tests | Change detection, per-station time never going backwards, replay pacing |
| Flink job, 23 tests, 20 of them on an embedded cluster | Kafka record format, flows per window, late data to the side output, every alert scenario under both watermark strategies, a randomised run where flows must add up to the net change in bikes per station |
| Dashboard state, 7 tests | State rebuilt from the topics; replayed records change nothing |
| End to end, `make e2e` | The whole stack against a batch reference, below |

The end-to-end check replays a 50-minute capture of the real feed through Kafka and
the Flink job in Docker, then compares the output topics with
[`e2e/reference.py`](e2e/reference.py), a 73-line batch implementation of the same logic that
needs no watermarks or timers because it can see the whole capture at once. On the bundled capture:

```
capture: 3185 events, 1080 stations
  ok   every captured event is on station-status once: 3185 of 3185
  ok   no window was emitted twice
  ok   flows match the reference for every closed window: 1343 station-windows over 12 windows, 9 late movements; 0 differences
  ok   the closed windows contain real traffic: 1897 bikes moved
  ok   no alert was emitted twice
  ok   resolved alerts match the reference: 119 resolved, reference has 119
  ok   every outage past the threshold is open: 400 required, 0 missing
  ok   no alert without an outage behind it: 407 open alerts, 0 unexplained
  ok   dashboard shows every station: 1080 of 1080
  ok   dashboard lists exactly the open alerts: 288 listed, 288 open
all checks passed
```

The comparison is exact, not approximate, and it is built to stay exact despite the one thing that
legitimately varies between runs, which is how far the watermark has advanced when the input ends:

- Flows are compared for every window the job has closed. Movements it set aside as late are added
  back, so the two sides must agree to the bike.
- Alerts for outages that ended must match exactly, since the recovery event proves them. An
  outage still running at the end must be open if the job is known to be past its threshold, and
  no alert may exist without an outage behind it.

## Design decisions

- **Delivery.** The producer is idempotent, so a retried batch is neither duplicated nor
  reordered. The Flink sinks are at-least-once: after a restart from a checkpoint, some output is
  written again. Every output record is identified by its content (a flow by station and window,
  an alert by station, kind and start), and the dashboard keeps the latest record per identity, so
  a redelivery changes nothing. Transactional sinks would give exactly-once at the cost of
  latency equal to the checkpoint interval; for a display that is the wrong trade.
- **State lives in the log.** The dashboard has no database. On start it reads the three topics
  from the beginning and arrives at the same picture.
- **Three partitions on the input topic**, so the job has to handle per-partition watermarks and
  idle partitions rather than getting ordering for free from a single one.
- **A movement is a change in bikes available**, which is a proxy for trips: it also counts
  rebalancing trucks and bikes taken out of service. The README says so because the dashboard
  cannot.

## Limits

- One broker, one task manager, checkpoints in job manager memory. It is a demo topology; the job
  itself is unchanged by pointing `execution.checkpointing.dir` at object storage and adding task
  managers.
- The feed is polled every ten seconds, so two changes at a station within one poll are seen as
  one.
- No schema registry: events are JSON with a fixed shape, and a record that fails to parse is
  logged and skipped.

## Layout

| Path | Role |
|---|---|
| [`producer/`](producer) | Polls the feed, detects changes, writes to Kafka; records and replays captures |
| [`flink-job/`](flink-job) | The Flink job (Java 21, Flink 2.3) and its tests |
| [`dashboard/`](dashboard) | FastAPI service that consumes the topics and serves the map over server-sent events |
| [`e2e/`](e2e) | Batch reference implementation and the end-to-end check |
| [`data/`](data) | A capture of the live feed and the station list, for replay and tests |
