"""Live map of Bike Share Toronto, fed by the Kafka topics the Flink job writes.

    uvicorn app:app --port 8000
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import urllib.request
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse

from state import State

INFO_URL = "https://tor.publicbikesystem.net/ube/gbfs/v1/en/station_information"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
INFO_FILE = os.environ.get("STATION_INFO_FILE", "")
STATIC = Path(__file__).parent / "static"

log = logging.getLogger("dashboard")
state = State()


def load_station_info() -> dict[str, dict]:
    """Names and coordinates, from the live feed or, failing that, from a saved copy."""
    document = None
    try:
        request = urllib.request.Request(INFO_URL, headers={"User-Agent": "bikeshare-streaming-demo"})
        with urllib.request.urlopen(request, timeout=15) as response:
            document = json.load(response)
    except Exception as error:
        log.warning("station information feed unavailable: %s", error)
        if INFO_FILE and Path(INFO_FILE).exists():
            document = json.loads(Path(INFO_FILE).read_text(encoding="utf-8"))
    stations = (document or {}).get("data", {}).get("stations", [])
    return {
        str(s["station_id"]): {
            "name": s.get("name"),
            "lat": s.get("lat"),
            "lon": s.get("lon"),
            "capacity": s.get("capacity"),
        }
        for s in stations
    }


async def consume() -> None:
    from aiokafka import AIOKafkaConsumer

    handlers = {
        "station-status": state.apply_status,
        "station-flows": state.apply_flow,
        "station-alerts": state.apply_alert,
    }
    while True:
        # No consumer group: every start reads the topics from the beginning and rebuilds the state.
        consumer = AIOKafkaConsumer(
            *handlers, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest", enable_auto_commit=False
        )
        try:
            await consumer.start()
            async for message in consumer:
                try:
                    handlers[message.topic](json.loads(message.value))
                except (ValueError, KeyError) as error:
                    log.warning("skipping bad record on %s: %s", message.topic, error)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.warning("kafka unavailable, retrying: %s", error)
            await asyncio.sleep(3)
        finally:
            with suppress(Exception):
                await consumer.stop()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logging.basicConfig(level=logging.INFO)
    state.info = await asyncio.to_thread(load_station_info)
    log.info("loaded information for %d stations", len(state.info))
    task = asyncio.create_task(consume())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


app = FastAPI(lifespan=lifespan)


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/snapshot")
def snapshot() -> dict:
    return state.delta()


@app.get("/api/stream")
async def stream() -> StreamingResponse:
    async def events():
        seen = 0
        while True:
            if state.version != seen:
                delta = state.delta(seen)
                seen = delta["version"]
                yield f"data: {json.dumps(delta, separators=(',', ':'))}\n\n"
            else:
                yield ": keep-alive\n\n"
            await asyncio.sleep(2)

    return StreamingResponse(
        events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )
