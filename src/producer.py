# Publishes air-quality events on a Kafka topic, as JSON messages.
#   replay mode: reads a recorded CSV and sends it in order of arrival, at a chosen speed
#   live mode:   polls the OpenAQ API, and records what it receives in a CSV that can be replayed
import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from confluent_kafka import Producer

REPO_ROOT = Path(__file__).resolve().parents[1]
CANDIDATES_CSV = REPO_ROOT / "config" / "openaq_station_candidates.csv"
SAMPLE_CSV = REPO_ROOT / "sample" / "events_sample.csv"
LIVE_CSV = REPO_ROOT / "data" / "raw" / "live" / "events.csv"
API = "https://api.openaq.org/v3"
SECONDS_BETWEEN_CALLS = 2  


def message(event):
    return {
        "location_id": int(event["location_id"]),
        "sensors_id": int(event["sensors_id"]),
        "parameter": event["parameter"],
        "units": event["units"],
        "value": float(event["value"]) if pd.notna(event["value"]) else None,
        "event_time": event["datetime"],
        "arrival_time": event["arrival_time"],
    }


def send(producer, topic, event, malformed=False):
    payload = json.dumps(message(event))
    if malformed:
        payload = payload[:len(payload) // 2]  # cut in the middle: not valid JSON any more
    producer.produce(topic, key=str(event["location_id"]), value=payload.encode())
    producer.poll(0)  # handles delivery reports without waiting


# --- REPLAY ---
def prepare_replay(args):
    events = pd.read_csv(args.file, dtype={"datetime": str})
    event_time = pd.to_datetime(events["datetime"], utc=True)
    rng = np.random.default_rng(args.seed)  # same seed = same errors at each run
    n = len(events)

    if "arrival_time" in events.columns:  # recorded by the live mode: real delays
        events["send_time"] = pd.to_datetime(events["arrival_time"], utc=True)
    else:  # archive: no arrival time, so the delay is simulated (0 to 60 minutes)
        events["send_time"] = event_time + pd.to_timedelta(rng.uniform(0, 60, n), unit="min")

    late = rng.random(n) < args.late
    extra_hours = np.where(late, rng.uniform(1, args.max_late_hours, n), 0)
    events["send_time"] += pd.to_timedelta(extra_hours, unit="h")
    events["malformed"] = rng.random(n) < args.malformed

    copies = events[rng.random(n) < args.duplicates].copy()
    copies["send_time"] += pd.Timedelta(hours=1)
    copies["malformed"] = False

    print(f"Events: {n}, late: {late.sum()}, duplicates added: {len(copies)}, malformed: {events['malformed'].sum()}")
    events = pd.concat([events, copies]).sort_values("send_time", kind="stable")
    events["arrival_time"] = events["send_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return events


def replay(producer, args):
    events = prepare_replay(args)
    sent = 0
    for hour, group in events.groupby(events["send_time"].dt.floor("h")):
        for event in group.to_dict("records"):
            send(producer, args.topic, event, event["malformed"])
        producer.flush()
        sent += len(group)
        print(f"[REPLAY] {hour:%Y-%m-%d %H:%M} UTC: {len(group)} messages, total {sent}", flush=True)
        time.sleep(args.seconds_per_hour)


# --- LIVE ---
def call_api(path):
    time.sleep(SECONDS_BETWEEN_CALLS)
    try:
        response = requests.get(API + path, headers={"X-API-Key": os.environ["OPENAQ_API_KEY"]}, timeout=30)
        response.raise_for_status()
        return response.json()["results"]
    except requests.RequestException as error:
        print("[API ERROR]", path, error, flush=True)
        return []


def live(producer, args):
    if not os.getenv("OPENAQ_API_KEY"):
        raise SystemExit("Set the OPENAQ_API_KEY environment variable first.")
    stations = [int(i) for i in pd.read_csv(CANDIDATES_CSV)["location_id"].unique()]
    if args.max_stations:
        stations = stations[:args.max_stations]

    # "latest" does not give the pollutant and the unit, so read them once per station
    sensors = {}
    for location_id in stations:
        for sensor in call_api(f"/locations/{location_id}/sensors"):
            sensors[sensor["id"]] = sensor["parameter"]
    print("Sensors known:", len(sensors), flush=True)

    LIVE_CSV.parent.mkdir(parents=True, exist_ok=True)
    while True:
        events = []
        for location_id in stations:
            for result in call_api(f"/locations/{location_id}/latest"):
                parameter = sensors.get(result["sensorsId"])
                if parameter is None:
                    continue
                event = {
                    "location_id": location_id,
                    "sensors_id": result["sensorsId"],
                    "datetime": result["datetime"]["utc"],
                    "parameter": parameter["name"],
                    "units": parameter["units"],
                    "value": result["value"],
                    "arrival_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
                send(producer, args.topic, event)
                events.append(event)
        producer.flush()
        if events:
            pd.DataFrame(events).to_csv(LIVE_CSV, mode="a", header=not LIVE_CSV.exists(), index=False)
        print(f"[LIVE] {len(events)} messages sent", flush=True)
        time.sleep(args.poll_minutes * 60)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["replay", "live"], default="replay")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="air-quality")
    # replay
    parser.add_argument("--file", default=str(SAMPLE_CSV))
    parser.add_argument("--seconds-per-hour", type=float, default=1.0, help="real seconds for one hour of data")
    parser.add_argument("--late", type=float, default=0.0, help="share of late events, e.g. 0.05")
    parser.add_argument("--max-late-hours", type=float, default=24.0)
    parser.add_argument("--duplicates", type=float, default=0.0)
    parser.add_argument("--malformed", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    # live
    parser.add_argument("--poll-minutes", type=float, default=15.0)
    parser.add_argument("--max-stations", type=int, default=0, help="0 = all")
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    try:
        replay(producer, args) if args.mode == "replay" else live(producer, args)
    except KeyboardInterrupt:
        print("Stopped.")
    finally:
        producer.flush(10)  


if __name__ == "__main__":
    main()
