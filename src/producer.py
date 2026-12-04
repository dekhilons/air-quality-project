import argparse
import csv
import glob
import gzip
import json
import os
import random
import time
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

TOPIC = "air_quality"
API_URL = "https://api.openaq.org/v3"
REPLAY_DIR = "data/stream_sample/replay"
REPLAY_FILES = "data/stream_sample/replay_files.csv"
LIVE_DIR = "data/stream_sample/live"
MANDATORY_FIELDS = ["location_id", "sensors_id", "datetime", "parameter", "value"]

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["replay", "live"], default="replay")
parser.add_argument("--order", choices=["publication", "event"], default="publication",
                    help="replay: send the files in the order of their publication by OpenAQ, or the measurements in the order of event time")
parser.add_argument("--seconds-per-hour", type=float, default=2, help="replay: real seconds for one hour of the replay clock")
parser.add_argument("--start", help="replay: first UTC event date to send (YYYY-MM-DD)")
parser.add_argument("--end", help="replay: last UTC event date to send (YYYY-MM-DD)")
parser.add_argument("--max-hours", type=int, help="replay: stop after this number of hours of the replay clock")
parser.add_argument("--interval", type=int, default=600, help="live: seconds between two calls of the API")
parser.add_argument("--duration", type=float, default=60, help="live: duration of the run in minutes")
parser.add_argument("--from-file", help="live: send a file recorded in data/stream_sample/live instead of calling the API")
parser.add_argument("--late-fraction", type=float, default=0, help="replay: fraction of measurements sent late")
parser.add_argument("--late-hours", type=int, default=0, help="replay: delay of the late measurements, in hours of the replay clock")
parser.add_argument("--malformed-fraction", type=float, default=0, help="fraction of messages replaced by a malformed one")
parser.add_argument("--duplicate-fraction", type=float, default=0, help="fraction of measurements sent twice")
parser.add_argument("--seed", type=int, default=42)
args = parser.parse_args()

random.seed(args.seed)
bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = Producer({"bootstrap.servers": bootstrap_servers, "client.id": "air-quality-producer"})
producer.list_topics(TOPIC, timeout=10)
print("Kafka:", bootstrap_servers, "topic:", TOPIC)

per_parameter = Counter()
injected = Counter()
event_period = []
clock_hours = []
held_late = defaultdict(list)
arrival_delays = []


def to_time(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")


def delivery_report(err, msg):
    if err is not None:
        print("Delivery failed for key", msg.key(), ":", err)


def publish(message, value=None):
    if value is None:
        value = json.dumps(message).encode("utf-8")
    while True:
        try:
            producer.produce(TOPIC, key=str(message["location_id"]), value=value, callback=delivery_report)
            break
        except BufferError:
            producer.poll(1)
    producer.poll(0)
    per_parameter[message["parameter"]] += 1
    if message["datetime"]:
        if not event_period:
            event_period.extend([message["datetime"], message["datetime"]])
        event_period[0] = min(event_period[0], message["datetime"])
        event_period[1] = max(event_period[1], message["datetime"])
        if args.mode == "replay" and args.order == "publication":
            arrival_delays.append((to_time(event_period[1]) - to_time(message["datetime"])).total_seconds() / 3600)


def send(message):
    if random.random() < args.malformed_fraction:
        if random.random() < 0.5:
            text = json.dumps(message)
            publish(message, text[:len(text) // 2].encode("utf-8"))
            injected["malformed (broken JSON)"] += 1
        else:
            broken = dict(message, injected="malformed")
            del broken[random.choice(MANDATORY_FIELDS)]
            publish(message, json.dumps(broken).encode("utf-8"))
            injected["malformed (missing field)"] += 1
        return
    publish(message)
    if random.random() < args.duplicate_fraction:
        publish(dict(message, injected="duplicate"))
        injected["duplicate"] += 1


def to_number(text, cast):
    try:
        return cast(text)
    except ValueError:
        return text


def replay():
    published = {}
    with open(REPLAY_FILES, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            published[(row["location_id"], row["file_date"].replace("-", ""))] = \
                datetime.fromisoformat(row["last_modified"].replace("Z", "+00:00"))

    files = []
    for path in sorted(glob.glob(REPLAY_DIR + "/locationid=*/*.csv.gz")):
        location_id, file_date = os.path.basename(path).replace(".csv.gz", "").split("-")[1:]
        rows = []
        with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                event_time = datetime.fromisoformat(row["datetime"]).astimezone(timezone.utc)
                if args.start and event_time.date() < date.fromisoformat(args.start):
                    continue
                if args.end and event_time.date() > date.fromisoformat(args.end):
                    continue
                rows.append((event_time, {
                    "location_id": to_number(row["location_id"], int),
                    "sensors_id": to_number(row["sensors_id"], int),
                    "location": row["location"],
                    "datetime": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "lat": to_number(row["lat"], float),
                    "lon": to_number(row["lon"], float),
                    "parameter": row["parameter"],
                    "units": row["units"],
                    "value": to_number(row["value"], float),
                    "source": "replay"
                }))
        if rows:
            rows.sort(key=lambda item: item[0])
            files.append((published[(location_id, file_date)], path, rows))
    if not files:
        raise SystemExit("No measurement in the selected period")

    by_hour = defaultdict(list)
    if args.order == "event":
        for published_at, path, rows in files:
            for event_time, message in rows:
                by_hour[event_time.replace(minute=0, second=0, microsecond=0)].append(message)
    else:
        for published_at, path, rows in sorted(files, key=lambda item: (item[0], item[1])):
            by_hour[published_at.replace(minute=0, second=0, microsecond=0)].extend(message for event_time, message in rows)

    first_hour = min(by_hour)
    hours = [first_hour + timedelta(hours=i) for i in range(int((max(by_hour) - first_hour).total_seconds() // 3600) + 1)]
    print("Order:", args.order, "| files:", len(files), "| measurements in the selected period:",
          sum(len(v) for v in by_hour.values()))
    print("Replay clock in", args.order, "hours:", len(hours), "hours from", hours[0], "to", hours[-1],
          "|", len(by_hour), "hours with measurements")
    if args.max_hours is not None:
        hours = hours[:args.max_hours]
    print("Hours to send:", len(hours), "| speed:", args.seconds_per_hour, "s per hour | expected duration (s):",
          round(len(hours) * args.seconds_per_hour, 1))

    clock = time.time()
    for i, hour in enumerate(hours):
        clock_hours.append(hour)
        for message in by_hour.get(hour, []):
            if random.random() < args.late_fraction:
                held_late[hour + timedelta(hours=args.late_hours)].append(dict(message, injected="late"))
            else:
                send(message)
        for message in held_late.pop(hour, []):
            publish(message)
            injected["late"] += 1
        producer.flush()
        if (i + 1) % 24 == 0:
            print("Sent up to", hour, "| messages:", sum(per_parameter.values()))
        wait = clock + (i + 1) * args.seconds_per_hour - time.time()
        if wait > 0:
            time.sleep(wait)

    for hour in sorted(held_late):
        for message in held_late.pop(hour):
            publish(message)
            injected["late"] += 1
    producer.flush()


def live_messages(latest, sensors):
    for measurement in latest["results"]:
        sensor = sensors.get(measurement.get("sensorsId"), {})
        yield {
            "location_id": measurement.get("locationsId"),
            "sensors_id": measurement.get("sensorsId"),
            "location": None,
            "datetime": (measurement.get("datetime") or {}).get("utc"),
            "lat": (measurement.get("coordinates") or {}).get("latitude"),
            "lon": (measurement.get("coordinates") or {}).get("longitude"),
            "parameter": sensor.get("parameter"),
            "units": sensor.get("units"),
            "value": measurement.get("value"),
            "source": "live"
        }


def add_sensors(response, sensors):
    for sensor in response["results"]:
        sensors[sensor["id"]] = {"parameter": sensor["parameter"]["name"], "units": sensor["parameter"]["units"]}


def get(session, url):
    for attempt in range(5):
        try:
            response = session.get(url, timeout=60)
        except requests.RequestException:
            time.sleep(10)
            continue
        if response.status_code == 429:
            time.sleep(int(response.headers.get("X-Ratelimit-Reset", 60)) + 1)
            continue
        if response.status_code >= 500:
            time.sleep(10)
            continue
        if response.headers.get("X-Ratelimit-Remaining") == "0":
            time.sleep(int(response.headers.get("X-Ratelimit-Reset", 60)) + 1)
        return response
    return None


def live():
    api_key = os.getenv("OPENAQ_API_KEY")
    if not api_key:
        raise SystemExit("Set the OPENAQ_API_KEY environment variable first")
    session = requests.Session()
    session.headers.update({"X-API-Key": api_key})
    with open(REPLAY_FILES, encoding="utf-8") as f:
        station_ids = sorted({int(row["location_id"]) for row in csv.DictReader(f)})
    os.makedirs(LIVE_DIR, exist_ok=True)
    live_file = LIVE_DIR + "/live_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + ".jsonl"
    print("Stations polled:", len(station_ids), "| interval (s):", args.interval, "| duration (min):", args.duration)
    print("Raw responses saved in", live_file)

    sensors = {}
    live_start = time.time()
    poll = 0
    with open(live_file, "w", encoding="utf-8") as out:
        while True:
            poll += 1
            poll_start = time.time()
            endpoints = ["sensors", "latest"] if poll == 1 else ["latest"]
            for location_id in station_ids:
                for endpoint in endpoints:
                    response = get(session, f"{API_URL}/locations/{location_id}/{endpoint}")
                    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    status = None if response is None else response.status_code
                    body = response.json() if status == 200 else None
                    out.write(json.dumps({"poll": poll, "endpoint": endpoint, "location_id": location_id,
                                          "fetched_at": fetched_at, "status": status, "response": body}) + "\n")
                    if body is not None and endpoint == "sensors":
                        add_sensors(body, sensors)
                    if body is not None and endpoint == "latest":
                        for message in live_messages(body, sensors):
                            send(message)
            out.flush()
            producer.flush()
            print("Poll", poll, "done in", round(time.time() - poll_start, 1), "s | messages:", sum(per_parameter.values()))
            if time.time() - live_start + args.interval > args.duration * 60:
                break
            time.sleep(max(0, args.interval - (time.time() - poll_start)))


def live_from_file():
    with open(args.from_file, encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]
    sensors = {}
    for line in lines:
        if line["endpoint"] == "sensors" and line["response"] is not None:
            add_sensors(line["response"], sensors)
    polls = sorted({line["poll"] for line in lines})
    print("Recorded file:", args.from_file, "| polls:", len(polls))
    for i, poll in enumerate(polls):
        for line in lines:
            if line["poll"] == poll and line["endpoint"] == "latest" and line["response"] is not None:
                for message in live_messages(line["response"], sensors):
                    send(message)
        producer.flush()
        print("Poll", poll, "sent | messages:", sum(per_parameter.values()))
        if i < len(polls) - 1:
            time.sleep(args.interval)


run_start = time.time()
try:
    if args.mode == "replay":
        replay()
    elif args.from_file:
        live_from_file()
    else:
        live()
except KeyboardInterrupt:
    print("Stopped with Ctrl+C")
producer.flush()

print("=" * 60)
print("Mode:", args.mode if not args.from_file else "live (from file)")
if args.mode == "replay":
    print("Order:", args.order)
if clock_hours:
    print("Publication period replayed:" if args.order == "publication" else "Event period replayed:",
          clock_hours[0], "to", clock_hours[-1] + timedelta(hours=1), "|", len(clock_hours), "hours of replay clock")
if event_period:
    print("Event period sent:", event_period[0], "to", event_period[1])
print("Messages sent:", sum(per_parameter.values()))
print("Messages per parameter:")
for parameter, count in sorted(per_parameter.items(), key=lambda item: -item[1]):
    print("  ", parameter, count)
print("Late messages:", injected["late"], "| still held (not sent):", sum(len(v) for v in held_late.values()))
print("Malformed messages:", injected["malformed (broken JSON)"] + injected["malformed (missing field)"],
      "(broken JSON:", injected["malformed (broken JSON)"], "| missing field:", injected["malformed (missing field)"], ")")
print("Duplicated messages:", injected["duplicate"])
if arrival_delays:
    delays = sorted(arrival_delays)
    print("Arrival delay in hours (latest event time already sent - event time of the message),", len(delays), "messages:")
    for name, q in [("min", 0), ("median", 0.5), ("p90", 0.9), ("p99", 0.99), ("max", 1)]:
        print("  ", name, round(delays[round(q * (len(delays) - 1))], 1))
print("Run duration (s):", round(time.time() - run_start, 1))
