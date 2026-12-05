# Downloads the OpenAQ archive for the period after Part 1, to replay it as a stream.
# The values are not cleaned here: cleaning is done on the stream.
import io
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
CANDIDATES_CSV = REPO_ROOT / "config" / "openaq_station_candidates.csv"
FULL_OUT = REPO_ROOT / "data" / "raw" / "replay" / "events.csv"
SAMPLE_OUT = REPO_ROOT / "sample" / "events_sample.csv"

ARCHIVE = "https://openaq-data-archive.s3.amazonaws.com/records/csv.gz"
CUTOFF = pd.Timestamp("2026-10-12 22:00:00", tz="UTC")  # last timestamp of Part 1
FIRST_DAY = "2026-10-12"
LAST_DAY = "2026-11-23"
SAMPLE_END = CUTOFF + pd.Timedelta(days=3)


def download_day(task):
    location_id, day = task
    url = f"{ARCHIVE}/locationid={location_id}/year={day:%Y}/month={day:%m}/location-{location_id}-{day:%Y%m%d}.csv.gz"
    response = requests.get(url, timeout=60)
    if response.status_code == 404:  # no data for this station on this day
        return None
    response.raise_for_status()
    return pd.read_csv(io.BytesIO(response.content), compression="gzip", dtype=str)


def main():
    stations = pd.read_csv(CANDIDATES_CSV)["location_id"].unique()
    days = pd.date_range(FIRST_DAY, LAST_DAY)
    tasks = [(location_id, day) for location_id in stations for day in days]
    print("Files to try:", len(tasks))

    results = []
    with ThreadPoolExecutor(max_workers=10) as executor:
        for done, df in enumerate(executor.map(download_day, tasks), start=1):
            if df is not None:
                results.append(df)
            if done % 100 == 0 or done == len(tasks):
                print(f"[PROGRESS] {done}/{len(tasks)} tried, {len(results)} files found", flush=True)
    print("Files downloaded:", len(results))

    events = pd.concat(results, ignore_index=True)
    print("Rows downloaded:", len(events))

    event_time = pd.to_datetime(events["datetime"], utc=True, errors="coerce")
    print("Rows without a readable time:", event_time.isna().sum())
    events["event_time"] = event_time
    events = events[events["event_time"] > CUTOFF]
    print("Rows after the Part 1 cutoff:", len(events))

    # Order of the stream: by event time, across all stations
    events = events.sort_values(["event_time", "location_id", "sensors_id"])
    print("Period:", events["event_time"].min(), "->", events["event_time"].max())
    print("Stations:", events["location_id"].nunique())
    print("Rows at or before the cutoff:", (events["event_time"] <= CUTOFF).sum())

    sample = events[events["event_time"] <= SAMPLE_END]
    for df, path in [(events, FULL_OUT), (sample, SAMPLE_OUT)]:
        path.parent.mkdir(parents=True, exist_ok=True)
        df.drop(columns="event_time").to_csv(path, index=False)
        print("Saved", len(df), "rows to", path.relative_to(REPO_ROOT))


if __name__ == "__main__":
    main()
