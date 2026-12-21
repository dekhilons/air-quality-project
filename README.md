# Air-quality-project

Project for the Data Processing and Analytics course (DISS-DPA), in three parts: Part 1 Volume (Spark SQL), Part 2 Velocity (Structured Streaming), Part 3 Variety (GraphFrames).

**Research question:** How do weather conditions and geographical location relate to urban air pollution, and how can we identify monitoring stations that are important for detecting pollution episodes?

## Part 1 - Volume (Spark SQL)

**Sub-question:** How do PM2.5, PM10, NO2 and O3 concentrations vary with location (Paris, inner suburbs, outer suburbs, outside Ile-de-France) and over time, and how are they related to temperature, wind and precipitation?

### Data

| Source | Content | Licence |
|---|---|---|
| [OpenAQ archive](https://registry.opendata.aws/openaq/) | Hourly air-quality measurements, 2018-2026 (about 1.13 GB) | ODC-BY |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | Hourly weather at each station (about 0.96 GB) | CC BY 4.0 |
| [API Géo](https://geo.api.gouv.fr) | Department of each station | Licence Ouverte |

The data is not in the repository. The scripts below download it.

### Requirements

- Python 3.12 ,Java 17 and the AWS CLI (public archive, no account needed) -- for the download scripts, on any OS.
- For the Spark steps (`src/ingestion.py` and the three notebooks): **Java 17 on Mac/Linux**, or **Docker Desktop on Windows**. Native PySpark on Windows needs a native helper (`winutils.exe`) that most setups don't have installed . Docker sidesteps the problem entirely by running Spark inside Linux. `docker-compose.yml` at the repo root defines the `spark` and `jupyter` services used below.

### How to reproduce

The OpenAQ download needs a free API key: create an account on [OpenAQ](https://explore.openaq.org), copy your key, then export it (the variable name is also in `.env.example`, never commit the key):

```bash
export OPENAQ_API_KEY=<your key>
```

**Step 1 -- download the data.** No Spark involved, works the same on any OS:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python scripts/download_openaq.py
python scripts/decompress_openaq.py
python scripts/download_weather.py
python scripts/get_departments.py
```

**Step 2 -- run the Spark pipeline** (`src/ingestion.py`, then `src/cleaning.ipynb`, `src/join.ipynb`, `src/analysis.ipynb` in order).

#### If you're on Mac/Linux

```bash
python src/ingestion.py
```

Then run, in order, with the `.venv` kernel: `src/cleaning.ipynb`, `src/join.ipynb`, `src/analysis.ipynb`.

#### If you're on Windows

Install [Docker Desktop]

`docker-compose.yml` defines two services, both pulled automatically the first time you use them :
- `spark` -- runs `src/ingestion.py` via `spark-submit`, one command, then exits.
- `jupyter` -- a notebook server for the three `.ipynb` steps, stays running until you stop it.

```powershell
docker compose run spark /opt/spark/bin/spark-submit --driver-memory 6g src/ingestion.py
docker compose up jupyter
```

Then open http://localhost:8888/lab and run, in order: `src/cleaning.ipynb`, `src/join.ipynb`, `src/analysis.ipynb`.

One thing to know: `ingestion.py` sets its Spark driver memory *inside* the script (`spark.driver.memory = 4g`), which only takes effect when run as plain `python src/ingestion.py`. 

### Pipeline

| Step | File | What it does | Runs on |
|---|---|---|---|
| Download | `scripts/` | Downloads OpenAQ, weather, and department data | Any OS, no Spark |
| Ingestion | `src/ingestion.py` | Raw CSV to typed Parquet | Mac/Linux: native &middot; Windows: Docker |
| Cleaning | `src/cleaning.ipynb` | Removes invalid stations and values | Mac/Linux: native Jupyter &middot; Windows: Docker Jupyter |
| Join | `src/join.ipynb` | Joins pollution, weather and stations | Mac/Linux: native Jupyter &middot; Windows: Docker Jupyter |
| Analysis | `src/analysis.ipynb` | Spark SQL analysis and figures | Mac/Linux: native Jupyter &middot; Windows: Docker Jupyter |



## Part 2 - Velocity (Structured Streaming)

**Sub-question:** Which stations and regions have pollution episodes in autumn 2026, compared with their own history?

An hour is high when it is above the 90th percentile of the same site, pollutant and local hour in past autumns (2018-2025, without 2020). An episode is at least 4 high hours in 6 hours.

### Data

The OpenAQ API has no data after 23 November 2026, so we replay the OpenAQ archive from 13 October to 23 November 2026, right after the Part 1 period. The first 3 days are in the repository (`sample/events_sample.csv`), as well as the two tables built from Part 1 (`baseline/`). Arrival times are simulated by the producer (0 to 60 minutes after the event).

### How to run

Requirements: Docker Desktop, and Python 3.12 with `pip install -r requirements.txt`.

```bash
# 1. Kafka and the topic
docker compose up -d kafka kafka-init

# 2. The streaming job (Spark UI: http://localhost:4040)
docker compose up streaming

# 3. In another terminal: replay the 3-day sample
python src/producer.py
```

To replay the full 6 weeks:

```bash
python scripts/download_replay.py
python src/producer.py --file data/raw/replay/events.csv --seconds-per-hour 1
```

Useful producer options: `--seconds-per-hour` (speed), `--late 0.05`, `--duplicates 0.02` and `--malformed 0.01` (inject errors). Live mode (`--mode live`) polls the OpenAQ API and needs `OPENAQ_API_KEY`.

Results are written to `output/`. Delete it before a new run, because the checkpoints remember what was already read.

### Analysis

```bash
python scripts/download_weather.py --start-date 2026-10-12 --end-date 2026-11-23 --out-dir data/raw/weather_replay
docker compose up jupyter
```

Then run `src/streaming_analysis.ipynb` at http://localhost:8888/lab. Stop the streaming job first, both need memory.

### Experiments

Each one uses its own topic and output folder. `STREAM` stands for `docker compose run --rm streaming spark-submit --driver-memory 4g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 src/streaming.py`.

```bash
# Watermark: same late events, three thresholds
python src/producer.py --topic late-test --seconds-per-hour 0.01 --late 0.05
STREAM --topic late-test --once --max-per-batch 250 --watermark "1 hour" --output output_wm1h
# then "2 hours" -> output_wm2h and "6 hours" -> output_wm6h

# Restart: one run without stopping, one stopped with Ctrl+C and restarted
python src/producer.py --topic restart-test --seconds-per-hour 0.01
STREAM --topic restart-test --once --max-per-batch 250 --output output_reference
STREAM --topic restart-test --max-per-batch 250 --output output_restart
docker compose run --rm --no-deps streaming spark-submit src/compare_runs.py output_restart output_reference
```

### Files

| File | Role |
|---|---|
| `scripts/download_replay.py` | Downloads the replay period and the sample |
| `src/baseline.py` | Builds `baseline/` from the Part 1 tables |
| `src/producer.py` | Sends the events to Kafka (replay or live) |
| `src/streaming.py` | Cleans the stream, detects high hours and episode windows |
| `src/compare_runs.py` | Compares two runs (restart experiment) |
| `src/streaming_analysis.ipynb` | Analysis and figures (`figures/part2_*`) |

## Part 3 - Variety (GraphFrames)

**Sub-question:** Do some monitoring stations have their pollution episodes before the others ("sentinel" stations), and which groups of stations share their episodes?

### The graph

Vertices are the monitoring stations. There are two kinds of edges, stored in the column `label`:

| Label | Meaning | Directed | Algorithm |
|---|---|---|---|
| `leads` | episodes start at A, then at B within 6 hours, clearly more often than the other way round | yes | PageRank |
| `shares` | for one pollutant, A and B have at least half of their episode days in common | no | label propagation |

The graph uses the episodes of 2018-2025 without 2020: October-November for NO2, PM10 and PM2.5 (as in Part 2), June-August for O3. The results are checked on 2026: the episodes of the stream (Part 2), and O3 from Part 1.

### Where the attributes come from

| Vertex attribute | Source |
|---|---|
| `id` | OpenAQ `location_id` (Part 1, `stations_clean`). After the merge: the smallest identifier of the place |
| `site_id` | Part 1, rule S4 of `cleaning.ipynb`. Equal to `id` after the merge |
| `station`, `latitude`, `longitude` | OpenAQ (Part 1). After the merge: those of the most recent identifier |
| `commune` | API Géo, from the coordinates (`scripts/get_departments.py`) |
| `region` | Part 1, from the department given by API Géo |

| Edge attribute | Label | Source |
|---|---|---|
| `src`, `dst` | both | Station identifiers |
| `weight` | `leads` | Number of times an episode started at `src`, then at `dst` 1 to 6 hours later |
| `reverse` | `leads` | Number of times `dst` was first |
| `z` | `leads` | `(weight - reverse) / sqrt(weight + reverse)` |
| `no2`, `pm10`, `pm25`, `o3` | `leads` | `weight` split by pollutant |
| `parameter` | `shares` | Pollutant of the edge |
| `shared`, `either` | `shares` | Days when both stations, or at least one of them, had an episode starting |
| `overlap` | `shares` | `shared / either` |

Episodes come from the hourly values of Part 1 (`openaq_clean`) with the rule of Part 2: at least 4 hours in 6 above the 90th percentile of the station. No new dataset is used, so the licences are those of Part 1.

### Size: one machine or a cluster?

| | Vertices | Edges |
|---|---|---|
| Raw graph (one edge per record) | 105 | 228,694 (127,558 `leads`, 101,136 `shares`) |
| Clean graph | 79 | 569 (270 `leads`, 299 `shares`) |

The clean graph is small: it fits in the memory of one machine, and a single-machine library would be enough for the algorithms (scale-up). Spark is useful before that, to find the episodes in the 8.5 million hourly rows of Part 1. The number of possible edges grows with the square of the number of stations, so a graph of all the stations of OpenAQ could need a cluster (scale-out).

### Data

Everything needed is in the repository, so Parts 1 and 2 do not have to be run again:

- `graph_input/` (about 6 MB): the Part 1 and Part 2 results that the graph uses.
- `baseline/`: the 90th percentiles of Part 2.

### How to run

Requirements: Docker Desktop, with about 6 GB of memory. GraphFrames needs no installation: Spark downloads it when a notebook starts (`graphframes:graphframes:0.8.4-spark3.5-s_2.12`), so an internet connection is needed.

```bash
# 1. Start the service (Jupyter: http://localhost:8889/lab)
docker compose up -d graph

# 2. Build the raw vertices and edges -> graph_output/
docker compose exec graph spark-submit --driver-memory 4g src/build_graph.py
```

3. Open http://localhost:8889/lab and run, in this order, with the kernel "Python 3 (ipykernel)":
   - `src/graph_cleaning.ipynb`
   - `src/graph_analysis.ipynb`

   Shut down the kernel of the first notebook before running the second one, to free its memory.


Stop the service with `docker compose stop graph`.

Only if the results of Parts 1 or 2 change, build `graph_input/` again (needs `data/processed/` and `output/`):

```bash
docker compose exec graph spark-submit --driver-memory 4g src/make_graph_input.py
```

### Files

| File | Role |
|---|---|
| `src/make_graph_input.py` | Copies the Part 1 and Part 2 results needed by the graph into `graph_input/` |
| `src/build_graph.py` | Finds the past episodes and builds the raw vertices and edges |
| `src/graph_cleaning.ipynb` | Data quality rules (graph entity dependencies), repairs and structural cleaning |
| `src/graph_analysis.ipynb` | Degrees, motifs, PageRank, label propagation, sensitivity, check on 2026 (`figures/part3_*`) |
| `src/graph_utils.py` | Functions used by both notebooks |
