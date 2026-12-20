# Air-quality-project

Project for the Data Processing and Analytics course (DISS-DPA), in three parts: Part 1 Volume (Spark SQL), Part 2 Velocity (Structured Streaming), Part 3 Variety (GraphFrames).

**Research question:** How do weather conditions and geographical location relate to urban air pollution, and how can we identify monitoring stations that are important for detecting pollution episodes?

To get the code:

```bash
git clone https://github.com/dekhilons/air-quality-project.git
cd air-quality-project
```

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

To replay the full 6 weeks, follow the final run below.

Useful producer options: `--seconds-per-hour` (speed), `--late 0.05`, `--duplicates 0.02` and `--malformed 0.01` (inject errors). Live mode (`--mode live`) polls the OpenAQ API and needs `OPENAQ_API_KEY`.

Results are written to `output/`. Delete it before a new run, because the checkpoints remember what was already read.

#### Final run

The results of the report, of `src/streaming_analysis.ipynb` and of Part 3 come from this run: the full 6 weeks with the default options (watermark 2 hours, trigger 10 seconds, no injected errors), on an empty topic and without `output/`.

```bash
python scripts/download_replay.py

# 1. Empty topic: "docker compose down" removes the Kafka container and its messages
docker compose down
docker compose up -d kafka kafka-init

# 2. Delete output/ if it exists, then start the streaming job
docker compose up streaming

# 3. In another terminal (about 18 minutes)
python src/producer.py --file data/raw/replay/events.csv --seconds-per-hour 1
```

When to stop the job: the producer ends with the line `... total 215680`. The job reads Kafka every 10 seconds, so wait about one minute, until in each folder of `output/checkpoints/` (`checked`, `clean`, `windows`) the last file of `offsets/` (highest number) ends with `{"air-quality":{"0":215680}}` and `commits/` has a file with the same number. Then stop the job with Ctrl+C in its terminal, and Kafka with `docker compose stop`.

Expected: 215,680 messages in `output/checked`, 98,060 clean events in `output/clean`, 120,837 windows in `output/windows`, of which 5,994 episode windows, merged into 614 episodes (no2 214, pm10 186, pm25 214).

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

**Sub-question:** When stations are linked by how their pollution rises follow each other, which stations are central, which ones rise first, and do they help to detect the episodes of autumn 2026 found in Part 2?

### Graph model

- Vertices: `site` (a monitoring site: station, commune, department, region, coordinates, pollutants) and `department`.
- Edges: `(site)-[in]->(department)`, and `(a)-[follows {pollutant}]->(b)` when rises of `a` often come 1 to 2 hours (the lag) after rises of `b`. A rise (called onset in the code and in the outputs) is the first high hour after a normal hour, with the same high hours as Part 2 (above the 90th percentile of the site, pollutant and local hour), in October-November 2018-2025 without 2020.
- Lift = support / expected: how many times more often `a` follows `b` than by chance (support = rises of `a` 1 to 2 hours after a rise of `b`). Default thresholds: lag 2 hours, support >= 5, lift >= 2.0.
- Rule 1: two locations of the same department closer than 600 m, whose periods overlap by at most 60 days, are the same station and are merged into one site.
- Rule 2: the vertex properties must agree with the edges: the region of a site is the region of its department (2a), and the pollutant of a `follows` edge is measured at both sites (2b). Violations are repaired on the vertices.

The analysis uses motifs (reciprocal and one-way edges, chains), PageRank on all `follows` edges (central stations) and on the one-way edges (sentinel stations), label propagation, a sensitivity analysis (lag 1, 2, 3 hours x lift 1.5 to 3.0), and links with Part 1 (mean levels) and Part 2 (episodes of autumn 2026).

### Requirements

- Docker Desktop with at least 8 GB of memory for its VM: Settings > Resources on Mac; on Windows with WSL 2, add the lines `[wsl2]` and `memory=8GB` to `%UserProfile%\.wslconfig`, then run `wsl --shutdown` (by default WSL 2 gets half of the RAM). Each script runs Spark with 4 GB.
- The Part 1 outputs in `data/processed/`: `stations_clean`, `openaq_clean` and `analysis_hourly` (Part 1 steps 1 and 2, up to `src/join.ipynb`), and `baseline/` (already in the repository).
- The Part 2 outputs in `output/` (final run of Part 2), for section 7 of the analysis and figure 5, which answer the last part of the sub-question (Part 2 episodes). Without them, sections 1 to 6 and figures 1 to 4 still run.

GraphFrames: nothing to install by hand. The `graph` service of `docker-compose.yml` uses the `jupyter/pyspark-notebook:spark-3.5.0` image and downloads `graphframes 0.8.3-spark3.5-s_2.12` from repos.spark-packages.org when it starts, so an internet connection is needed. The commands are the same on Mac, Linux and Windows.

### How to run

Run the four commands from the root of the repository, in this order, one at a time:

```bash
# 1. Reference graph, lag 2 hours (about 1 minute) -> data/graph
docker compose run --rm graph src/graph_build.py

# 2. Same graph with lag 1 hour (about 1 minute) -> data/graph_lag1
docker compose run --rm graph src/graph_build.py --lag 1 --output data/graph_lag1

# 3. Same graph with lag 3 hours (about 1 minute) -> data/graph_lag3
docker compose run --rm graph src/graph_build.py --lag 3 --output data/graph_lag3

# 4. Analysis (about 2 minutes) -> data/graph/results and figures/part3_fig1 to part3_fig5
docker compose run --rm graph src/graph_analysis.py
```

The durations were measured on a laptop with 8 GB for Docker; the first run also downloads the image (a few minutes). Each command first prints the Spark start-up messages (INFO lines); the results start at the line `Parameters:` (steps 1 to 3) or `=== Graph read from data/graph` (step 4). Step 4 overwrites the figures `figures/part3_*` of the repository. Steps 2 and 3 are only used by the sensitivity analysis (section 6 and figure 4). `src/graph_build.py` also accepts `--min-support` and `--min-lift`; `src/graph_analysis.py` accepts `--graph` (default `data/graph`) and `--part2` (default `output`).

### Expected results

| Step | Line printed | Expected |
|---|---|---|
| Rule 1 (step 1) | `Vertices before (locations)`, `Pairs violating the rule`, `Merged vertices`, `Vertices after (sites)` | 105, 17, 16, 89 |
| Candidate `follows` edges (step 1) | `Candidate follows edges (support >= 1, self-pairs included)`, `self-loops`, `Candidate follows edges written` | 7,501; 148 self-loops removed; 7,353 written to `data/graph/candidates` |
| Weak edges (step 1) | `weak edges`, then the table of `follows` edges per pollutant | removed = 3,909, after = 3,533 (3,444 `follows` + 89 `in`); no2 2,010, pm10 879, pm25 555 |
| Rule 2 (step 1) | `Rule 2a: violations found`, `Rule 2b: violations found` | 2a: 0; 2b: 19, repaired = 19, vertices modified = 1 |
| Graph (step 1) | `Vertices by label`, `Edges by label and pollutant` | 18 departments, 76 sites with `in_follows_graph` true, 13 false; `in` 89 |
| Lag 1 (step 2) | `weak edges`, `Rule 2b: violations found`, `Edges by label and pollutant` | after = 3,097; 23; `follows` no2 2,035, pm10 632, pm25 341 (3,008) |
| Lag 3 (step 3) | `weak edges`, `Rule 2b: violations found`, `Edges by label and pollutant` | after = 2,992; 15; `follows` no2 1,615, pm10 784, pm25 504 (2,903) |
| Graph read (step 4) | `Graph: vertices = ..., edges = ...` | 107 vertices, 3,533 edges |
| Motifs (step 4) | first table of section 2, row `all` | 3,444 edges, 2,292 reciprocal, 1,152 one-way, 66.6 % |
| PageRank (step 4) | `Top 10 central stations - all`, `Top 10 sentinel stations - all` | VITRY-SUR-SEINE, GENNEVILLIERS, Evreux Centre; RN6-MELUN, Montargis Les Cites |
| Section 7 (step 4, with Part 2) | `Regional days` | no2 3, pm10 3, pm25 8 |

### Possible problems

- Exit code 137: Docker does not have enough memory. Run one container at a time (stop the streaming job and Jupyter first), or give more memory to Docker.
- Section 7 prints `Part 2 outputs not found`: `output/` does not exist. Run the final run of Part 2, then step 4 again. The other sections and figures 1 to 4 do not need it.
- Section 6 prints `No graph in data/graph_lag1`: run steps 2 and 3 before step 4.
- `output/` can only be read from a container that mounts the repository at `/home/jovyan/work`, like the `graph` service, because the Spark file sink stores these paths in `output/*/_spark_metadata`.

### Files

| File | Role |
|---|---|
| `src/graph_build.py` | Builds the property graph: vertices, `in` and `follows` edges, quality rules, structural cleaning (`data/graph`) |
| `src/graph_analysis.py` | Motifs, PageRank, label propagation, sensitivity, links with Parts 1 and 2, figures (`figures/part3_*`) |
