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

**Sub-question:** When and where do pollutant concentrations rise above the thresholds in the stream (rolling 24-hour averages), and are these live levels higher than what history (Part 1) predicts for the same station and month?

**Stream:** hourly PM2.5, PM10, NO2 and O3 of 74 stations from the [OpenAQ archive](https://registry.opendata.aws/openaq/) (ODC-BY), from 13 October to 23 November 2026 (a period not used in Part 1). The recorded sample is in `data/stream_sample/` and is replayed with its original timestamps. A live mode calls the [OpenAQ API v3](https://docs.openaq.org), but the API has no data after 23 November 2026.

**Pipeline:** `src/producer.py` -> Kafka topic `air_quality` -> `src/streaming.py` (joined with the Part 1 tables `stations_clean` and `analysis_daily`, which are in the repository) -> Parquet outputs with checkpoints in `data/stream_output/` -> `src/stream_analysis.ipynb`.

### Requirements

- **Recommended:** Docker Desktop only (Mac, Windows or Linux), with at least 4 GB of memory (Settings > Resources). Kafka, the producer, the Spark job and the notebook all run in containers.
- **Native (Mac/Linux):** Docker Desktop (for Kafka), Python 3.12, Java 17, and `pip install -r requirements.txt` in a `.venv`.

### Run with Docker only (recommended)

Same commands in a Mac/Linux terminal and in Windows PowerShell, from the repository folder.

**1. Start Kafka and Jupyter**, then install the Kafka client in the container (again after each `docker compose down`). The first start downloads a few GB of images.

```bash
docker compose up -d kafka create-topic jupyter
docker compose exec jupyter pip install confluent-kafka==2.16.2
```

**2. Terminal 1 - streaming job.** Wait for `Queries started`. The job stops after `--run-minutes`, or cleanly at Ctrl+C.

```bash
docker compose exec -e KAFKA_BOOTSTRAP_SERVERS=kafka:19092 jupyter start.sh python src/streaming.py --run-minutes 40
```

**3. Terminal 2 - producer** (whole sample, about 33 minutes at 2 seconds per hour of data):

```bash
docker compose exec -e KAFKA_BOOTSTRAP_SERVERS=kafka:19092 jupyter start.sh python src/producer.py
```

At the end, the job prints the cleaning counts and writes `data/stream_output/run_metrics_<time>.json`.

**Quick check (about 4 minutes):** job with `--run-minutes 3`, producer with `--max-hours 72 --seconds-per-hour 1`. Expected: 9,221 messages, 8,727 rows in `clean_hourly`, 4,000 windows. A window is written only once the watermark (26 hours) has passed its end, so a replay shorter than two days writes no window.

**Restart from the checkpoint:** run the command of step 2 again (same `--output`). Spark continues after the last committed Kafka offset. Do not start the producer again, or it sends the same messages a second time.

**Reset** (empty topic and outputs):

```bash
docker compose up -d --force-recreate kafka create-topic
docker compose exec jupyter rm -rf data/stream_output
```

**Notebook:** open http://localhost:8888/lab (about one minute after the start) and run `src/stream_analysis.ipynb`.

**Stop everything:** `docker compose down`.

### Run natively (Mac/Linux)

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d kafka create-topic
```

Then, in two terminals with the `.venv` activated: `python src/streaming.py --run-minutes 40`, wait for `Queries started`, then `python src/producer.py`. Reset: `docker compose down`, `docker compose up -d kafka create-topic`, `rm -rf data/stream_output`. Run the notebook with the `.venv` kernel.

Run the notebook in the same environment (Docker or native) as the job, because Spark stores absolute paths in its output metadata.

### Options

All options are listed with `python src/producer.py --help` and `python src/streaming.py --help`. The main ones:

- `producer.py --order publication|event`: replay in the real publication order of the files (default) or in event-time order.
- `producer.py --late-fraction 0.05 --late-hours 48`, `--malformed-fraction 0.01`, `--duplicate-fraction 0.02`: inject late, malformed and duplicated messages.
- `producer.py --mode live --from-file data/stream_sample/live/live_20261202T104823Z.jsonl`: send the recorded API poll. Without `--from-file`, the live mode calls the API and needs `OPENAQ_API_KEY` (Docker: add `-e OPENAQ_API_KEY=<your key>`).
- `streaming.py --watermark "26 hours" --trigger "10 seconds" --output data/stream_output`.

### Experiments of the report

Reset Kafka before each one, start the job, wait for `Queries started`, then start the producer. With Docker, replace `python` by `docker compose exec -e KAFKA_BOOTSTRAP_SERVERS=kafka:19092 jupyter start.sh python`.

| Output | Job (terminal 1) | Producer (terminal 2) |
|---|---|---|
| `full` | `python src/streaming.py --run-minutes 15 --output data/stream_output/full`, then the same with `--run-minutes 30` | `python src/producer.py --malformed-fraction 0.01 --duplicate-fraction 0.02` |
| `wm2_2s`, `wm12_2s`, `wm26_2s` | `python src/streaming.py --run-minutes 10 --watermark "2 hours" --output data/stream_output/wm2_2s` (then 12 and 26 hours) | `python src/producer.py --max-hours 240 --seconds-per-hour 2` |
| `late12`, `late48` | `python src/streaming.py --run-minutes 6 --output data/stream_output/late12` (then `late48`) | `python src/producer.py --max-hours 240 --seconds-per-hour 1 --order event --late-fraction 0.05 --late-hours 12` (then 48) |

Then run `src/stream_analysis.ipynb` (figures `fig8` to `fig10`). It reads `data/stream_output/full`, or `data/stream_output` after the quick check only; experiments not run are shown as `not run`.

### Files of Part 2

| File | Role |
|---|---|
| `src/producer.py` | Replays the sample (or calls the API) and sends the messages to Kafka |
| `src/streaming.py` | Streaming job: outputs `audit`, `clean_hourly` and `windows` |
| `src/stream_analysis.ipynb` | Analysis and figures `fig8` to `fig10` |
| `scripts/download_stream_sample.py`, `scripts/check_stream_sources.py` | Download the sample again, check the newest data of the API and archive |
| `data/stream_sample/` | Recorded sample |
| `docker-compose.yml` | Kafka, topic creation, Jupyter (Spark 3.5) |