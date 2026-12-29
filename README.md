# public-transport-punctuality

How punctual is public transport in Warsaw? A streaming + batch lakehouse that
joins live bus/tram GPS positions with the timetable and weather, computes
delays per line and stop, and serves features for a "how late will it be at
the next stop" model.

> Status: iteration 1 (local) - Spark streams Kafka into a bronze Delta table.

## Timetable and weather

```bash
uv run --group spark batch/reference_data.py   # same JAVA_HOME as above
```

Writes `data/lake/reference/{routes,stops,trips,stop_times,calendar*,weather}`, one snapshot per day.
The published timetable only looks forward, so run it on every day you collect GPS data.
Sources: [mkuran.pl GTFS](https://mkuran.pl/gtfs/) (brigade = `block_short_name`),
[Open-Meteo](https://open-meteo.com/).

## Delays

```bash
uv run --group spark batch/delays.py
```

Writes `data/lake/silver/stop_arrivals`: for every stop of a line + brigade, the GPS reading
closest to the stop (up to 100 m, scheduled time -10/+30 min, vehicle moving in the trip's
direction - the platform across the street does not count) and its delay in seconds.
Limits: the first stop of a trip is skipped (vehicles wait there), larger delays are not
matched, and only days that have a timetable snapshot are covered.

## Dashboard, and a whole day of data

```bash
uv run --group dashboard streamlit run dashboard/app.py
```

To collect for a day (laptop plugged in, lid open), after `docker compose up -d` and
`reference_data.py`:

```bash
caffeinate -i uv run ingestion/collector.py --sink both   # terminal 1
uv run --group spark streaming/bronze.py                  # terminal 2
uv run --group dashboard streamlit run dashboard/app.py   # terminal 3
uv run --group spark batch/delays.py                      # terminal 4, whenever you want fresh numbers
```

Then press "Odśwież" in the dashboard.

## Planned architecture

```
ZTM vehicle positions API ──► Kafka ──► Spark Structured Streaming ──► Delta bronze/silver/gold
timetable (daily) + weather (Open-Meteo) ──► batch ──────────────────────┘
                                               └─► delay analytics, point-in-time training set, feature store
```

Stack: Databricks (Unity Catalog, Lakeflow, Feature Store), Delta Lake, Kafka,
Azure, Terraform, Databricks Asset Bundles + GitHub Actions.

## Repository layout

```
pyproject.toml        Python version + dependencies (managed with uv)
docker-compose.yml    local Kafka (KRaft) + topic setup + Kafka UI
ingestion/
  collector.py        raw GPS collector (polls api.um.warszawa.pl every 10 s)
  .env.example        settings template (copy to .env)
streaming/
  bronze.py           Kafka -> Delta: raw readings without repeats
batch/
  reference_data.py   daily timetable (GTFS) + weather -> Delta
  delays.py           actual vs scheduled time at every stop -> Delta
dashboard/
  app.py              Streamlit dashboard over the delays table
infra/
  bootstrap.sh        one-time: storage for Terraform remote state
  collector/          Terraform: VM, ADLS Gen2, Key Vault, "no new data" alert
    vm/               scripts and systemd units installed on the VM by cloud-init
```

## Quick start (collector)

Requires [uv](https://docs.astral.sh/uv/) (`brew install uv`); it installs Python 3.12 itself if missing.

```bash
uv sync                                   # creates .venv with Python 3.12 + dependencies
cp ingestion/.env.example ingestion/.env  # fill in ZTM_API_KEY
uv run ingestion/collector.py --once      # one poll, smoke test
uv run ingestion/collector.py             # run continuously (Ctrl+C to stop)
```

Output: `data/vehicle_positions/date=YYYY-MM-DD/HH.jsonl.gz` (UTC), relative to the
directory you run it from; set `OUTPUT_DIR` in `.env` to change it.

## Local streaming (Kafka)

Requires Docker Desktop.

```bash
docker compose up -d                          # Kafka + topic ztm.vehicle_positions + UI
uv run ingestion/collector.py --sink both     # hourly files as before + live messages to Kafka
open http://localhost:8080                    # browse messages in Kafka UI
docker compose down                           # stop (add -v to delete the messages)
```

Each message is one vehicle reading: key `bus:1000`, value `{"fetched_at", "vehicle_type", "vehicle": {raw API record}}`,
timestamp = `fetched_at`. Who reads it: the bronze job below.

## Bronze table (Spark)

Requires Java 17 (`brew install openjdk@17`) and the local Kafka above.

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
uv run --group spark streaming/bronze.py --once   # catch up with Kafka and exit
uv run --group spark streaming/bronze.py          # keep running, new batch every 10 s
```

Output: `data/lake/bronze/vehicle_positions` (Delta). To rebuild from scratch,
delete `data/lake/` - Kafka keeps the messages for 7 days.

## Timetable and weather

```bash
uv run --group spark batch/reference_data.py   # same JAVA_HOME as above
```

Writes `data/lake/reference/{routes,stops,trips,stop_times,calendar*,weather}`, one snapshot per day.
The published timetable only looks forward, so run it on every day you collect GPS data.
Sources: [mkuran.pl GTFS](https://mkuran.pl/gtfs/) (brigade = `block_short_name`),
[Open-Meteo](https://open-meteo.com/).

## Delays

```bash
uv run --group spark batch/delays.py
```

Writes `data/lake/silver/stop_arrivals`: for every stop of a line + brigade, the GPS reading
closest to the stop (up to 100 m, scheduled time -10/+30 min, vehicle moving in the trip's
direction - the platform across the street does not count) and its delay in seconds.
Limits: the first stop of a trip is skipped (vehicles wait there), larger delays are not
matched, and only days that have a timetable snapshot are covered.

## Dashboard, and a whole day of data

```bash
uv run --group dashboard streamlit run dashboard/app.py
```

To collect for a day (laptop plugged in, lid open), after `docker compose up -d` and
`reference_data.py`:

```bash
caffeinate -i uv run ingestion/collector.py --sink both   # terminal 1
uv run --group spark streaming/bronze.py                  # terminal 2
uv run --group dashboard streamlit run dashboard/app.py   # terminal 3
uv run --group spark batch/delays.py                      # terminal 4, whenever you want fresh numbers
```

Then press "Odśwież" in the dashboard.

## Plan

| Iteration | Steps |
|---|---|
| 1 - everything local | Kafka · bronze table · timetable + weather · delays · results + dashboard |
| 2 - cloud | Terraform (Databricks serverless + Event Hubs) · deploy the same code · CI/CD · monitoring |

Streaming runs continuously on the laptop; in the cloud the same Structured Streaming
code will run as a scheduled job (`availableNow`), because punctuality statistics do
not need second-level latency and an always-on cluster costs far more.

## Design decisions

| Decision | Why |
|---|---|
| Store raw responses, failed polls included | Cleaning belongs to the bronze layer; failures feed data-quality stats. |
| One file per UTC hour, gzipped when closed | ~17k tiny files/day would hurt Spark (small-files problem). |
| Ship only closed `.gz` files | An open file is still being appended to - shipping it would upload a partial file. |
| Secrets and output path via environment / `.env` | Same code on a laptop and on the VM; the API key never lands in git. |
| Collector writes the file first, then Kafka (async) | Files are the source of truth and the archive for re-processing; a Kafka outage never stops collection. |
| One Kafka message per vehicle, key = `type:vehicle_number` | Readings of one vehicle stay in one partition, in order - needed for per-vehicle delay logic. |
| Message timestamp = `fetched_at` | Downstream streaming jobs get a consistent event-time field. |
| Topics created explicitly, auto-create disabled | A typo in a topic name fails loudly instead of creating a new topic. |
| Bronze drops repeated readings (vehicle + GPS time) | Polling returns the same position more than once; repeats would look like a standing vehicle. |
| Polling interval stays at 10 s | Measured: polling every 20 s would have captured only 56% of the readings in one sample. |
