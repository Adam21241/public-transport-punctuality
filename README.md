# public-transport-punctuality

How punctual is public transport in Warsaw? A streaming + batch lakehouse that
joins live bus/tram GPS positions with the timetable and weather, computes
delays per line and stop, and serves features for a "how late will it be at
the next stop" model.

> Status: stage 1 - collector streams live to a local Kafka.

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
timestamp = `fetched_at`. Who reads it: Spark Structured Streaming (stage 3) -> bronze Delta table.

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
