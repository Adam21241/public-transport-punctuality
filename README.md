# public-transport-punctuality

How punctual is public transport in Warsaw? A streaming + batch lakehouse that
joins live bus/tram GPS positions with the timetable and weather, computes
delays per line and stop, and serves features for a "how late will it be at
the next stop" model.

> Status: stage 0 - raw data collection.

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
ingestion/
  collector.py        raw GPS collector (polls api.um.warszawa.pl every 10 s)
  collector.service   systemd unit for the collector VM
  .env.example        settings template (copy to .env)
  requirements.txt
```

## Quick start (collector)

```bash
cd ingestion
cp .env.example .env          # fill in ZTM_API_KEY
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python collector.py --once    # one poll, smoke test
python collector.py           # run continuously (Ctrl+C to stop)
```

Output: `data/vehicle_positions/date=YYYY-MM-DD/HH.jsonl.gz` (UTC).

## Design decisions

| Decision | Why |
|---|---|
| Store raw responses, failed polls included | Cleaning belongs to the bronze layer; failures feed data-quality stats. |
| One file per UTC hour, gzipped when closed | ~17k tiny files/day would hurt Spark (small-files problem). |
| Ship only closed `.gz` files | An open file is still being appended to - shipping it would upload a partial file. |
| Secrets and output path via environment / `.env` | Same code on a laptop and on the VM; the API key never lands in git. |
