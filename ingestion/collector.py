#!/usr/bin/env python3
"""Raw GPS collector for Warsaw public transport (ZTM, api.um.warszawa.pl).

Every POLL_INTERVAL_S seconds it polls vehicle positions for buses (type=1)
and trams (type=2) and appends each poll *as-is* (no cleaning - that is the
bronze layer's job) as one JSON line to the file for the current UTC hour.
When the hour is over, the file is gzipped atomically; only closed
``*.jsonl.gz`` files are meant to be shipped downstream (azcopy -> Blob).

With --sink both, every vehicle of a successful poll is also sent live to
Kafka, one message per vehicle:
    key:       "bus:1000"  (type + vehicle number -> same partition, kept in order)
    value:     {"fetched_at": "...Z", "vehicle_type": "bus", "vehicle": {...raw API record...}}
    timestamp: fetched_at
The file is written first and stays the source of truth; Kafka is sent
asynchronously, so a Kafka outage never stops or slows down collection.

Layout (UTC, Hive-style partition):
    $OUTPUT_DIR/vehicle_positions/date=2026-11-30/08.jsonl      <- current hour, open
    $OUTPUT_DIR/vehicle_positions/date=2026-11-30/07.jsonl.gz   <- closed, ready to ship

One line = one poll of one vehicle type:
    {"fetched_at": "2026-11-30T08:15:10.412Z", "type": 1, "ok": true,
     "attempts": 1, "http_status": 200, "elapsed_ms": 412, "error": null,
     "payload": {"result": [{"Lines": "523", "Lat": 52.23, ...}, ...]}}

Failed polls are written too (ok=false + error) - they feed data-quality stats.

Configuration (environment variables, or a .env file next to this script;
real environment variables win):
    ZTM_API_KEY        required, from https://api.um.warszawa.pl
    OUTPUT_DIR         default ./data
    POLL_INTERVAL_S    default 10
    REQUEST_TIMEOUT_S  default 5
    MAX_ATTEMPTS       default 3 (per poll, backoff 1 s, 2 s, ...)
    HEALTHCHECK_URL    optional, e.g. https://hc-ping.com/<uuid>
    SINK               files (default) | both  (files + live Kafka)
    KAFKA_BOOTSTRAP    default localhost:9092
    KAFKA_TOPIC        default ztm.vehicle_positions

Usage (from the repo root):
    uv run ingestion/collector.py          # run forever
    uv run ingestion/collector.py --once   # single poll, handy for a smoke test
    uv run ingestion/collector.py --sink both   # also stream to Kafka (docker compose up -d)
"""
from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import shutil
import signal
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import requests

API_URL = "https://api.um.warszawa.pl/api/action/busestrams_get/"
RESOURCE_ID = "f2e5503e-927d-4ad3-9500-4ab9e55deb59"
VEHICLE_TYPES = {1: "bus", 2: "tram"}
DATASET = "vehicle_positions"
SINKS = ("files", "both")
HEALTHCHECK_EVERY_S = 60
USER_AGENT = "public-transport-punctuality-collector/1.0 (portfolio project)"

log = logging.getLogger("collector")
STOP = threading.Event()


# --------------------------------------------------------------------------- config
@dataclass(frozen=True)
class Config:
    api_key: str
    output_dir: Path
    interval_s: float
    timeout_s: float
    max_attempts: int
    healthcheck_url: str | None
    sink: str
    kafka_bootstrap: str
    kafka_topic: str

    @classmethod
    def from_env(cls) -> "Config":
        key = os.environ.get("ZTM_API_KEY", "").strip()
        if not key:
            sys.exit("ZTM_API_KEY is not set (environment variable or .env file)")
        return cls(
            api_key=key,
            output_dir=Path(os.environ.get("OUTPUT_DIR", "./data")),
            interval_s=float(os.environ.get("POLL_INTERVAL_S", "10")),
            timeout_s=float(os.environ.get("REQUEST_TIMEOUT_S", "5")),
            max_attempts=max(1, int(os.environ.get("MAX_ATTEMPTS", "3"))),
            healthcheck_url=os.environ.get("HEALTHCHECK_URL") or None,
            sink=os.environ.get("SINK", "files").strip().lower(),
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            kafka_topic=os.environ.get("KAFKA_TOPIC", "ztm.vehicle_positions"),
        )


def load_dotenv(path: Path) -> None:
    """Minimal KEY=VALUE loader, so the only dependency stays `requests`."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


# --------------------------------------------------------------------------- fetching
def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(ts: datetime) -> str:
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def redact(text: str, secret: str) -> str:
    """requests puts the full URL (with apikey=...) into exception messages."""
    return text.replace(secret, "***") if secret else text


def fetch(session: requests.Session, cfg: Config, vehicle_type: int) -> tuple[dict, datetime]:
    """One poll for one vehicle type, with retries. Never raises.

    The API sometimes answers HTTP 200 with an error *string* in "result"
    instead of a list of vehicles - that counts as a failure and is retried.
    """
    params = {"resource_id": RESOURCE_ID, "apikey": cfg.api_key, "type": vehicle_type}
    for attempt in range(1, cfg.max_attempts + 1):
        record: dict = {"fetched_at": None, "type": vehicle_type, "ok": False,
                        "attempts": attempt, "http_status": None, "elapsed_ms": None,
                        "error": None, "payload": None}
        started = time.monotonic()
        try:
            resp = session.get(API_URL, params=params, timeout=cfg.timeout_s)
            record["http_status"] = resp.status_code
            try:
                body = resp.json()
            except ValueError:
                record["payload"] = resp.text[:2000]
                record["error"] = "non-JSON response"
            else:
                record["payload"] = body
                result = body.get("result") if isinstance(body, dict) else None
                if resp.ok and isinstance(result, list):
                    record["ok"] = True
                else:
                    record["error"] = f"unexpected result: {str(result)[:200]}"
        except requests.RequestException as exc:
            record["error"] = redact(f"{type(exc).__name__}: {exc}", cfg.api_key)

        fetched = utc_now()
        record["fetched_at"] = iso(fetched)
        record["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        if record["ok"] or attempt == cfg.max_attempts or STOP.is_set():
            return record, fetched
        STOP.wait(2 ** (attempt - 1))  # backoff: 1 s, 2 s, 4 s ...
    raise AssertionError("unreachable")


# --------------------------------------------------------------------------- writing
def gzip_file(src: Path) -> None:
    """src.jsonl -> src.jsonl.gz, atomically (tmp + rename), then drop src.

    Idempotent: if we crash half-way, the next run simply redoes it.
    """
    dst = src.with_name(src.name + ".gz")
    tmp = src.with_name(src.name + ".gz.tmp")
    try:
        with src.open("rb") as fin, gzip.open(tmp, "wb", compresslevel=6) as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 1024)
        os.replace(tmp, dst)
        src.unlink()
        log.info("closed %s/%s (%.1f MB gz)", dst.parent.name, dst.name, dst.stat().st_size / 1e6)
    except Exception:  # keep the raw file; next start will retry
        log.exception("failed to gzip %s", src)
        tmp.unlink(missing_ok=True)


def ensure_newline_at_end(path: Path) -> None:
    """After a crash the last line may be cut off; start a fresh line after it
    so a torn record stays a single (corrupt) line instead of merging with the next."""
    if not path.exists() or path.stat().st_size == 0:
        return
    with path.open("rb+") as fh:
        fh.seek(-1, os.SEEK_END)
        if fh.read(1) != b"\n":
            fh.write(b"\n")


class HourlyWriter:
    def __init__(self, output_dir: Path) -> None:
        self.root = output_dir / DATASET
        self._path: Path | None = None
        self._fh = None
        self._jobs: list[threading.Thread] = []

    def path_for(self, ts: datetime) -> Path:
        return self.root / f"date={ts:%Y-%m-%d}" / f"{ts:%H}.jsonl"

    def write(self, record: dict, ts: datetime) -> None:
        path = self.path_for(ts)
        if path != self._path:
            self._switch_to(path)
        # one write() call per line keeps torn writes to at most one line
        self._fh.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
        self._fh.flush()

    def _switch_to(self, path: Path) -> None:
        previous = self._path
        self._close_handle()
        if previous is not None and previous.exists():
            self._gzip_in_background(previous)  # don't block polling
        path.parent.mkdir(parents=True, exist_ok=True)
        ensure_newline_at_end(path)
        self._fh = path.open("a", encoding="utf-8")
        self._path = path

    def close_stale(self, now: datetime) -> None:
        """On start-up: gzip leftovers from earlier hours (e.g. after a crash/reboot)."""
        current = self.path_for(now)
        for path in sorted(self.root.glob("date=*/*.jsonl")):
            if path != current:
                gzip_file(path)

    def _gzip_in_background(self, path: Path) -> None:
        self._jobs = [j for j in self._jobs if j.is_alive()]
        job = threading.Thread(target=gzip_file, args=(path,), name=f"gzip-{path.name}")
        job.start()
        self._jobs.append(job)

    def _close_handle(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def close(self) -> None:
        """Current hour stays as .jsonl - the next run keeps appending to it."""
        self._close_handle()
        for job in self._jobs:
            job.join()


# --------------------------------------------------------------------------- kafka
class KafkaSink:
    """Live copy of successful polls to Kafka, one message per vehicle.

    Fully asynchronous: produce() only queues locally; librdkafka delivers and
    retries in the background (for message.timeout.ms). If the local queue is
    full - Kafka down for a long time - messages are dropped and counted rather
    than blocking the polling loop: the hourly file has them anyway.
    """

    LOG_EVERY_S = 60

    def __init__(self, bootstrap: str, topic: str, producer=None) -> None:
        if producer is None:
            from confluent_kafka import Producer  # only needed with --sink both

            producer = Producer({
                "bootstrap.servers": bootstrap,
                "client.id": "ztm-collector",
                "enable.idempotence": True,  # no duplicates on retries
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "lz4",
                "message.timeout.ms": 300_000,  # keep retrying for 5 min
            })
            self._check_topic(producer, bootstrap, topic)
        self.producer, self.topic = producer, topic
        self.delivered = self.failed = self.dropped = 0
        self._last_log = 0.0

    @staticmethod
    def _check_topic(producer, bootstrap: str, topic: str) -> None:
        """Warn early, but never stop collecting because of Kafka."""
        try:
            meta = producer.list_topics(topic, timeout=5)
            err = meta.topics[topic].error
            if err is not None:
                log.error("Kafka topic %r not available (%s) - run `docker compose up -d`. "
                          "Files are still written.", topic, err)
        except Exception as exc:  # noqa: BLE001 - any client error is just a warning here
            log.warning("Kafka at %s not reachable yet (%s); will keep retrying. Files are still written.",
                        bootstrap, exc)

    def _on_delivery(self, err, _msg) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            self._log_problems(f"last error: {err}")

    def _log_problems(self, detail: str) -> None:
        now = time.monotonic()
        if now - self._last_log >= self.LOG_EVERY_S:
            self._last_log = now
            log.warning("Kafka: %d delivered, %d failed, %d dropped (%s)",
                        self.delivered, self.failed, self.dropped, detail)

    def send_poll(self, record: dict) -> int:
        """Queue every vehicle of one poll; returns how many were queued."""
        if not record["ok"]:
            return 0  # failed polls stay in the file only
        vehicle_type = VEHICLE_TYPES.get(record["type"], str(record["type"]))
        ts_ms = int(datetime.fromisoformat(record["fetched_at"].replace("Z", "+00:00")).timestamp() * 1000)
        queued = 0
        for vehicle in record["payload"]["result"]:
            value = json.dumps(
                {"fetched_at": record["fetched_at"], "vehicle_type": vehicle_type, "vehicle": vehicle},
                ensure_ascii=False, separators=(",", ":"),
            ).encode()
            try:
                self.producer.produce(self.topic, key=f"{vehicle_type}:{vehicle.get('VehicleNumber')}",
                                      value=value, timestamp=ts_ms, on_delivery=self._on_delivery)
                queued += 1
            except BufferError:
                self.dropped += 1
        if self.dropped:
            self._log_problems("local queue full - is Kafka down?")
        self.producer.poll(0)  # serve delivery callbacks
        return queued

    def close(self) -> None:
        remaining = self.producer.flush(10)
        log.info("Kafka: %d delivered, %d failed, %d dropped, %d undelivered at shutdown",
                 self.delivered, self.failed, self.dropped, remaining)


# --------------------------------------------------------------------------- main loop
class Healthcheck:
    def __init__(self, url: str | None, session: requests.Session) -> None:
        self.url, self.session, self.last = url, session, 0.0

    def ping(self) -> None:
        if not self.url or time.monotonic() - self.last < HEALTHCHECK_EVERY_S:
            return
        try:
            self.session.get(self.url, timeout=5)
            self.last = time.monotonic()
        except requests.RequestException as exc:
            log.warning("healthcheck ping failed: %s", type(exc).__name__)


def summary(record: dict) -> str:
    name = VEHICLE_TYPES[record["type"]]
    if record["ok"]:
        return f"{name}: {len(record['payload']['result'])} veh {record['elapsed_ms']} ms"
    return f"{name}: FAIL after {record['attempts']}x ({record['error']})"


def run(cfg: Config, once: bool) -> None:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    writer = HourlyWriter(cfg.output_dir)
    health = Healthcheck(cfg.healthcheck_url, session)
    kafka = KafkaSink(cfg.kafka_bootstrap, cfg.kafka_topic) if cfg.sink == "both" else None
    writer.close_stale(utc_now())
    log.info("collecting every %.0f s into %s%s", cfg.interval_s, writer.root.resolve(),
             f" and Kafka {cfg.kafka_bootstrap}/{cfg.kafka_topic}" if kafka else "")

    next_tick = time.monotonic()
    try:
        while not STOP.is_set():
            records = []
            sent = 0
            for vehicle_type in VEHICLE_TYPES:
                record, fetched = fetch(session, cfg, vehicle_type)
                writer.write(record, fetched)  # file first: it is the source of truth
                if kafka:
                    sent += kafka.send_poll(record)
                records.append(record)
            log.info(" | ".join(summary(r) for r in records) + (f" | kafka +{sent}" if kafka else ""))
            if all(r["ok"] for r in records):
                health.ping()
            if once:
                break

            # fixed grid (no drift); if a slow poll overran, skip missed ticks
            next_tick += cfg.interval_s
            behind = time.monotonic() - next_tick
            if behind > 0:
                skipped = int(behind // cfg.interval_s) + 1
                log.warning("poll took too long, skipping %d tick(s)", skipped)
                next_tick += skipped * cfg.interval_s
            STOP.wait(max(0.0, next_tick - time.monotonic()))
    finally:
        writer.close()
        if kafka:
            kafka.close()
        log.info("stopped")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="single poll, then exit")
    parser.add_argument("--sink", choices=SINKS, help="files (default) or both = files + live Kafka")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(Path(__file__).resolve().with_name(".env"))
    if args.sink:
        os.environ["SINK"] = args.sink
    cfg = Config.from_env()
    if cfg.sink not in SINKS:
        sys.exit(f"SINK must be one of {SINKS}, got {cfg.sink!r}")

    for sig in (signal.SIGINT, signal.SIGTERM):  # systemd stop / Ctrl+C
        signal.signal(sig, lambda *_: STOP.set())
    run(cfg, args.once)


if __name__ == "__main__":
    main()
