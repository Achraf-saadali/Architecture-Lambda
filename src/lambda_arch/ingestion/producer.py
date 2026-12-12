"""Producteur Kafka du fichier réel Online Retail, rejoué en boucle."""
from __future__ import annotations
import argparse
import json
import logging
import random
import time
from pathlib import Path
from typing import Iterator
from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL
from lambda_arch.ingestion import sources
from lambda_arch.ingestion.download import download_retail
from lambda_arch.ingestion.events import build_event, encode, parsed_schema, partition_key, utc_now

log = logging.getLogger("producer")

def resolve_source(path: Path) -> Iterator[dict]:
    if not path.exists():
        try:
            download_retail(path)
        except Exception as exc:
            raise SystemExit(f"Fichier réel Online Retail introuvable et téléchargement échoué : {exc}") from exc
    log.info("DONNÉES RÉELLES : %s (%d octets)", path, path.stat().st_size)
    return sources.iter_retail_rows(path)

def _source_signature(path: Path) -> dict[str, int]:
    stat = path.stat()
    return {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns}

def _load_cursor(settings: Settings, path: Path) -> tuple[int, int]:
    cursor = settings.checkpoint_dir("producer") / "retail.json"
    if not cursor.exists():
        return 0, 0
    try:
        saved = json.loads(cursor.read_text(encoding="utf-8"))
        if saved.get("source") != _source_signature(path):
            return 0, 0
        return int(saved.get("pass", 0)), int(saved.get("row", 0))
    except (OSError, ValueError, TypeError, KeyError):
        return 0, 0

def _save_cursor(settings: Settings, path: Path, pass_no: int, row: int) -> None:
    cursor = settings.checkpoint_dir("producer") / "retail.json"
    cursor.parent.mkdir(parents=True, exist_ok=True)
    tmp = cursor.with_suffix(".tmp")
    tmp.write_text(json.dumps({"source": _source_signature(path), "pass": pass_no, "row": row}), encoding="utf-8")
    tmp.replace(cursor)

def stream_dataset(path: Path, settings: Settings, args: argparse.Namespace) -> None:
    from confluent_kafka import Producer
    resolve_source(path)
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "linger.ms": 20, "compression.type": "lz4"})
    schema = parsed_schema(RETAIL)
    interval = 1.0 / args.rate
    sent = 0
    pass_no, first_row = _load_cursor(settings, path)
    def on_delivery(error, _message):
        if error is not None:
            log.error("Échec d'envoi : %s", error)
    while True:
        next_tick = time.monotonic()
        for row_index, row in enumerate(resolve_source(path)):
            if row_index < first_row:
                continue
            event = build_event(row, utc_now(), args.late_ratio, args.max_delay, args.min_delay,
                                rng=random.Random(f"retail:{pass_no}:{row_index}:{args.seed}"))
            event["event_id"] = f"retail:{pass_no}:{row_index}"
            while True:
                try:
                    producer.produce(RETAIL.topic, key=partition_key(RETAIL, event), value=encode(schema, event), on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.2)
            producer.poll(0)
            sent += 1
            _save_cursor(settings, path, pass_no, row_index + 1)
            if sent % 1000 == 0:
                log.info("%d événements envoyés (pass=%d row=%d)", sent, pass_no, row_index + 1)
            if args.limit and sent >= args.limit:
                producer.flush()
                return
            next_tick += interval
            if (delay := next_tick - time.monotonic()) > 0:
                time.sleep(delay)
        if not args.loop:
            producer.flush()
            return
        pass_no += 1
        first_row = 0
        _save_cursor(settings, path, pass_no, first_row)

def main() -> None:
    parser = argparse.ArgumentParser(description="Producteur Kafka Online Retail (Avro).")
    parser.add_argument("--rate", type=float, default=50.0)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--late-ratio", type=float, default=0.03)
    parser.add_argument("--min-delay", type=float, default=90.0)
    parser.add_argument("--max-delay", type=float, default=180.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--retail-file", default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    stream_dataset(Path(args.retail_file) if args.retail_file else settings.data_dir / "source" / "online_retail.csv", settings, args)

if __name__ == "__main__":
    main()
