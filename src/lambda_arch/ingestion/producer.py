"""Producteur Kafka à partir des jeux de données réels téléchargés.

    python -m lambda_arch.ingestion.producer --dataset all --rate 50 --loop

Le producteur conserve sa position dans ``/data/checkpoints/producer``. Un
redémarrage reprend donc au prochain rang de chaque fichier source au lieu de
rejouer depuis la première ligne.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import threading
import time
from pathlib import Path
from typing import Iterator

from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS, Dataset
from lambda_arch.ingestion import sources
from lambda_arch.ingestion.events import build_event, encode, parsed_schema, partition_key, utc_now

log = logging.getLogger("producer")


def resolve_rows(ds: Dataset, path: Path) -> Iterator[dict]:
    """Read a required real source file; never generate replacement data."""
    if not path.exists():
        raise SystemExit(
            f"Fichier réel introuvable pour {ds.name}: {path}\n"
            "Exécutez d'abord: make download-data"
        )
    log.info("dataset=%s source=real path=%s", ds.name, path)
    return sources.iter_taxi_rows(path) if ds.name == "taxi" else sources.iter_retail_rows(path)


def _source_signature(path: Path) -> dict[str, int]:
    stat = path.stat()
    return {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def _cursor_path(settings: Settings, ds: Dataset) -> Path:
    return settings.checkpoint_dir("producer") / f"{ds.name}.json"


def _load_cursor(settings: Settings, ds: Dataset, path: Path) -> tuple[int, int]:
    """Return (replay pass, next source row), resetting only for a new file."""
    cursor_path = _cursor_path(settings, ds)
    if not cursor_path.exists():
        return 0, 0
    try:
        saved = json.loads(cursor_path.read_text(encoding="utf-8"))
        if saved.get("source") != _source_signature(path):
            log.info("dataset=%s source modifiée: reprise à la première ligne", ds.name)
            return 0, 0
        return int(saved.get("pass", 0)), int(saved.get("row", 0))
    except (OSError, ValueError, TypeError, KeyError):
        log.warning("curseur illisible pour %s: reprise à la première ligne", ds.name)
        return 0, 0


def _save_cursor(settings: Settings, ds: Dataset, path: Path, pass_no: int, row: int) -> None:
    cursor_path = _cursor_path(settings, ds)
    cursor_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"source": _source_signature(path), "pass": pass_no, "row": row}
    tmp = cursor_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    tmp.replace(cursor_path)


def stream_dataset(ds: Dataset, path: Path, settings: Settings, args: argparse.Namespace) -> None:
    from confluent_kafka import Producer

    # Validate before starting a Kafka producer so a missing real source fails clearly.
    if not path.exists():
        resolve_rows(ds, path)
    producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    schema = parsed_schema(ds)
    interval = 1.0 / args.rate
    sent = 0
    pass_no, first_row = _load_cursor(settings, ds, path)
    log.info("dataset=%s reprise pass=%d row=%d", ds.name, pass_no, first_row)

    def on_delivery(err, _msg):
        if err is not None:
            log.error("Échec d'envoi (%s) : %s", ds.name, err)

    while True:
        next_tick = time.monotonic()
        for row_index, row in enumerate(resolve_rows(ds, path)):
            if row_index < first_row:
                continue
            event = build_event(
                row, utc_now(), args.late_ratio, args.max_delay, args.min_delay,
                # Stable randomness makes a resumed row use the same late-event choice.
                rng=random.Random(f"{args.seed}:{ds.name}:{pass_no}:{row_index}"),
            )
            # Stable identity prevents a crash/retry window from becoming a new event.
            event["event_id"] = f"{ds.name}:{pass_no}:{row_index}"
            while True:
                try:
                    producer.produce(ds.topic, key=partition_key(ds, event),
                                     value=encode(schema, event), on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.2)
            producer.poll(0)
            sent += 1
            _save_cursor(settings, ds, path, pass_no, row_index + 1)
            if sent % 1000 == 0:
                log.info("%s : %d événements envoyés (pass=%d row=%d)", ds.name, sent, pass_no, row_index + 1)
            if args.limit and sent >= args.limit:
                producer.flush()
                log.info("%s : limite atteinte (%d)", ds.name, sent)
                return
            next_tick += interval
            delay = next_tick - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        if not args.loop:
            producer.flush()
            log.info("%s : source terminée (%d événements)", ds.name, sent)
            return
        pass_no += 1
        first_row = 0
        _save_cursor(settings, ds, path, pass_no, first_row)
        log.info("%s : nouveau passage %d", ds.name, pass_no)


def main() -> None:
    parser = argparse.ArgumentParser(description="Producteur Kafka de données réelles (Avro).")
    parser.add_argument("--dataset", choices=["taxi", "retail", "all"], default="all")
    parser.add_argument("--rate", type=float, default=50.0, help="événements/seconde par jeu de données")
    parser.add_argument("--limit", type=int, default=0, help="nombre max d'événements par lancement (0 = illimité)")
    parser.add_argument("--loop", action="store_true", help="reprend les passages successifs du fichier")
    parser.add_argument("--late-ratio", type=float, default=0.03, help="part d'événements tardifs simulés")
    parser.add_argument("--min-delay", type=float, default=90.0, help="retard minimal des événements tardifs (s)")
    parser.add_argument("--max-delay", type=float, default=180.0, help="retard maximal des événements tardifs (s)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bootstrap", help="surcharge KAFKA_BOOTSTRAP")
    parser.add_argument("--taxi-file", default=None)
    parser.add_argument("--retail-file", default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    if args.bootstrap:
        settings = Settings(**{**settings.__dict__, "kafka_bootstrap": args.bootstrap})

    raw = settings.data_dir / "source"
    files = {
        "taxi": Path(args.taxi_file) if args.taxi_file else raw / "yellow_tripdata.parquet",
        "retail": Path(args.retail_file) if args.retail_file else raw / "online_retail.csv",
    }
    selected = list(DATASETS.values()) if args.dataset == "all" else [DATASETS[args.dataset]]
    for ds in selected:
        if not files[ds.name].exists():
            raise SystemExit(
                f"Fichier réel introuvable pour {ds.name}: {files[ds.name]}\n"
                "Exécutez d'abord: make download-data"
            )
    threads = [threading.Thread(target=stream_dataset, args=(ds, files[ds.name], settings, args), name=ds.name)
               for ds in selected]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
