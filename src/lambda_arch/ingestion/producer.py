"""Producteur Kafka : simule un flux d'événements à partir des jeux de données.

    python -m lambda_arch.ingestion.producer --dataset all --rate 100 --synthetic

Chaîne : fichier source -> événement -> Avro binaire -> topic Kafka.
La cadence (`--rate`) est un nombre d'événements par seconde et par jeu de données.
"""

from __future__ import annotations

import argparse
import itertools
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


def resolve_rows(ds: Dataset, path: Path, synthetic: bool) -> Iterator[dict]:
    """Choisit la source : fichier réel s'il existe, sinon génération synthétique."""
    if not path.exists():
        if not synthetic:
            raise SystemExit(
                f"Fichier introuvable : {path}\n"
                "Téléchargez les données (make download-data) ou ajoutez --synthetic."
            )
        log.info("Génération d'un jeu synthétique pour %s -> %s", ds.name, path)
        (sources.generate_synthetic_taxi if ds.name == "taxi" else sources.generate_synthetic_retail)(path)
    return sources.iter_taxi_rows(path) if ds.name == "taxi" else sources.iter_retail_rows(path)


def stream_dataset(ds: Dataset, path: Path, settings: Settings, args: argparse.Namespace) -> None:
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "linger.ms": 20,  # regroupe de petits envois : meilleur débit
        "compression.type": "lz4",
    })
    schema = parsed_schema(ds)
    rng = random.Random(args.seed)
    interval = 1.0 / args.rate
    sent = 0

    def on_delivery(err, _msg):
        if err is not None:
            log.error("Échec d'envoi (%s) : %s", ds.name, err)

    passes = itertools.count() if args.loop else range(1)
    for _ in passes:
        next_tick = time.monotonic()
        for row in resolve_rows(ds, path, args.synthetic):
            event = build_event(row, utc_now(), args.late_ratio, args.max_delay, args.min_delay, rng)
            while True:
                try:
                    producer.produce(ds.topic, key=partition_key(ds, event),
                                     value=encode(schema, event), on_delivery=on_delivery)
                    break
                except BufferError:  # file d'attente locale pleine : on laisse Kafka l'écouler
                    producer.poll(0.2)
            producer.poll(0)
            sent += 1
            if sent % 1000 == 0:
                log.info("%s : %d événements envoyés", ds.name, sent)
            if args.limit and sent >= args.limit:
                producer.flush()
                log.info("%s : limite atteinte (%d)", ds.name, sent)
                return
            # Régulation de cadence : on vise un événement toutes les `interval` secondes.
            next_tick += interval
            delay = next_tick - time.monotonic()
            if delay > 0:
                time.sleep(delay)
    producer.flush()
    log.info("%s : terminé (%d événements)", ds.name, sent)


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulateur de flux Kafka (Avro).")
    parser.add_argument("--dataset", choices=["taxi", "retail", "all"], default="all")
    parser.add_argument("--rate", type=float, default=50.0, help="événements/seconde par jeu de données")
    parser.add_argument("--limit", type=int, default=0, help="nombre max d'événements par jeu (0 = illimité)")
    parser.add_argument("--loop", action="store_true", help="rejoue le fichier en boucle")
    parser.add_argument("--synthetic", action="store_true", help="génère des données si le fichier est absent")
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
    threads = [threading.Thread(target=stream_dataset, args=(ds, files[ds.name], settings, args), name=ds.name)
               for ds in selected]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
