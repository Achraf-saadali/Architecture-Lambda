"""Configuration centralisée.

Toutes les couches lisent leurs paramètres ici (variables d'environnement avec
des valeurs par défaut adaptées au développement local). Les chemins du
data lake sont également définis une seule fois, ce qui garantit que Spark,
Hive, Airflow et Streamlit parlent des mêmes dossiers.

Arborescence du volume de données (DATA_DIR) :

    lake/raw/<dataset>_events/       master dataset immuable (Avro)      -> Hive externe
    views/batch/<dataset>_minute/    vue batch, fenêtre d'une minute     -> Hive externe (Parquet)
    views/batch/<dataset>_hourly/    vue batch agrégée à l'heure         -> Hive externe (Parquet)
    views/batch/watermark/           curseur de fusion (cutoff) du batch -> Hive externe (Parquet)
    views/speed/<dataset>_minute/    journal des mises à jour temps réel -> Hive externe (Parquet)
    views/serving/consistency/       historique batch vs speed           -> Hive externe (Parquet)
    checkpoints/                     état des requêtes Spark Streaming
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    data_dir: Path
    spark_master: str
    window_duration: str  # taille des fenêtres d'agrégation (identique batch et speed)
    watermark: str  # retard maximal toléré par la speed layer
    speed_trigger: str  # cadence des micro-lots de la speed layer
    archive_trigger: str  # cadence d'écriture du master dataset
    starting_offsets: str  # earliest | latest

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
            data_dir=Path(os.environ.get("DATA_DIR", "./data")).resolve(),
            spark_master=os.environ.get("SPARK_MASTER", "local[2]"),
            window_duration=os.environ.get("WINDOW_DURATION", "1 minute"),
            watermark=os.environ.get("WATERMARK", "1 minute"),
            speed_trigger=os.environ.get("SPEED_TRIGGER", "5 seconds"),
            archive_trigger=os.environ.get("ARCHIVE_TRIGGER", "30 seconds"),
            starting_offsets=os.environ.get("STARTING_OFFSETS", "earliest"),
        )

    # --- Chemins du data lake -------------------------------------------------
    def raw_dir(self, dataset: str) -> Path:
        return self.data_dir / "lake" / "raw" / f"{dataset}_events"

    def batch_minute_dir(self, dataset: str) -> Path:
        return self.data_dir / "views" / "batch" / f"{dataset}_minute"

    def batch_hourly_dir(self, dataset: str) -> Path:
        return self.data_dir / "views" / "batch" / f"{dataset}_hourly"

    def watermark_dir(self, dataset: str) -> Path:
        # Un sous-dossier par jeu de données : il correspond à une partition Hive.
        return self.data_dir / "views" / "batch" / "watermark" / f"dataset={dataset}"

    def speed_minute_dir(self, dataset: str) -> Path:
        return self.data_dir / "views" / "speed" / f"{dataset}_minute"

    def consistency_dir(self) -> Path:
        return self.data_dir / "views" / "serving" / "consistency"

    def checkpoint_dir(self, name: str) -> Path:
        return self.data_dir / "checkpoints" / name

    def all_table_dirs(self, datasets: list[str]) -> list[Path]:
        """Dossiers à créer à l'initialisation (utilisé par scripts/init_data_dirs.sh)."""
        dirs: list[Path] = [self.consistency_dir()]
        for ds in datasets:
            dirs += [
                self.raw_dir(ds),
                self.batch_minute_dir(ds),
                self.batch_hourly_dir(ds),
                self.watermark_dir(ds),
                self.speed_minute_dir(ds),
            ]
        return dirs
