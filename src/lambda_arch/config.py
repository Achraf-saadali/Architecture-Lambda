"""Configuration centralisée des couches Lambda."""
from __future__ import annotations
import os
from dataclasses import dataclass
from pathlib import Path

@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    data_dir: Path
    spark_master: str
    window_duration: str
    watermark: str
    speed_trigger: str
    archive_trigger: str
    starting_offsets: str
    @classmethod
    def from_env(cls) -> "Settings":
        return cls(kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
                   data_dir=Path(os.environ.get("DATA_DIR", "./data")).resolve(),
                   spark_master=os.environ.get("SPARK_MASTER", "local[2]"),
                   window_duration=os.environ.get("WINDOW_DURATION", "1 minute"),
                   watermark=os.environ.get("WATERMARK", "1 minute"),
                   speed_trigger=os.environ.get("SPEED_TRIGGER", "3 seconds"),
                   archive_trigger=os.environ.get("ARCHIVE_TRIGGER", "3 seconds"),
                   starting_offsets=os.environ.get("STARTING_OFFSETS", "earliest"))
    def raw_dir(self) -> Path: return self.data_dir / "lake" / "raw" / "retail_events"
    def batch_minute_dir(self) -> Path: return self.data_dir / "views" / "batch" / "retail_minute"
    def batch_hourly_dir(self) -> Path: return self.data_dir / "views" / "batch" / "retail_hourly"
    def watermark_dir(self) -> Path: return self.data_dir / "views" / "batch" / "watermark" / "dataset=retail"
    def speed_minute_dir(self) -> Path: return self.data_dir / "views" / "speed" / "retail_minute"
    def consistency_dir(self) -> Path: return self.data_dir / "views" / "serving" / "consistency"
    def checkpoint_dir(self, name: str) -> Path: return self.data_dir / "checkpoints" / name
    def all_table_dirs(self) -> list[Path]:
        return [self.raw_dir(), self.batch_minute_dir(), self.batch_hourly_dir(), self.watermark_dir(), self.speed_minute_dir(), self.consistency_dir()]
