"""Prépare l'arborescence du volume de données au démarrage."""
from __future__ import annotations
import os
from pathlib import Path
from lambda_arch.config import Settings

def main() -> None:
    settings = Settings.from_env()
    paths = settings.all_table_dirs() + [settings.data_dir / "source", settings.data_dir / "checkpoints", settings.data_dir / "warehouse"]
    for path in paths:
        path.mkdir(parents=True, exist_ok=True)
    for root, dirs, files in os.walk(settings.data_dir):
        for name in dirs + files:
            os.chmod(Path(root) / name, 0o777)
    os.chmod(settings.data_dir, 0o777)
    print(f"Volume de données prêt : {settings.data_dir}")

if __name__ == "__main__":
    main()
