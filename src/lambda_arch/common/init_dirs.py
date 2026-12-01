"""Prépare l'arborescence du volume de données au démarrage de la stack.

Hive, Airflow et Spark s'exécutent dans des conteneurs sous des utilisateurs
différents mais partagent le même volume. On crée donc les dossiers de toutes
les tables à l'avance, avec des droits larges (adapté à un environnement de TP,
à restreindre en production)."""

from __future__ import annotations

import os
from pathlib import Path

from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS


def main() -> None:
    settings = Settings.from_env()
    extra = [settings.data_dir / "source", settings.data_dir / "checkpoints", settings.data_dir / "warehouse"]
    for path in settings.all_table_dirs(list(DATASETS)) + extra:
        path.mkdir(parents=True, exist_ok=True)
    for root, dirs, files in os.walk(settings.data_dir):
        for name in dirs + files:
            os.chmod(Path(root) / name, 0o777)
    os.chmod(settings.data_dir, 0o777)
    print(f"Volume de données prêt : {settings.data_dir}")


if __name__ == "__main__":
    main()
