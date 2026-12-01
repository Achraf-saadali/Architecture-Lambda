"""Utilitaires système de fichiers pour la publication des vues."""

from __future__ import annotations

import os
import shutil
from pathlib import Path


def publish_directory(tmp: Path, final: Path) -> None:
    """Remplace `final` par `tmp` en minimisant la fenêtre d'indisponibilité.

    Les vues batch sont recalculées entièrement à chaque exécution. Spark écrit
    d'abord dans un dossier temporaire ; on ne bascule qu'une fois l'écriture
    terminée, afin que Hive, Zeppelin et Streamlit ne lisent jamais une vue à
    moitié écrite.

    Hypothèse : le data lake est un système de fichiers POSIX (volume Docker).
    Sur HDFS, on utiliserait `hdfs dfs -mv` pour le même effet.
    """
    old = final.with_name(final.name + ".old")
    if old.exists():
        shutil.rmtree(old)
    final.parent.mkdir(parents=True, exist_ok=True)
    if final.exists():
        os.rename(final, old)
    os.rename(tmp, final)
    shutil.rmtree(old, ignore_errors=True)
