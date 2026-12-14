"""Publication filesystem recovery tests."""
from pathlib import Path

import pytest

from lambda_arch.common.fs import publish_directory


def test_publish_directory_replaces_previous_view(tmp_path: Path):
    final = tmp_path / "view"
    tmp = tmp_path / "view.tmp"
    final.mkdir()
    (final / "old.txt").write_text("old", encoding="utf-8")
    tmp.mkdir()
    (tmp / "new.txt").write_text("new", encoding="utf-8")

    publish_directory(tmp, final)

    assert not (final / "old.txt").exists()
    assert (final / "new.txt").read_text(encoding="utf-8") == "new"
    assert not tmp.exists()
    assert not (tmp_path / "view.old").exists()


def test_publish_directory_restores_previous_view_when_promotion_fails(tmp_path: Path, monkeypatch):
    import lambda_arch.common.fs as fs

    final = tmp_path / "view"
    tmp = tmp_path / "view.tmp"
    final.mkdir()
    (final / "old.txt").write_text("old", encoding="utf-8")
    tmp.mkdir()
    (tmp / "new.txt").write_text("new", encoding="utf-8")

    original_replace = fs.os.replace

    def fail_tmp_promotion(source, destination):
        if Path(source) == tmp and Path(destination) == final:
            raise OSError("simulated rename failure")
        return original_replace(source, destination)

    monkeypatch.setattr(fs.os, "replace", fail_tmp_promotion)
    with pytest.raises(OSError, match="simulated rename failure"):
        publish_directory(tmp, final)

    assert (final / "old.txt").read_text(encoding="utf-8") == "old"
